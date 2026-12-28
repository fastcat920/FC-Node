package fcnv3

import (
	"math/bits"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/quic-go"
)

// QUIC reports losses on its own goroutine. Store only the HTTP/3 quarter
// stream ID and the original's stripe/index. The log neither owns a stream
// nor retains application bytes. A single log serves the entire connection.
type groupLoss struct {
	stream uint64
	group  uint32
	mask   uint16
}

type groupLossLog struct {
	total atomic.Uint64
	mu    sync.Mutex
	items [128]groupLoss
}

// All congestion callbacks still dispatch directly to J's metered controller.
type lossReporter struct {
	*meteredController
	log *groupLossLog
}

func (r *lossReporter) OnFCNGroupLoss(stream uint64, kind byte, group uint32) {
	index := kind & 15
	if kind>>4 != dualK || index >= dualK {
		return // never generate parity for a lost parity datagram
	}
	l := r.log
	l.mu.Lock()
	n := l.total.Load()
	l.items[n%uint64(len(l.items))] = groupLoss{stream, group, 1 << index}
	l.total.Store(n + 1)
	l.mu.Unlock()
}

type lostMembers struct {
	id   uint32
	mask uint16
}

type lossCursor struct {
	log          *groupLossLog
	stream, read uint64
	dense, exact bool
	members      *[historyWindow]lostMembers
}

func (p pathMeter) followGroups(f *datagramFEC, stream quic.StreamID) {
	if p.losses == nil || f.timed == nil || (!f.handoff && !f.prioritizeReplies) {
		return
	}
	f.groups = &lossCursor{log: p.losses, stream: uint64(stream) / 4, read: p.losses.total.Load()}
}

func (c *lossCursor) reset() {
	c.exact = false
	c.members = nil
	c.read = c.log.total.Load()
}

// Prefer the exact local loss report only on a dense, long-RTT train.
// A reader that has fallen behind the bounded ring uses J's time estimate
// for this batch. No lock is held across a send or a mapping callback.
func (c *lossCursor) collect(f *datagramFEC, now time.Time) bool {
	if !c.dense {
		c.reset()
		return false
	}
	c.exact = true
	l := c.log
	if c.read == l.total.Load() {
		return true
	}
	l.mu.Lock()
	end := l.total.Load()
	if end-c.read > uint64(len(l.items)) {
		l.mu.Unlock()
		f.metrics.hintOverruns.Add(1)
		c.reset()
		return false
	}
	for c.read != end {
		h := l.items[c.read%uint64(len(l.items))]
		c.read++
		age := f.seq - h.group
		if h.stream != c.stream || age == 0 || age > historyWindow {
			continue
		}
		if c.members == nil {
			c.members = new([historyWindow]lostMembers)
		}
		m := &c.members[h.group%historyWindow]
		if m.id != h.group {
			*m = lostMembers{id: h.group}
		}
		if m.mask&h.mask == 0 {
			m.mask |= h.mask
			f.metrics.groupHints.Add(1)
			f.timed.last = now
			f.timed.marked = false
			c.schedule(f, h.group)
		}
	}
	l.mu.Unlock()
	return true
}

// Sums in an open lane can complete after the report is consumed. Try
// again on close, with the full ID check even across uint32 rollover.
func (c *lossCursor) wanted(id uint32) int {
	if !c.exact || c.members == nil {
		return 0
	}
	m := c.members[id%historyWindow]
	if m.id != id {
		return 0
	}
	return min(2, bits.OnesCount16(m.mask))
}

func (c *lossCursor) schedule(f *datagramFEC, id uint32) {
	e := f.early
	if e.saved == nil {
		return
	}
	i := id % historyWindow
	s := &e.saved[i]
	if s.group != nil && s.group.id == id && s.shard < c.wanted(id) && !e.priority.has(i) {
		f.timed.mark(f, i)
	}
}

// Keep Q in the ordinary repair history. A later distinct loss in this
// group can still request it. Never spend another shard for a duplicate.
func (c *lossCursor) satisfied(f *datagramFEC, id uint32) bool {
	if c.wanted(id) != 1 {
		return false
	}
	f.metrics.repairDeferrals.Add(1)
	return true
}
