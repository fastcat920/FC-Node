package fcnv3

import (
	"time"

	"github.com/metacubex/quic-go/monotime"
)

// A packet timestamp locates a small interval, not an individual datagram.
// SendDatagram can return before QUIC takes packets from its bounded queue.
// At most three stripes around the run, plus two preceding sets of stripes,
// cover a group boundary and an outstanding train without replaying an RTT.
const maxTimedGroups = 9

type timedRepair struct {
	active bool
	last   time.Time
	spare  int
	marked bool
}

func (t *timedRepair) tracking(now time.Time) bool {
	return !t.last.IsZero() && !now.Before(t.last) && now.Sub(t.last) <= maxRecallAge
}

// A short path may report loss before the stripes finish. Retain that
// signal for the groups which were already open at the time of loss.
func (t *timedRepair) closed(f *datagramFEC, b *fecGroup) {
	if f.groups != nil && f.groups.exact {
		f.groups.schedule(f, b.id)
		return
	}
	if !b.start.After(t.last) {
		t.mark(f, b.id%historyWindow)
	}
}

func (t *timedRepair) mark(f *datagramFEC, slot uint32) {
	if !t.marked {
		f.metrics.timedRecalls.Add(1)
		t.marked = true
	}
	t.active = true
	f.early.pending.set(slot)
	f.early.priority.set(slot)
}

func (t *timedRepair) observe(f *datagramFEC, now time.Time, rtt time.Duration, prev pathSample, idle bool) {
	e, cur := f.early, f.quality.prev
	if cur.sent < prev.sent || cur.lost < prev.lost || cur.pairs < prev.pairs || now.Sub(e.last) > fecMaxSpan {
		*t = timedRepair{}
		if f.groups != nil {
			f.groups.reset()
		}
		e.pending, e.priority = repairBits{}, repairBits{}
		return
	}
	t.active = t.active && !e.priority.empty()
	if !t.active {
		t.spare = 0
	}
	if f.loss.group == 0 {
		e.quick = false
		if !t.active {
			e.priority = repairBits{}
		}
		// Keep only a confirmed, still recent loss through a short drain.
		e.pending = e.priority
	}
	if f.groups != nil && f.groups.collect(f, now) {
		return
	}
	start := idle && f.loss.group != 0
	confirmed := cur.pairs > prev.pairs || (cur.lost > prev.lost && (cur.lost-prev.lost >= 2 || f.loss.group != 0))
	if !start && !confirmed {
		return
	}
	stamp := monotime.Time(f.cc.lostAt.Load()).ToTime()
	if !stamp.IsZero() && !stamp.After(now) && now.Sub(stamp) <= maxRecallAge {
		// Loss reports for one run can straddle two ACKs. Even the next
		// microsecond can identify a newly opened stripe. Only an identical
		// timestamp is redundant. mark/locate skip already scheduled sums.
		if stamp.Equal(t.last) {
			return
		}
		if !t.active {
			e.pending, e.priority = repairBits{}, repairBits{}
		}
		t.last, t.marked = stamp, false
		if e.saved != nil {
			t.locate(f, now)
		}
		e.quick = !e.warm
		return
	}
	t.last = time.Time{}
	if start && !t.active {
		// A sampler entry may already be retired. Preserve I's original
		// estimate in that case, never reuse an unrelated old timestamp.
		e.recall(now, rtt, f.seq)
	}
}

func (t *timedRepair) locate(f *datagramFEC, now time.Time) {
	e, stamp := f.early, t.last
	limit := 6
	if !e.stable || e.pauseUntil.After(stamp) {
		limit = maxTimedGroups
	}
	// Count still-open stripes against the same budget. closed will
	// enqueue them when the original data completing them is accepted.
	for _, b := range f.tx {
		if b != nil && b.k != 0 && b.q != nil && !b.start.After(stamp) {
			limit--
		}
	}
	for age := uint32(1); age <= historyWindow && limit > 0; age++ {
		id := f.seq - age
		slot := id % historyWindow
		s := &e.saved[slot]
		if s.group == nil || s.group.id != id || s.group.start.After(stamp) {
			continue
		}
		span := s.finished.Sub(s.group.start)
		if now.Sub(s.finished) > maxRecallAge || stamp.Sub(s.finished) > min(80*time.Millisecond, max(12*time.Millisecond, 2*span)) {
			continue
		}
		limit--
		if s.shard == 0 && !e.priority.has(slot) {
			t.mark(f, slot)
		}
	}
}

// Never submit more than one saved shard after an accepted original.
// A succession of short scheduling waits can perpetually reset I's pause.
// On a stable path reserve one opportunity per six successful originals
// for a located loss. A real queue rise or long stall keeps the full pause.
func (f *datagramFEC) flushDeferred(stream datagramSender, now time.Time) {
	e := f.early
	if e == nil || e.pending.empty() {
		return
	}
	if t := f.timed; t != nil && t.active && !e.priority.empty() {
		if f.quality.drain != 0 || e.yieldRepair {
			return
		}
		if left := e.pauseUntil.Sub(now); left > 0 {
			if !e.stable || left > minPause {
				t.spare = 0
				return
			}
			t.spare++
			if t.spare < 6 {
				return
			}
		}
		t.spare = 0
	} else if now.Before(e.pauseUntil) {
		return
	}
	e.flush(f, stream, now)
}
