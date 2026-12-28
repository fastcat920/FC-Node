package fcnv3

import "time"

// Only fast UDP profiles with a negotiated two-shard receiver may prepare parity on a
// healthy path. A header costs 5 extra bytes; require enough sufficiently
// large, closely spaced originals to make a full 3-lane group worthwhile.
const (
	// A 240 ms flight at 8,000 packets/s already needs 160 groups.
	// A power of two preserves slot order across uint32 rollover.
	historyWindow = 256
	trainPackets  = 24
	trainGap      = 4 * time.Millisecond
	maxRecallAge  = 480 * time.Millisecond
	// Prioritize the two pacing ticks on either side of the estimated
	// loss time before spending spare capacity on a wider search.
	priorityMargin = 16 * time.Millisecond
	minPause       = 12 * time.Millisecond
	sendStall      = 1100 * time.Microsecond
)

type repairBits [historyWindow / 64]uint64

func (b *repairBits) set(i uint32)      { b[i/64] |= 1 << (i % 64) }
func (b *repairBits) clear(i uint32)    { b[i/64] &^= 1 << (i % 64) }
func (b *repairBits) has(i uint32) bool { return b[i/64]&(1<<(i%64)) != 0 }
func (b *repairBits) empty() bool       { return *b == (repairBits{}) }

type savedParity struct {
	group    *fecGroup
	finished time.Time
	shard    int
}

type earlyRepair struct {
	start, last, pauseUntil time.Time
	count, bytes            int
	warm, quick, stable     bool
	yieldRepair             bool
	saved                   *[historyWindow]savedParity
	pending, priority       repairBits
}

func (e *earlyRepair) discard(slot uint32) {
	e.pending.clear(slot)
	e.priority.clear(slot)
}

// Use a train average rather than the last gap. A UDP source can deliver a
// whole batch in one scheduler tick and then be quiet for many milliseconds.
func (e *earlyRepair) sample(now time.Time, size int, draining bool) int64 {
	if draining && e.last.IsZero() {
		return 0
	}
	if draining || now.Sub(e.last) > fecMaxSpan {
		*e = earlyRepair{pauseUntil: e.pauseUntil}
		if draining {
			return 0
		}
	}
	e.last = now
	if !fitsDual(dualK, size) {
		return 0
	}
	if e.count == 0 {
		e.start = now
		e.bytes = 0
	}
	e.bytes += size
	e.count++
	if e.count == trainPackets {
		elapsed := now.Sub(e.start)
		e.warm = elapsed <= (trainPackets-1)*trainGap
		e.count = 0
		if e.warm {
			// Don't interpret a whole batch submitted in one tick as an
			// unlimited source. The controller applies a second, path-based cap.
			return int64(e.bytes) * int64(time.Second) / int64(max(elapsed, trainGap))
		}
	}
	return 0
}

// The QUIC send queue blocks at capacity. Yield the optional work for a
// short interval, without delaying a user datagram or abandoning its group.
func (e *earlyRepair) backpressure(now time.Time, waited time.Duration) bool {
	if waited < sendStall {
		return false
	}
	started := !now.Before(e.pauseUntil)
	if until := now.Add(min(80*time.Millisecond, max(minPause, 4*waited))); until.After(e.pauseUntil) {
		e.pauseUntil = until
	}
	return started
}

// Rotate running sums, never store the originals or allocate a send queue.
// The sender and receiver maintain the same fixed-size group horizon.
func (e *earlyRepair) remember(b *fecGroup, now time.Time) *fecGroup {
	if e.saved == nil {
		e.saved = new([historyWindow]savedParity)
	}
	slot := b.id % historyWindow
	e.discard(slot)
	old := e.saved[slot].group
	// At modest rates the age limit arrives well before the ring fills.
	// Look back in small blocks to reuse expired sums. No timer or sweep
	// is needed on the per-datagram path.
	for lag := uint32(16); old == nil && lag < historyWindow; lag += 16 {
		prior := (slot + historyWindow - lag) % historyWindow
		if s := &e.saved[prior]; s.group != nil && now.Sub(s.finished) > maxRecallAge {
			old = s.group
			*s = savedParity{}
			e.discard(prior)
		}
	}
	e.saved[slot] = savedParity{group: b, finished: now}
	if old != nil {
		old.k = 0
	}
	return old
}

// The path meter is connection-wide and doesn't associate a lost QUIC
// packet with an application datagram. On a transition into repair, target
// only sums overlapping the likely send time, about one RTT ago.
func (e *earlyRepair) recall(now time.Time, rtt time.Duration, seq uint32) {
	e.quick = !e.warm
	e.pending, e.priority = repairBits{}, repairBits{}
	if rtt <= 0 || rtt > maxRecallAge {
		return
	}
	// Batches that straddle a pacing tick can repeatedly extend a short
	// cooldown. On the first loss signal only, release up to one minimum
	// pause on a stable train. A blocked send immediately reinstates it.
	if left := e.pauseUntil.Sub(now); e.warm && e.stable && left > 0 && left <= minPause {
		e.pauseUntil = now
	}
	if e.saved == nil {
		return
	}
	at := now.Add(-rtt)
	// Long paths can spend more than a round in the local send queue
	// during startup. Bound the search by both elapsed time and group ID.
	var lag time.Duration
	if !e.stable || e.pauseUntil.After(at) {
		lag = max(time.Duration(0), rtt-160*time.Millisecond)
	}
	margin := min(210*time.Millisecond, max(18*time.Millisecond, rtt/5+2*lag))
	for i, s := range e.saved {
		if s.group == nil || s.shard != 0 || seq-s.group.id > historyWindow ||
			now.Sub(s.finished) > maxRecallAge || at.Sub(s.finished) > margin || s.group.start.Sub(at) > margin {
			continue
		}
		e.pending.set(uint32(i))
		if at.Sub(s.finished) <= priorityMargin && s.group.start.Sub(at) <= priorityMargin {
			e.priority.set(uint32(i))
		}
	}
}

// Send at most one deferred shard after a successful original. Start near
// the likely loss, then work through the remaining candidates. Within each
// set, prefer the oldest group before its receive slot is reused.
func (e *earlyRepair) flush(f *datagramFEC, stream datagramSender, now time.Time) {
	mask := &e.pending
	if !e.priority.empty() {
		mask = &e.priority
	}
	for age := uint32(historyWindow); age > 0 && !mask.empty(); age-- {
		id := f.seq - age
		i := id % historyWindow
		if !mask.has(i) {
			continue
		}
		s := &e.saved[i]
		if s.group.id != id || now.Sub(s.finished) > maxRecallAge {
			e.discard(i)
			continue
		}
		ok := f.emit(stream, s.group, s.shard, s.shard+1)
		if ok {
			f.metrics.deferredSent.Add(1)
			if f.timed != nil && f.timed.active && e.priority.has(i) {
				f.metrics.timedShards.Add(1)
			}
		}
		s.shard++
		if !ok || s.shard == 2 || (f.groups != nil && f.groups.satisfied(f, id)) {
			e.discard(i)
		}
		return
	}
}

// An intact group needs only a replay marker, not two full-size parity
// buffers for the rest of the window. Keep one reusable block per lane.
// All mutations are on the association's single reader.
type historyReceiver struct {
	open      [historyWindow]*fecBlock
	completed repairBits
	ids       [historyWindow]uint32
	spare     [3]*fecBlock
}

func (r *historyReceiver) block(id uint32, k int, dual bool) *fecBlock {
	i := id % historyWindow
	if r.completed.has(i) {
		if r.ids[i] == id {
			return nil
		}
		r.completed.clear(i)
	}
	b := r.open[i]
	if b == nil {
		for j, available := range r.spare {
			if available != nil {
				b, r.spare[j] = available, nil
				break
			}
		}
		if b == nil {
			b = new(fecBlock)
		}
		r.open[i] = b
	} else if b.id == id {
		return b
	}
	b.reset(id, k, dual)
	return b
}

func (r *historyReceiver) complete(b *fecBlock) {
	i := b.id % historyWindow
	r.completed.set(i)
	r.ids[i], r.open[i] = b.id, nil
	for j, available := range r.spare {
		if available == nil {
			r.spare[j] = b
			return
		}
	}
}
