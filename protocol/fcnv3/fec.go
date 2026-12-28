package fcnv3

import (
	"context"
	"encoding/binary"
	"errors"
	"math/bits"
	"sync"
	"time"

	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/quicvarint"
)

// Context 0 stays RFC 9298. In context 1 the next byte is K:index,
// followed by a 32-bit group number. Index K is a repair datagram:
// uint16 XOR of lengths, followed by XOR of zero-extended payloads.
// Each direction of each association has its own group sequence.
const (
	fecContext      = 1
	fecHeader       = 6
	fecRepairHeader = fecHeader + 2
	fecWindow       = 16
	fecMaxSpan      = 150 * time.Millisecond
	fecMinSize      = 48
)

type datagramSender interface{ SendDatagram([]byte) error }
type datagramReceiver interface {
	ReceiveDatagram(context.Context) ([]byte, error)
}

type datagramFEC struct {
	bufferBursts               bool
	adaptive                   bool
	denseReplies               bool
	pressure                   *sendPressure
	timed                      *timedRepair
	train                      func()
	drain                      func()
	queued                     func()
	drainPackets               uint8 // under sendMu
	handoff, prioritizeReplies bool  // independent of K's controller
	batchRelay                 bool
	drainRelay                 bool
	backlog                    *submitPressure // L initiator only, under sendMu
	groups                     *lossCursor     // negotiated L only, under sendMu
	replyAged                  bool            // under sendMu, only for a negotiated K or L relay
	replyPhase                 uint8
	quality                    *qualityWindow
	early                      *earlyRepair
	dual                       bool
	metrics                    *fecCounters
	stats                      func() quic.ConnectionStats
	cc                         *meteredController
	// SendDatagram may be called concurrently. ReceiveDatagram has one reader.
	sendMu       sync.Mutex
	loss         lossWindow
	tx           [3]*fecGroup
	stride, lane int
	seq          uint32
	rx           *fecReceiver
}

func newDatagramFEC(path pathMeter, m *fecCounters, experiment string, dual bool) *datagramFEC {
	m.negotiated.Add(1)
	f := &datagramFEC{metrics: m, stats: path.stats, cc: path.cc}
	if experiment != "" {
		f.quality = new(qualityWindow)
		if UsesFastUDP(experiment) && dual {
			f.bufferBursts = UsesSteadyFlow(experiment)
			f.adaptive = UsesAdaptiveFlow(experiment)
			f.denseReplies = experiment == ExperimentI || UsesTimedRepair(experiment)
			if UsesTimedRepair(experiment) && f.cc != nil && f.cc.clock != nil {
				f.timed = new(timedRepair)
			}
			if experiment == ExperimentH && f.cc != nil {
				if sender, ok := f.cc.CongestionControlEx.(interface{ ObserveDatagramBacklog() }); ok {
					f.pressure = &sendPressure{notify: sender.ObserveDatagramBacklog}
				}
			}
			f.quality.early = true
			f.early = new(earlyRepair)
			m.historyNegotiated.Add(1)
		}
	}
	if dual {
		f.dual = true
		m.dualNegotiated.Add(1)
	}
	f.observe(time.Now())
	return f
}

func (f *datagramFEC) observe(now time.Time) {
	var pairs uint64
	if f.cc != nil {
		pairs = f.cc.pairs.Load()
	}
	if f.quality != nil {
		s := f.stats()
		if f.groups != nil {
			f.groups.dense = s.MinRTT >= 100*time.Millisecond && f.early.warm && s.LatestRTT > 0
		}
		if f.backlog != nil {
			f.backlog.observe(now, s)
		}
		idle := f.loss.group == 0
		prev := f.quality.prev
		f.quality.observe(&f.loss, now, s, pairs)
		if e := f.early; e != nil {
			// A nearly full link can turn isolated repairs into a standing
			// queue. Yield before a hard drain, except during a confirmed
			// burst. Re-evaluate on the next original instead of sleeping.
			e.yieldRepair = f.quality.interleave == 0 && s.MinRTT > 0 &&
				s.SmoothedRTT > s.MinRTT+max(8*time.Millisecond, s.MinRTT/12)
			e.stable = s.MeanDeviation > 0 && s.MinRTT > 0 && s.SmoothedRTT > 0 &&
				s.SmoothedRTT <= s.MinRTT+s.MinRTT/8 && f.quality.drain == 0
			if f.timed != nil {
				f.timed.observe(f, now, s.SmoothedRTT, prev, idle)
			} else if f.loss.group == 0 {
				e.quick, e.pending, e.priority = false, repairBits{}, repairBits{}
			} else if idle {
				e.recall(now, s.SmoothedRTT, f.seq)
			}
		}
		return
	}
	f.loss.observe(now, f.stats(), pairs)
}

type fecGroup struct {
	fecBlock
	start       time.Time
	sourceBytes int
}

// With short packets the headers are a significant part of the cost. Grow
// the group just enough that equally sized packets still fit the 20% budget.
func groupSize(target, size int) int {
	available := size + 1 - 5*(fecHeader-1)
	return max(target, (5*(size+fecRepairHeader)+available-1)/available)
}

type fecBlock struct {
	q      *weightedParity
	id     uint32
	k      int
	mask   uint16
	xorLen uint16
	width  int
	sum    [MaxUDPPayload]byte
}

func (b *fecBlock) add(p []byte, size uint16, index int) {
	b.mask |= 1 << index
	b.width = max(b.width, len(p))
	if b.q != nil {
		if index == b.k+1 {
			b.q.size ^= size
			for i, v := range p {
				b.q.sum[i] ^= v
			}
			return
		}
		if index < b.k {
			b.q.add(index, p, size)
		}
	}
	b.xorLen ^= size
	for i, v := range p {
		b.sum[i] ^= v
	}
}

func (b *fecBlock) header(dst []byte, index int) {
	dst[0], dst[1] = fecContext, byte(b.k<<4|index)
	if b.q != nil {
		dst[0] = dualContext
	}
	binary.BigEndian.PutUint32(dst[2:6], b.id)
}

func (f *datagramFEC) send(stream datagramSender, p []byte) error {
	return f.sendQueued(stream, p, 0)
}

func (f *datagramFEC) sendQueued(stream datagramSender, p []byte, wait time.Duration) error {
	if f == nil || len(p) < fecMinSize || len(p) > MaxUDPPayload {
		return sendUDPPayload(stream, p)
	}
	f.sendMu.Lock()
	defer f.sendMu.Unlock()
	if f.queued != nil || f.prioritizeReplies {
		f.replyAged = wait >= replyMaxAge/4
		if !f.replyAged {
			f.replyPhase = 0
		}
	}
	start := time.Now()
	if f.backlog != nil {
		start = f.backlog.admit(start, len(p), f.metrics)
	}
	err := f.sendAt(stream, p, start)
	if f.early != nil {
		end := time.Now()
		waited := end.Sub(start)
		if f.backlog != nil && err == nil {
			f.backlog.submitted(end, waited, f.early.warm, len(p)+fecHeader, f.metrics)
		}
		if f.pressure != nil && err == nil {
			f.pressure.observe(end, waited, f.early.warm, f.metrics)
		}
		if f.early.backpressure(end, waited) {
			f.metrics.pressureStops.Add(1)
		}
	}
	return err
}

// A reply has already spent part of its admission budget in the relay.
// Prefer queued originals while leaving one opportunity per two trains
// for deferred repair. Keep the sums intact and let flushDeferred enforce
// all its normal age, pressure and per-group byte limits.
func (f *datagramFEC) offerRepair(stream datagramSender, now time.Time) {
	if f.replyAged {
		f.replyPhase++
		if f.replyPhase < 2*trainPackets {
			if f.prioritizeReplies && !f.early.pending.empty() {
				f.metrics.replyDeferrals.Add(1)
			}
			return
		}
		f.replyPhase = 0
	}
	f.flushDeferred(stream, now)
}

// Originals are sent eagerly. On a mode change, abandon partial sums
// while retaining the allocated lanes for the next train.
func (f *datagramFEC) resetLanes() {
	if f.stride == 0 {
		return
	}
	for _, g := range f.tx {
		if g != nil {
			g.k = 0
		}
	}
	f.lane, f.stride = 0, 0
}

// The caller holds sendMu and has checked the application payload size.
func (f *datagramFEC) sendAt(stream datagramSender, p []byte, now time.Time) error {
	f.observe(now)
	if f.timed != nil && f.quality.drain > 0 {
		// Preserve recently completed sums without adding work to a
		// congested link. Never span the drain with an open group.
		f.resetLanes()
		f.early.warm, f.early.count = false, 0
		// The repair sampler is paused. Report continued demand only
		// as a reason to limit sending, never as a new rate sample.
		if f.drain != nil {
			f.drainPackets++
			if f.drainPackets == trainPackets {
				f.drainPackets = 0
				f.drain()
			}
		}
		return sendUDPPayload(stream, p)
	}
	if f.early != nil {
		f.drainPackets = 0
		if rate := f.early.sample(now, len(p), f.quality.drain > 0); rate > 0 && f.cc != nil {
			if startup, ok := f.cc.CongestionControlEx.(interface{ ObserveDatagramRate(int64) }); ok {
				startup.ObserveDatagramRate(rate)
				if f.train != nil {
					f.train()
				}
			}
		}
	}
	k, stride, dual := f.layout(now, len(p))
	if f.stride != stride || k == 0 {
		f.resetLanes()
		if k == 0 {
			err := sendUDPPayload(stream, p)
			if err == nil && f.timed != nil && !f.early.priority.empty() {
				f.offerRepair(stream, now)
			}
			return err
		}
		f.stride = stride
	}
	// A burst spanning three consecutive packets can now hit three
	// different groups. This changes parity membership, never send order.
	if f.tx[f.lane] == nil {
		f.tx[f.lane] = new(fecGroup)
	}
	lane := f.lane
	b := f.tx[lane]
	if b.k == 0 || now.Sub(b.start) > fecMaxSpan {
		b.reset(f.seq, k, dual)
		b.start, b.sourceBytes = now, 0
		f.seq++
	}
	i := bits.OnesCount16(b.mask)
	var wire [fecHeader + MaxUDPPayload]byte
	b.header(wire[:], i)
	copy(wire[fecHeader:], p)
	if err := stream.SendDatagram(wire[:fecHeader+len(p)]); err != nil {
		// A rejected oversized frame was never submitted. Try the shorter
		// legacy form once; never retransmit an accepted datagram.
		if _, ok := errors.AsType[*quic.DatagramTooLargeError](err); ok {
			return sendUDPPayload(stream, p)
		}
		return err
	}
	b.add(p, uint16(len(p)), i)
	b.sourceBytes += 1 + len(p)
	f.lane = (f.lane + 1) % stride
	if stride > 1 {
		f.metrics.interleaved.Add(1)
	}
	f.metrics.protected.Add(1)
	f.metrics.extraBytes.Add(fecHeader - 1)
	if i+1 < b.k {
		f.offerRepair(stream, now)
		return nil
	}
	if e := f.early; e != nil {
		e.quick = false
		if b.q != nil && f.timed != nil && e.warm && (f.timed.tracking(now) || f.groups != nil && f.groups.exact) {
			// A known loss is not a reason to add two parity datagrams
			// to every following group. Keep the sums available instead.
			f.tx[lane] = e.remember(b, now)
			f.timed.closed(f, b)
			f.offerRepair(stream, now)
			return nil
		}
		if b.q != nil && (f.loss.group == 0 || !e.pending.empty()) {
			// When feedback lands on the last original of a group, give
			// the older loss priority. Don't enqueue three repairs at once.
			f.tx[lane] = e.remember(b, now)
			if f.loss.group != 0 {
				e.pending.set(b.id % historyWindow)
			}
			f.offerRepair(stream, now)
			return nil
		}
		if f.loss.group == 0 {
			b.k = 0
			return nil
		}
	}
	shards := 1
	if b.q != nil {
		shards = 2
	}
	if f.early != nil && now.Before(f.early.pauseUntil) {
		f.metrics.repairSkipped.Add(uint64(shards))
	} else {
		f.emit(stream, b, 0, shards)
	}
	b.k = 0
	return nil
}

func (f *datagramFEC) emit(stream datagramSender, b *fecGroup, first, shards int) bool {
	// Include headers on all originals and any deferred shard already
	// emitted. The budget belongs to the original group, not this call.
	size := fecRepairHeader + b.width
	budget := b.sourceBytes/5 - b.k*(fecHeader-1) - first*size
	if b.q != nil && first == 0 {
		f.metrics.dualGroups.Add(1)
	}
	for shard := first; shard < shards; shard++ {
		if budget < size || (f.early != nil && f.early.yieldRepair) {
			f.metrics.repairSkipped.Add(uint64(shards - shard))
			return false
		}
		var parity [fecRepairHeader + MaxUDPPayload]byte
		b.header(parity[:], b.k+shard)
		length, sum := b.xorLen, b.sum[:b.width]
		if shard == 1 {
			length, sum = b.q.size, b.q.sum[:b.width]
		}
		binary.BigEndian.PutUint16(parity[fecHeader:], length)
		copy(parity[fecRepairHeader:], sum)
		// An optional failure can never cause an accepted original to be retried.
		if stream.SendDatagram(parity[:size]) != nil {
			f.metrics.repairSkipped.Add(uint64(shards - shard))
			return false
		}
		budget -= size
		f.metrics.repairSent.Add(1)
		if shard == 1 {
			f.metrics.secondSent.Add(1)
		}
		f.metrics.extraBytes.Add(uint64(size))
	}
	return true
}

type fecReceiver struct {
	blocks  []fecBlock
	history *historyReceiver
	highest uint32
	started bool
	// A late original can complete two missing shards. Drain them before reading more.
	pending, next []byte
}

func (r *fecReceiver) block(id uint32, k int, dual bool) *fecBlock {
	window := uint32(len(r.blocks))
	if r.history != nil {
		window = historyWindow
	}
	if !r.started || int32(id-r.highest) > 0 {
		r.highest, r.started = id, true
	} else if r.highest-id >= window {
		return nil
	}
	if r.history != nil {
		return r.history.block(id, k, dual)
	}
	b := &r.blocks[id%window]
	if b.k == 0 || b.id != id {
		b.reset(id, k, dual)
	}
	return b
}

func (f *datagramFEC) decode(wire []byte) []byte {
	if len(wire) < fecHeader || (wire[0] != fecContext && !(wire[0] == dualContext && f.dual)) {
		f.metrics.invalid.Add(1)
		return nil
	}
	k, i := int(wire[1]>>4), int(wire[1]&15)
	p := wire[fecHeader:]
	dual := wire[0] == dualContext
	if (dual && (k < dualK-1 || k > dualK || i > k+1)) || (!dual && (k < 6 || k > 12 || i > k)) || (i >= k && len(p) < 2) {
		f.metrics.invalid.Add(1)
		return nil
	}
	size := uint16(len(p))
	if i >= k {
		size, p = binary.BigEndian.Uint16(p), p[2:]
	}
	if len(p) < fecMinSize || len(p) > MaxUDPPayload {
		f.metrics.invalid.Add(1)
		return nil
	}
	if f.rx == nil {
		if f.early != nil {
			f.rx = &fecReceiver{history: new(historyReceiver)}
		} else {
			f.rx = &fecReceiver{blocks: make([]fecBlock, fecWindow)}
		}
	}
	b := f.rx.block(binary.BigEndian.Uint32(wire[2:6]), k, dual)
	if b == nil && i >= k && f.rx.history != nil {
		// A deferred shard for an already intact group is redundant.
		return nil
	}
	if b == nil || b.mask&(1<<i) != 0 {
		f.metrics.duplicates.Add(1)
		return nil
	}
	if b.k != k || (b.q != nil) != dual || (i >= k && len(p) < b.width) || (b.mask>>k != 0 && len(p) > b.width) {
		f.metrics.invalid.Add(1)
		return nil
	}
	// A new high index with a hole directly below it is an early sign
	// that the return path may be struggling. Only count forward progress
	// on valid originals, never a duplicate, parity or a late fill. This
	// can be reordering; it only holds J's optional acceleration.
	if f.train != nil && dual && i > 0 && i < k && b.mask>>(i-1) == 0 && f.cc != nil {
		if observer, ok := f.cc.CongestionControlEx.(interface{ ObserveDatagramGap() }); ok {
			observer.ObserveDatagramGap()
		}
	}
	b.add(p, size, i)
	var original []byte
	if i < k {
		original = p
	}
	if bits.OnesCount16(b.mask) != k {
		return original
	}
	if b.mask>>k == 0 {
		if f.rx.history != nil {
			f.rx.history.complete(b)
		}
		return original
	}
	missing := ((uint16(1) << k) - 1) &^ b.mask
	first, second := b.recover(missing)
	if first == nil {
		f.metrics.invalid.Add(1)
		return original
	}
	b.mask |= missing
	if f.rx.history != nil {
		f.rx.history.complete(b)
	}
	f.metrics.recovered.Add(uint64(bits.OnesCount16(missing)))
	if second != nil {
		f.metrics.twoRecovered.Add(1)
	}
	if original == nil {
		f.rx.pending = second
		return first
	}
	f.rx.pending, f.rx.next = first, second
	return original
}

// Use the same size basis as submitted(), once per delivered original.
// Counting raw reads would treat duplicates, invalid data and extra parity
// as evidence that more application traffic can traverse the return path.
func (f *datagramFEC) delivered(p []byte) []byte {
	if f != nil && f.backlog != nil && len(p) >= fecMinSize {
		f.backlog.returned.Add(uint64(len(p) + fecHeader))
	}
	return p
}

func (f *datagramFEC) receive(ctx context.Context, stream datagramReceiver, oversize func()) ([]byte, error) {
	for ctx.Err() == nil {
		if f != nil && f.rx != nil && f.rx.pending != nil {
			p := f.rx.pending
			f.rx.pending, f.rx.next = f.rx.next, nil
			return f.delivered(p), nil
		}
		wire, err := stream.ReceiveDatagram(ctx)
		if err != nil {
			return nil, err
		}
		id, n, err := quicvarint.Parse(wire)
		if err != nil {
			continue
		}
		switch id {
		case 0:
			if len(wire)-n <= MaxUDPPayload {
				return f.delivered(wire[n:]), nil
			}
			if oversize != nil {
				oversize()
			}
		case fecContext, dualContext:
			if f != nil && n == 1 && (id == fecContext || f.dual) {
				if p := f.decode(wire); p != nil {
					return f.delivered(p), nil
				}
			}
		}
	}
	return nil, ctx.Err()
}
