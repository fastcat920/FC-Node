package fcnv3

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/metacubex/quic-go"
)

// G keeps a single owner of Read for the whole association. If a stalled
// HTTP/3 submission is followed by replies already waiting on the socket,
// move only the serial writer to a worker. Switching back never requires
// interrupting a blocked Read. The eight permits are shared with F.
const (
	// Space for a burst above 8 kpps within the admission deadline.
	// The ring, including timestamps, stays below F's 1280-packet budget.
	adaptiveDepth = 1200
	replyMaxAge   = 96 * time.Millisecond
	replyQuiet    = 750 * time.Millisecond
	replyStall    = 500 * time.Microsecond
)

// I can start reading ahead before the first stall. Leave at least half
// the shared slots available for pressure-triggered relays. These permits
// are additional requirements, never additional rings.
var denseReplySlots = make(chan struct{}, cap(replySlots)/2)

type replyPressure struct {
	first, submitted time.Time
	ready            int
	blocked          time.Duration
}

// A long send by itself (an idle interactive stream) and read density
// alone (an uncongested fast path) must not allocate a queue. Measure
// submission time separately from time waiting for the next datagram.
func (s *replyPressure) observe(read, done time.Time) bool {
	if s.submitted.IsZero() || read.Sub(s.submitted) > replyStall || read.Sub(s.first) > burstSpan {
		s.first, s.ready, s.blocked = read, 0, 0
	} else {
		s.ready++
	}
	s.submitted = done
	// Require pressure on a previous send plus further available input.
	// After a long stall restart the observation interval from its end.
	if s.ready >= 8 && s.blocked >= replyStall {
		*s = replyPressure{}
		return true
	}
	if delay := done.Sub(read); delay >= 50*time.Microsecond {
		s.blocked += delay
		if delay >= replyStall {
			s.first = done
		}
	}
	return false
}

type timedReply struct {
	at     time.Time
	n      int
	packet [MaxUDPPayload]byte
}

type replyPump struct {
	ring       [adaptiveDepth]timedReply
	head, size int
	active     time.Time
	wake       chan struct{}
	denseSlot  chan struct{} // non-nil only if admitted by demand alone
}

func (p *replyPump) advance() {
	p.head = (p.head + 1) % len(p.ring)
	p.size--
}

// The reader can keep reclaiming expired entries even when the worker
// is still inside QUIC. Arrival order is monotonic, so only a prefix can
// be stale. No timer or goroutine is needed per packet. Requires mu.
func (p *replyPump) makeRoom(now time.Time, metrics *fecCounters) {
	before := p.size
	for p.size != 0 && now.Sub(p.ring[p.head].at) >= replyMaxAge {
		p.advance()
	}
	if before != p.size {
		metrics.replyExpired.Add(uint64(before - p.size))
	}
	if p.size == len(p.ring) {
		p.advance()
		metrics.replyEvicted.Add(1)
	}
}

type adaptiveRelay struct {
	ctx          context.Context
	cancel       context.CancelFunc
	group        *sync.WaitGroup
	slots        chan struct{}
	metrics      *fecCounters
	write        func([]byte) error
	pressure     replyPressure // reader goroutine only
	train        replyTrain    // reader goroutine only
	denseSlots   chan struct{} // nil unless I negotiated history
	reportQueued func()
	lastReport   time.Time     // reader goroutine only
	queueWait    time.Duration // serial writer only; cleared before returning to inline writes
	mu           sync.Mutex    // protects worker ownership and ring, never held over I/O
	pump         *replyPump
}

func (f *datagramFEC) relayAdaptive(ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup, src io.Reader, stream datagramSender, touch, oversize func()) {
	r := adaptiveRelay{ctx: ctx, cancel: cancel, group: wg, slots: replySlots, metrics: f.metrics}
	if f.denseReplies {
		r.denseSlots = denseReplySlots
	}
	if f.queued != nil {
		r.reportQueued = f.queued
	} else if f.pressure != nil && f.cc != nil {
		if sender, ok := f.cc.CongestionControlEx.(interface{ ObservePendingReplies() }); ok {
			r.reportQueued = sender.ObservePendingReplies
		}
	}
	r.write = func(p []byte) error {
		err := f.sendQueued(stream, p, r.queueWait)
		if err == nil {
			touch()
		} else if _, tooLarge := errors.AsType[*quic.DatagramTooLargeError](err); tooLarge {
			if oversize != nil {
				oversize()
			}
			return nil
		}
		return err
	}
	var packet [1 + MaxUDPPayload]byte
	for ctx.Err() == nil {
		n, err := src.Read(packet[:])
		if err != nil || ctx.Err() != nil {
			return
		}
		if n > MaxUDPPayload {
			if oversize != nil {
				oversize()
			}
			continue
		}
		if err := r.submit(packet[:n]); err != nil {
			return
		}
	}
}

func (r *adaptiveRelay) submit(data []byte) error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	dense := r.denseSlots != nil && r.train.observe(len(data), now)
	r.mu.Lock()
	if p := r.pump; p != nil {
		p.makeRoom(now, r.metrics)
		item := &p.ring[(p.head+p.size)%len(p.ring)]
		item.at, item.n = now, copy(item.packet[:], data)
		p.size++
		if p.size > 1 || dense {
			p.active = now
		}
		if p.size == 1 {
			select {
			case p.wake <- struct{}{}:
			default:
			}
		}
		// A rapid set of send calls does not tell us how many replies
		// still await submission. Signal only on a real, ageing queue.
		report := r.reportQueued != nil && p.size >= trainPackets &&
			now.Sub(p.ring[p.head].at) >= burstSpan && now.Sub(r.lastReport) >= burstSpan/2
		r.mu.Unlock()
		if report {
			r.lastReport = now
			r.reportQueued()
		}
		return nil
	}
	r.mu.Unlock()
	if err := r.write(data); err != nil {
		return err
	}
	// Preserve G's faster reaction to actual blocking. Under a steady
	// train, separate socket reads before the first blocked submission.
	// The triggering datagram was already submitted inline exactly once.
	if r.pressure.observe(now, time.Now()) {
		r.train = replyTrain{}
		r.start()
	} else if dense {
		r.startPump(r.denseSlots)
	}
	return nil
}

// Only the reader can start a writer. On saturation, retry on the next
// sample and keep submitting inline without waiting for a permit.
func (r *adaptiveRelay) start() {
	r.startPump(nil)
}

func (r *adaptiveRelay) startPump(denseSlot chan struct{}) {
	if r.ctx.Err() != nil {
		return
	}
	if denseSlot != nil {
		select {
		case denseSlot <- struct{}{}:
		default:
			return
		}
	}
	select {
	case r.slots <- struct{}{}:
		p := &replyPump{wake: make(chan struct{}, 1), active: time.Now(), denseSlot: denseSlot}
		if denseSlot != nil {
			r.metrics.denseReplyQueues.Add(1)
			r.pressure = replyPressure{}
		}
		r.mu.Lock()
		r.pump = p
		r.mu.Unlock()
		r.metrics.replyQueues.Add(1)
		r.group.Go(func() { r.run(p) })
	default:
		if denseSlot != nil {
			<-denseSlot
		}
	}
}

func (r *adaptiveRelay) run(p *replyPump) {
	ticker := time.NewTicker(replyQuiet / 3)
	defer ticker.Stop()
	defer func() {
		r.mu.Lock()
		if r.pump == p {
			r.release()
		}
		r.mu.Unlock()
	}()
	var packet [MaxUDPPayload]byte
	for r.ctx.Err() == nil {
		r.mu.Lock()
		if p.size == 0 {
			// No pending or in-flight send. Release under the same lock
			// used by submit, so a packet cannot land in a retired ring.
			if time.Since(p.active) >= replyQuiet {
				r.release()
				r.mu.Unlock()
				return
			}
			r.mu.Unlock()
			select {
			case <-r.ctx.Done():
				return
			case <-p.wake:
			case <-ticker.C:
			}
			continue
		}
		item := &p.ring[p.head]
		at, n := item.at, item.n
		copy(packet[:n], item.packet[:n])
		p.advance()
		r.mu.Unlock()

		// Bound admission time, not the lifetime of a datagram already
		// passed to QUIC. Never time out, reorder or retry a submitted send.
		wait := time.Since(at)
		if wait >= replyMaxAge {
			r.metrics.replyExpired.Add(1)
			continue
		}
		if r.ctx.Err() != nil {
			return
		}
		r.queueWait = wait
		if err := r.write(packet[:n]); err != nil {
			r.cancel()
			return
		}
		peak := &r.metrics.replyMaxWaitUS
		for us, old := uint64(wait.Microseconds()), peak.Load(); us > old && !peak.CompareAndSwap(old, us); old = peak.Load() {
		}
	}
}

// Requires mu. Only run releases its own permit, after write returns.
func (r *adaptiveRelay) release() {
	if r.pump.denseSlot != nil {
		<-r.pump.denseSlot
	}
	r.pump = nil
	r.queueWait = 0
	<-r.slots
	r.metrics.replyReleased.Add(1)
}
