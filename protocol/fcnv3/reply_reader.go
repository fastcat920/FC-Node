package fcnv3

import (
	"context"
	"io"
	"sync"
	"time"
)

// On high-delay paths, a full HTTP/3 send queue can stall a relay long
// enough to overflow the upstream socket. Separate socket reads from
// stream submissions only after observing sustained demand. This doesn't
// change QUIC's send queue, congestion window or datagram semantics.
const (
	replyMinRTT = 200 * time.Millisecond
	replySample = 8 * burstTrain
	replySpan   = 8 * burstSpan
	replyDepth  = 1280 // 160 ms at 8 kpps, including bursts after a stall.
)

// Bound the large fixed-size rings independently of receive reservations.
// At most ~11.4 MiB of packet storage across the whole relay on 64-bit.
var replySlots = make(chan struct{}, 8)

// F's non-overlapping demand sample. I already has the arrival time.
// F passes a zero timestamp to read the clock only at the two boundaries.
type replyTrain struct {
	count int
	start time.Time
}

func (t *replyTrain) observe(n int, now time.Time) bool {
	if n < fecMinSize || n > MaxUDPPayload {
		return false
	}
	t.count++
	if t.count != 1 && t.count != replySample {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}
	if t.count == 1 {
		t.start = now
		return false
	}
	t.count = 0
	elapsed := now.Sub(t.start)
	return elapsed >= 0 && elapsed <= replySpan
}

type relayReply struct {
	packet [1 + MaxUDPPayload]byte // preserve the oversize sentinel
	n      int
}

type replyReader struct {
	life    context.Context
	group   *sync.WaitGroup
	src     io.Reader
	metrics *fecCounters
	slots   chan struct{}

	// The consumer alone observes the initial sample and starts the worker.
	// The worker then owns src and publishes err by closing ready.
	replyTrain
	ready chan relayReply
	err   error
}

func (f *datagramFEC) replies(ctx context.Context, wg *sync.WaitGroup, src io.Reader) io.Reader {
	if f == nil || !f.bufferBursts || f.stats().MinRTT < replyMinRTT {
		return src
	}
	return &replyReader{life: ctx, group: wg, src: src, slots: replySlots, metrics: f.metrics}
}

func (r *replyReader) Read(p []byte) (int, error) {
	if len(p) < 1+MaxUDPPayload {
		return 0, io.ErrShortBuffer
	}
	if err := r.life.Err(); err != nil {
		return 0, err
	}
	if r.ready == nil {
		n, err := r.src.Read(p)
		if err == nil && r.replyTrain.observe(n, time.Time{}) {
			r.begin()
		}
		return n, err
	}
	select {
	case <-r.life.Done():
		return 0, r.life.Err()
	case next, ok := <-r.ready:
		if !ok {
			return 0, r.err
		}
		return copy(p, next.packet[:next.n]), nil
	}
}

func (r *replyReader) begin() {
	select {
	case r.slots <- struct{}{}:
		r.ready = make(chan relayReply, replyDepth)
		r.metrics.replyQueues.Add(1)
		r.group.Go(r.fill)
	default: // All slots busy. Continue reading inline and retry next sample.
	}
}

func (r *replyReader) fill() {
	defer func() {
		// Publish EOF after queued replies, keeping the lease while they
		// drain. relayUDP cancels on either direction exiting, closes the
		// socket to interrupt Read, then waits for this worker.
		close(r.ready)
		<-r.life.Done()
		<-r.slots
	}()
	var next relayReply
	for r.life.Err() == nil {
		n, err := r.src.Read(next.packet[:])
		if err != nil {
			r.err = err
			return
		}
		next.n = n
		select {
		case r.ready <- next:
			continue
		default:
			r.metrics.replyWaits.Add(1)
		}
		select {
		case <-r.life.Done():
			r.err = r.life.Err()
			return
		case r.ready <- next:
		}
	}
	r.err = r.life.Err()
}
