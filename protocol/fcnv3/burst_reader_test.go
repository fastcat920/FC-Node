package fcnv3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

type burstSource struct {
	in chan []byte
}

func (s burstSource) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	select {
	case p, ok := <-s.in:
		if !ok {
			return nil, io.EOF
		}
		return p, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type reservableSource struct {
	burstSource
	refs    atomic.Int32
	decline bool
}

func (s *reservableSource) ReserveDatagramBurst() func() {
	if s.decline {
		return nil
	}
	s.refs.Add(1)
	return func() { s.refs.Add(-1) }
}

func busyReader(life context.Context, src datagramReceiver) *burstReader {
	return (&datagramFEC{bufferBursts: true, metrics: &fecCounters{}}).burstReader(life, src)
}

func fillTrain(r *burstReader, slots chan struct{}) {
	start := time.Now()
	for i := range burstTrain {
		r.observe(start.Add(time.Duration(i)*time.Microsecond), slots)
	}
}

// Re-acquire the only slot. The releasing worker or AfterFunc must have
// completed all work on the source by this point.
func waitForBurstSlot(t *testing.T, slots chan struct{}) {
	t.Helper()
	select {
	case slots <- struct{}{}:
		<-slots
	case <-time.After(2 * time.Second):
		t.Fatal("leaked burst reader")
	}
}

func TestBurstReservationScopedToAssociation(t *testing.T) {
	life, cancel := context.WithCancel(t.Context())
	defer cancel()
	src := &reservableSource{burstSource: burstSource{in: make(chan []byte, 1)}}
	slots := make(chan struct{}, 1)
	r := busyReader(life, src)
	start := time.Now().Add(-time.Second)
	for i := range 2 * burstTrain {
		r.observe(start.Add(time.Duration(i)*time.Millisecond), slots)
	}
	if len(slots) != 0 {
		t.Fatal("sparse traffic allocated a buffer")
	}
	fillTrain(r, slots)
	if !r.expanded || src.refs.Load() != 1 || r.packets != nil || r.metrics.snapshot().BurstReservations != 1 {
		t.Fatal("missing direct reservation or duplicate reader")
	}
	ctx, stop := context.WithCancel(life)
	stop()
	if _, err := r.ReceiveDatagram(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for range 3 * burstTrain {
		src.in <- make([]byte, 128)
		if _, err := r.ReceiveDatagram(life); err != nil {
			t.Fatal(err)
		}
	}
	if src.refs.Load() != 1 || !r.expanded || r.metrics.snapshot().BurstReaders != 0 {
		t.Fatal("lost or duplicated the reservation")
	}
	other := busyReader(life, src)
	fillTrain(other, slots)
	if other.expanded || other.packets != nil {
		t.Fatal("permit limit ignored")
	}
	cancel()
	waitForBurstSlot(t, slots)
	if src.refs.Load() != 0 {
		t.Fatal("context cancellation did not release queue capacity")
	}
}

func TestReplyLaunchReservation(t *testing.T) {
	for _, tc := range []struct {
		name                                    string
		interval                                time.Duration
		noTrain, relay, decline, occupied, want bool
	}{
		{name: "paced", interval: 2 * time.Millisecond, want: true},
		{name: "dense", interval: time.Microsecond, want: true},
		{name: "sparse", interval: 3 * time.Millisecond},
		{name: "unconfirmed", interval: time.Millisecond, noTrain: true},
		{name: "relay", interval: time.Millisecond, relay: true},
		{name: "declined", interval: time.Millisecond, decline: true},
		{name: "no permits", interval: time.Millisecond, occupied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			life, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := &datagramFEC{bufferBursts: true, metrics: &fecCounters{}}
			if !tc.noTrain {
				f.train = func() {}
			}
			src := &reservableSource{decline: tc.decline}
			var r *burstReader
			if tc.relay {
				r = f.burstReader(life, src)
			} else {
				r = f.replyBurstReader(life, src)
			}
			slots := make(chan struct{}, 1)
			if tc.occupied {
				slots <- struct{}{}
			}
			start := time.Now().Add(-time.Second)
			for i := range burstTrain {
				if src.refs.Load() != 0 {
					t.Fatal("reserved before the first train")
				}
				r.observe(start.Add(time.Duration(i)*tc.interval), slots)
			}
			if tc.occupied {
				<-slots
			}
			if r.expanded != tc.want || (src.refs.Load() == 1) != tc.want || r.packets != nil || len(slots) != int(src.refs.Load()) {
				t.Fatal("unexpected early reservation", r.expanded, len(slots))
			}
			if !tc.want {
				src.decline = false
				for i := range burstTrain {
					r.observe(start.Add(200*time.Millisecond+time.Duration(i)*time.Millisecond), slots)
				}
				if r.expanded || len(slots) != 0 {
					t.Fatal("a later train used the startup threshold")
				}
				fillTrain(r, slots)
			}
			if !r.expanded || r.metrics.snapshot().BurstReservations != 1 || r.packets != nil {
				t.Fatal("missing regular reservation")
			}
			cancel()
			waitForBurstSlot(t, slots)
			if src.refs.Load() != 0 {
				t.Fatal("queue not released")
			}
		})
	}
}

func TestReplyLaunchWithoutDirectReservation(t *testing.T) {
	life, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := &datagramFEC{bufferBursts: true, train: func() {}, metrics: &fecCounters{}}
	slots := make(chan struct{}, 1)
	r := f.replyBurstReader(life, burstSource{})
	start := time.Now().Add(-time.Second)
	for i := range burstTrain {
		r.observe(start.Add(time.Duration(i)*time.Millisecond), slots)
	}
	if len(slots) != 0 || r.packets != nil {
		t.Fatal("paced replies started a worker")
	}
	fillTrain(r, slots)
	if r.packets == nil || r.metrics.snapshot().BurstReaders != 1 {
		t.Fatal("regular fallback disabled")
	}
	cancel()
	waitForBurstSlot(t, slots)
}

func TestBurstReaderDeliversFIFOThenError(t *testing.T) {
	src := burstSource{make(chan []byte, burstDepth+64)}
	for i := range cap(src.in) {
		src.in <- []byte{byte(i)}
	}
	close(src.in)
	slots := make(chan struct{}, 1)
	r := busyReader(t.Context(), src)
	fillTrain(r, slots)
	if cap(r.packets) != burstDepth || r.metrics.snapshot().BurstReaders != 1 {
		t.Fatal("expected one bounded reader")
	}
	timeout := time.After(2 * time.Second)
	for r.metrics.burstWaits.Load() == 0 {
		select {
		case <-timeout:
			t.Fatal("queue failed to fill")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.ReceiveDatagram(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for i := range cap(src.in) {
		p, err := r.ReceiveDatagram(t.Context())
		if err != nil || !bytes.Equal(p, []byte{byte(i)}) {
			t.Fatal("out of order after pressure", i, p, err)
		}
	}
	if _, err := r.ReceiveDatagram(t.Context()); !errors.Is(err, io.EOF) {
		t.Fatal("missing terminal error", err)
	}
	waitForBurstSlot(t, slots)
}

func TestBurstReaderCancellation(t *testing.T) {
	for _, size := range []int{0, burstDepth + 1} {
		life, cancel := context.WithCancel(t.Context())
		src := &reservableSource{decline: true, burstSource: burstSource{in: make(chan []byte, size)}}
		for range size {
			src.in <- []byte{1}
		}
		slots := make(chan struct{}, 1)
		r := busyReader(life, src)
		fillTrain(r, slots)
		if r.packets == nil {
			cancel()
			t.Fatal("fallback not enabled")
		}
		timeout := time.After(2 * time.Second)
		for size > 0 && r.metrics.burstWaits.Load() == 0 {
			select {
			case <-timeout:
				cancel()
				t.Fatal("reader did not block")
			default:
				time.Sleep(time.Millisecond)
			}
		}
		cancel()
		waitForBurstSlot(t, slots)
		if _, err := r.ReceiveDatagram(t.Context()); !errors.Is(err, context.Canceled) {
			t.Fatal("read stale datagram after shutdown", err)
		}
	}
}

func TestBurstReaderWithPendingRepairs(t *testing.T) {
	p, wire := dualTestPackets(t)
	src := burstSource{make(chan []byte, len(wire))}
	for i, b := range wire {
		if i != 1 && i != 2 {
			src.in <- b
		}
	}
	close(src.in)
	f := dualTestFEC()
	if f.burstReader(t.Context(), src) != nil || (*datagramFEC)(nil).burstReader(t.Context(), src) != nil {
		t.Fatal("opt-in required")
	}
	f.bufferBursts = true
	r := f.burstReader(t.Context(), src)
	slots := make(chan struct{}, 1)
	fillTrain(r, slots)
	seen := map[string]bool{}
	for range p {
		item, err := f.receive(t.Context(), r, nil)
		if err != nil || seen[string(item)] {
			t.Fatal("lost or duplicate repair", err)
		}
		seen[string(item)] = true
	}
	for _, b := range p {
		if !seen[string(b)] {
			t.Fatal("corrupt recovery")
		}
	}
	if f.metrics.snapshot().Recovered != 2 {
		t.Fatal("expected both recovered payloads")
	}
	waitForBurstSlot(t, slots)
}
