package fcnv3

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/metacubex/quic-go"
)

func TestAdaptivePressureNeedsBacklog(t *testing.T) {
	for _, tc := range []struct {
		name      string
		gap, cost time.Duration
		want      bool
	}{
		{"dense reads alone", time.Microsecond, 2 * time.Microsecond, false},
		{"sparse slow sends", time.Millisecond, time.Millisecond, false},
		{"blocked writer with ready input", 10 * time.Microsecond, time.Millisecond, true},
		{"repeated small stalls", 20 * time.Microsecond, 80 * time.Microsecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var pressure replyPressure
			now := time.Unix(1, 0)
			started := false
			for i := 0; i < 64; i++ {
				done := now.Add(tc.cost)
				if pressure.observe(now, done) {
					started = true
					break
				}
				now = done.Add(tc.gap)
			}
			if started != tc.want {
				t.Fatalf("trigger=%v", started)
			}
		})
	}
	var pressure replyPressure
	now := time.Unix(1, 0)
	pressure.observe(now, now.Add(40*time.Millisecond))
	now = now.Add(40 * time.Millisecond)
	for i := 0; i < 200; i++ {
		now = now.Add(time.Millisecond)
		if pressure.observe(now, now) {
			t.Fatal("pressure leaked across quiet period")
		}
	}
}

func TestAdaptivePressureAfterLongSubmission(t *testing.T) {
	// A single stall outlasts the observation window. Require eight more
	// ready reads *after* it before admitting a worker, then forget it.
	var pressure replyPressure
	now := time.Unix(1, 0)
	end := now.Add(40 * time.Millisecond)
	if pressure.observe(now, end) {
		t.Fatal("one slow submission was sufficient")
	}
	for i := 1; i <= 32; i++ {
		read := end.Add(time.Duration(i) * 30 * time.Microsecond)
		if pressure.observe(read, read) != (i == 8) {
			t.Fatalf("unexpected decision on ready read %d", i)
		}
	}
}

func adaptiveFixture(write func([]byte) error) *adaptiveRelay {
	ctx, cancel := context.WithCancel(context.Background())
	return &adaptiveRelay{ctx: ctx, cancel: cancel, slots: make(chan struct{}, 1), group: new(sync.WaitGroup), metrics: new(fecCounters), write: write}
}

func TestPendingRepliesNeedDepthAndAge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := adaptiveFixture(nil)
		defer r.cancel()
		r.pump = new(replyPump) // hold submissions to model a blocked worker
		reports := 0
		r.reportQueued = func() {
			if !r.mu.TryLock() {
				t.Fatal("reported under the ring lock")
			}
			r.mu.Unlock()
			reports++
		}
		push := func(n int) {
			t.Helper()
			for range n {
				if err := r.submit([]byte{1}); err != nil {
					t.Fatal(err)
				}
			}
		}
		push(1)
		time.Sleep(burstSpan)
		push(trainPackets - 2)
		if reports != 0 {
			t.Fatal("reported a shallow queue")
		}
		push(1)
		push(trainPackets)
		time.Sleep(burstSpan/2 - time.Nanosecond)
		push(1)
		if reports != 1 {
			t.Fatal("missing or repeated report", reports)
		}
		time.Sleep(time.Nanosecond)
		push(1)
		if reports != 2 {
			t.Fatal("did not refresh continuing backlog")
		}
		time.Sleep(replyMaxAge)
		push(2 * trainPackets)
		if reports != 2 || r.pump.size != 2*trainPackets {
			t.Fatal("old replies or a fresh burst affected the signal")
		}
	})
}

func TestAdaptiveRelaySwitchAndRetire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got []byte
		r := adaptiveFixture(func(p []byte) error {
			if p[0]%32 == 0 {
				time.Sleep(2 * time.Millisecond)
			}
			got = append(got, p...)
			return nil
		})
		defer r.cancel()
		for step := 0; step < 2; step++ {
			for i := 0; i < 32; i++ {
				pkt := []byte{byte(32*step + i)}
				if err := r.submit(pkt); err != nil {
					t.Fatal(err)
				}
				pkt[0] = 255 // source buffer may be reused immediately
			}
			synctest.Wait()
			if len(r.slots) != 1 || r.metrics.replyQueues.Load() != uint64(step+1) {
				t.Fatal("worker not active")
			}
			// A quiet worker must retire without another input or deadline on Read.
			time.Sleep(replyQuiet + time.Millisecond)
			synctest.Wait()
			if len(r.slots) != 0 || r.metrics.replyReleased.Load() != uint64(step+1) {
				t.Fatal("permit leaked")
			}
		}
		r.group.Wait()
		if len(got) != 64 {
			t.Fatal(len(got))
		}
		for i, v := range got {
			if int(v) != i {
				t.Fatalf("out of order at %d: %v", i, got)
			}
		}
	})
}

func TestAdaptiveRelayStaleNotAdmitted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got []byte
		gate := make(chan struct{})
		r := adaptiveFixture(func(p []byte) error {
			got = append(got, p...)
			if p[0] == 0 {
				<-gate
			}
			return nil
		})
		defer r.cancel()
		r.start()
		r.submit([]byte{0})
		synctest.Wait()
		r.submit([]byte{1})
		time.Sleep(replyMaxAge / 2)
		r.submit([]byte{2})
		time.Sleep(replyMaxAge / 2)
		r.submit([]byte{3})
		close(gate)
		synctest.Wait()
		if !bytes.Equal(got, []byte{0, 2, 3}) {
			t.Fatalf("stale reply after stalled submit: %v", got)
		}
		s := r.metrics.snapshot()
		if s.ReplyExpired != 1 || s.ReplyEvicted != 0 || s.ReplyMaxWaitUS != uint64((replyMaxAge/2).Microseconds()) {
			t.Fatalf("bad accounting %+v", s)
		}
		r.cancel()
		r.group.Wait()
		if len(r.slots) != 0 || r.metrics.replyReleased.Load() != 1 {
			t.Fatal("worker survived close")
		}
	})
}

func TestAdaptiveRelayDeadlineWithoutMoreInput(t *testing.T) {
	// No further reader calls to makeRoom. The worker must still check
	// freshness when the in-flight submission finally returns.
	synctest.Test(t, func(t *testing.T) {
		var sent []byte
		gate := make(chan struct{})
		r := adaptiveFixture(func(p []byte) error {
			sent = append(sent, p...)
			if p[0] == 0 {
				<-gate
			}
			return nil
		})
		defer r.cancel()
		r.start()
		send := func(n byte) {
			t.Helper()
			if err := r.submit([]byte{n}); err != nil {
				t.Fatal(err)
			}
		}
		send(0)
		synctest.Wait()
		send(1)
		time.Sleep(time.Microsecond)
		send(2)
		time.Sleep(replyMaxAge - time.Microsecond)
		close(gate)
		synctest.Wait()
		s := r.metrics.snapshot()
		if !bytes.Equal(sent, []byte{0, 2}) || s.ReplyExpired != 1 ||
			s.ReplyEvicted != 0 || s.ReplyMaxWaitUS != uint64(replyMaxAge.Microseconds()-1) {
			t.Fatalf("sent=%v, counters=%+v", sent, s)
		}
		r.cancel()
		r.group.Wait()
	})
}

func TestAdaptiveRelayBoundAndOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got []int
		gate := make(chan struct{})
		r := adaptiveFixture(func(p []byte) error {
			got = append(got, int(binary.BigEndian.Uint32(p)))
			<-gate
			return nil
		})
		defer r.cancel()
		r.start()
		r.submit(make([]byte, 4))
		synctest.Wait()
		for n := 1; n <= adaptiveDepth+7; n++ {
			var payload [4]byte
			binary.BigEndian.PutUint32(payload[:], uint32(n))
			if err := r.submit(payload[:]); err != nil {
				t.Fatal(err)
			}
		}
		if len(got) != 1 || r.metrics.replyEvicted.Load() != 7 || r.metrics.replyExpired.Load() != 0 {
			t.Fatal("reader blocked or over capacity")
		}
		close(gate)
		synctest.Wait()
		if len(got) != 1+adaptiveDepth || got[0] != 0 || !slices.IsSorted(got) {
			t.Fatal("queue size/order")
		}
		for i, v := range got[1:] {
			if v != 8+i {
				t.Fatalf("eviction at %d: %d", i, v)
			}
		}
		r.cancel()
		r.group.Wait()
	})
}

func TestAdaptiveRelayLeaseAndFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fail := false
		calls := 0
		r := adaptiveFixture(func([]byte) error {
			calls++
			time.Sleep(time.Millisecond)
			if fail {
				return io.ErrClosedPipe
			}
			return nil
		})
		defer r.cancel()
		r.slots <- struct{}{}
		for i := 0; i < 16; i++ {
			if err := r.submit(nil); err != nil {
				t.Fatal(err)
			}
		}
		if r.metrics.replyQueues.Load() != 0 || calls != 16 {
			t.Fatal("slot exhaustion did not preserve inline handling")
		}
		<-r.slots
		r.start()
		fail = true
		r.submit(nil)
		r.submit(nil)
		r.group.Wait()
		if calls != 17 || len(r.slots) != 0 || !errors.Is(r.ctx.Err(), context.Canceled) {
			t.Fatal("worker error did not abort relay")
		}
		if err := r.submit(nil); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

type adaptiveSender func([]byte) error

func (s adaptiveSender) SendDatagram(p []byte) error { return s(p) }

func TestAdaptiveRelayWireLimits(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := &datagramFEC{adaptive: true, metrics: new(fecCounters), stats: func() quic.ConnectionStats { t.Fatal("unexpected RTT lookup"); return quic.ConnectionStats{} }}
	sizes := []int{MaxUDPPayload + 1, 0, 1, 2}
	src := replySource(func(p []byte) (int, error) {
		if len(sizes) == 0 {
			return 0, io.EOF
		}
		n := sizes[0]
		sizes = sizes[1:]
		return n, nil
	})
	sent, oversize, activity := 0, 0, 0
	sender := adaptiveSender(func(p []byte) error {
		sent++
		if len(p) != sent || p[0] != 0 {
			t.Fatalf("bad UDP payload %v", p)
		}
		if sent == 2 {
			return &quic.DatagramTooLargeError{}
		}
		return nil
	})
	var wg sync.WaitGroup
	f.relayAdaptive(ctx, cancel, &wg, src, sender, func() { activity++ }, func() { oversize++ })
	cancel()
	wg.Wait()
	if sent != 3 || activity != 2 || oversize != 2 {
		t.Fatalf("sent=%d touches=%d oversize=%d", sent, activity, oversize)
	}
}

func TestAdaptiveRelayCancelBlockedWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		sends := 0
		r := adaptiveFixture(func(p []byte) error {
			sends++
			<-gate
			return nil
		})
		defer r.cancel()
		r.start()
		if err := r.submit([]byte{1}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := r.submit([]byte{2}); err != nil {
			t.Fatal(err)
		}
		r.cancel()
		time.Sleep(2 * replyQuiet)
		synctest.Wait()
		if sends != 1 || len(r.slots) != 1 {
			t.Fatal("writer retired during SendDatagram")
		}
		close(gate)
		r.group.Wait()
		if sends != 1 || len(r.slots) != 0 || r.metrics.replyReleased.Load() != 1 {
			t.Fatal("sent after cancel or leaked permit")
		}
	})
}

func TestAdaptivePressureExpiresBeforeEviction(t *testing.T) {
	// Put the expired prefix across the ring wrap and keep the third
	// item just inside the deadline. This also covers a stalled writer.
	p := &replyPump{head: adaptiveDepth - 1, size: adaptiveDepth}
	m := new(fecCounters)
	now := time.Now()
	for i := range p.ring {
		p.ring[i].at = now
	}
	p.ring[p.head].at = now.Add(-2 * replyMaxAge)
	p.ring[0].at = now.Add(-replyMaxAge)
	p.ring[1].at = now.Add(-replyMaxAge + time.Nanosecond)
	p.makeRoom(now, m)
	if p.head != 1 || p.size != adaptiveDepth-2 || m.replyExpired.Load() != 2 || m.replyEvicted.Load() != 0 {
		t.Fatal("incorrect stale prefix handling")
	}
}
