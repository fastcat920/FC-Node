package fcnv3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/quic-go"
)

type replySource func([]byte) (int, error)

func (s replySource) Read(p []byte) (int, error) { return s(p) }

func replyFixture(t *testing.T, src io.Reader) (*replyReader, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f := &datagramFEC{metrics: &fecCounters{}, bufferBursts: true, stats: func() quic.ConnectionStats {
		return quic.ConnectionStats{MinRTT: replyMinRTT}
	}}
	wg := new(sync.WaitGroup)
	r := f.replies(ctx, wg, src).(*replyReader)
	r.slots = make(chan struct{}, 1)
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("reply worker stuck")
		}
		if len(r.slots) != 0 {
			t.Error("slot leaked")
		}
	})
	return r, cancel
}

func TestReplyReaderEligibility(t *testing.T) {
	src := new(bytes.Buffer)
	ctx := context.Background()
	var wg sync.WaitGroup
	for _, f := range []*datagramFEC{
		nil, {},
		{bufferBursts: true, stats: func() quic.ConnectionStats { return quic.ConnectionStats{MinRTT: replyMinRTT - time.Nanosecond} }},
	} {
		if f.replies(ctx, &wg, src) != src {
			t.Fatal("legacy or short path should stay inline")
		}
	}
	size := fecMinSize - 1
	r, _ := replyFixture(t, replySource(func(_ []byte) (int, error) { return size, nil }))
	var packet [1 + MaxUDPPayload]byte
	if _, err := r.Read(packet[:MaxUDPPayload]); !errors.Is(err, io.ErrShortBuffer) {
		t.Fatal(err)
	}
	for range replySample * 2 {
		if n, err := r.Read(packet[:]); err != nil || n != size {
			t.Fatal(n, err)
		}
	}
	if r.count != 0 || r.ready != nil {
		t.Fatal("short replies reserved capacity")
	}
	size = MaxUDPPayload
	for range replySample - 1 {
		if _, err := r.Read(packet[:]); err != nil {
			t.Fatal(err)
		}
	}
	if r.ready != nil {
		t.Fatal("premature reservation")
	}
	r.start = time.Now().Add(-2 * replySpan)
	if _, err := r.Read(packet[:]); err != nil || r.ready != nil || r.count != 0 {
		t.Fatal("sparse traffic activated reader")
	}
	r.slots <- struct{}{}
	r.begin()
	if r.ready != nil || r.metrics.snapshot().ReplyQueues != 0 {
		t.Fatal("used busy slot")
	}
	<-r.slots
}

func TestReplyReaderHandoffAndDrain(t *testing.T) {
	sizes := []int{fecMinSize, 0, 1 + MaxUDPPayload, MaxUDPPayload, 1, 7}
	sourceN := 0
	r, _ := replyFixture(t, replySource(func(p []byte) (int, error) {
		if sourceN == len(sizes) {
			return 0, io.EOF
		}
		n := sizes[sourceN]
		sourceN++
		for i := range p[:n] {
			p[i] = byte(sourceN)
		}
		return n, nil
	}))
	var p [1 + MaxUDPPayload]byte
	r.count = replySample - 1
	r.start = time.Now()
	for i, want := range sizes {
		n, err := r.Read(p[:])
		if err != nil || n != want || !bytes.Equal(p[:n], bytes.Repeat([]byte{byte(i + 1)}, want)) {
			t.Fatalf("packet %d: n=%d err=%v", i, n, err)
		}
		clear(p[:])
	}
	for range 2 {
		if n, err := r.Read(p[:]); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatal(n, err)
		}
	}
	if r.ready == nil || cap(r.ready) != replyDepth || len(r.slots) != 1 || r.metrics.snapshot().ReplyQueues != 1 {
		t.Fatal("missing reservation or released before consumer exit")
	}
}

func TestReplyReaderCancelFull(t *testing.T) {
	r, cancel := replyFixture(t, replySource(func(p []byte) (int, error) { return len(p), nil }))
	r.begin()
	deadline := time.Now().Add(3 * time.Second)
	for r.metrics.snapshot().ReplyWaits == 0 {
		if time.Now().After(deadline) {
			t.Fatal("queue never filled")
		}
		time.Sleep(time.Millisecond)
	}
	if len(r.ready) != replyDepth || r.metrics.snapshot().ReplyWaits != 1 {
		t.Fatal("unexpected queue pressure")
	}
	cancel()
	var p [1 + MaxUDPPayload]byte
	if _, err := r.Read(p[:]); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestReplyReaderCancelWhileBlocked(t *testing.T) {
	entered, stop := make(chan struct{}), make(chan struct{})
	r, cancel := replyFixture(t, replySource(func(_ []byte) (int, error) {
		close(entered)
		<-stop
		return 0, io.ErrClosedPipe
	}))
	defer close(stop) // relayUDP closes the socket to unblock the read
	r.begin()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("worker never read")
	}
	cancel()
	var p [1 + MaxUDPPayload]byte
	if _, err := r.Read(p[:]); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if len(r.slots) != 1 {
		t.Fatal("slot released before worker stopped")
	}
}
