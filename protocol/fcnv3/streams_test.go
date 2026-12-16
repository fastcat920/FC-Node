package fcnv3

import (
	"context"
	"testing"
	"time"
)

func awaitStreams(t *testing.T, s *Server, n, q int) ConnectionStats {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for {
		st := s.ConnectionStats()
		if st.Streams == n && st.Waiting == q {
			return st
		}
		if time.Now().After(end) {
			t.Fatalf("want %d active, %d pending: %+v", n, q, st)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestStreamQueue(t *testing.T) {
	target, _ := startTestEcho(t)
	s, cfg := startTestServer(t, target, func(cfg *ServerConfig) { cfg.ConnectionLimits = ConnectionLimits{MaxStreams: 1, MaxPendingStreams: 1} })
	c := newTestClient(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	first := dialTestStream(t, ctx, c, target)
	checkEcho(t, first, []byte("first"))
	second := dialTestStream(t, ctx, c, target)
	awaitStreams(t, s, 1, 1)
	pooled, err := c.acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := connectStatus(t, ctx, pooled, target, testAccount, testSecret); got != 503 {
		t.Fatalf("overflow status %d", got)
	}
	first.Close()
	checkEcho(t, second, []byte("queued"))
	second.Close()
	st := awaitStreams(t, s, 0, 0)
	if st.QueueFull != 1 || st.Queued != 1 || st.Returned != 2 || st.PeakStreams != 1 {
		t.Fatal(st)
	}
}

func TestStreamWaitCancellation(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		ctx, stop := context.WithCancel(t.Context())
		req, cancel := context.WithCancel(t.Context())
		s := &Server{ctx: ctx}
		s.capacity.stats.ConnectionLimits, _ = (ConnectionLimits{MaxStreams: 1}).WithDefaults()
		c := new(serverConnection)
		s.take(c, false)
		done := make(chan string, 1)
		go func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			done <- s.acquire(req, t.Context(), c, false)
		}()
		awaitStreams(t, s, 1, 1)
		if shutdown {
			stop()
		} else {
			cancel()
		}
		if got := <-done; got != "lease_canceled" {
			t.Fatal(got)
		}
		stop()
		cancel()
		s.mu.Lock()
		s.giveBack(c, false)
		s.mu.Unlock()
		st := awaitStreams(t, s, 0, 0)
		if st.QueueExpired != 0 || st.Admitted != st.Returned {
			t.Fatal(st)
		}
	}
}

func TestDefaultStreamAccountingLoad(t *testing.T) {
	s := &Server{ctx: t.Context()}
	s.capacity.stats.ConnectionLimits, _ = (ConnectionLimits{}).WithDefaults()
	var connections [64]serverConnection
	for round := 0; round < 10; round++ {
		for i := range connections {
			c := &connections[i]
			for j := 0; j < 128; j++ {
				if r := s.acquire(t.Context(), t.Context(), c, j < 32); r != "" {
					t.Fatal(r)
				}
			}
		}
		st := s.ConnectionStats()
		if st.Streams != 8192 || st.UDPStreams != 2048 || s.blocked(new(serverConnection), false) != "global_stream_limit" {
			t.Fatal(st)
		}
		for i := range connections {
			for j := 0; j < 128; j++ {
				s.giveBack(&connections[i], j < 32)
			}
		}
	}
	if st := s.ConnectionStats(); st.Streams != 0 || st.UDPStreams != 0 || st.Returned != 81920 {
		t.Fatal(st)
	}
}

func TestQUICStreamLoad(t *testing.T) {
	target, _ := startTestEcho(t)
	s, cfg := startTestServer(t, target)
	if q := s.quicOptions(); q.MaxIncomingStreams != 256 || q.HandshakeIdleTimeout != 8*time.Second {
		t.Fatal("wrong QUIC profile")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	client := newTestClient(t, cfg)
	for range 128 {
		checkEcho(t, dialTestStream(t, ctx, client, target), []byte("load"))
	}
	st := awaitStreams(t, s, 128, 0)
	if st.Active != 1 {
		t.Fatal(st)
	}
	client.Close()
	st = awaitStreams(t, s, 0, 0)
	if st.Returned != 128 {
		t.Fatal(st)
	}
}
