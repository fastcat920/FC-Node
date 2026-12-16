package fcnv3

import (
	"context"
	"testing"
	"time"
)

func waitCapacity(t *testing.T, s *Server, active int) ConnectionStats {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		stats := s.ConnectionStats()
		if stats.Active == active {
			return stats
		}
		if time.Now().After(deadline) {
			t.Fatalf("want %d active, got %+v", active, stats)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestForwardedQUICConnections(t *testing.T) {
	target, _ := startTestEcho(t)
	server, cfg := startTestServer(t, target)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var clients []*Client
	for i := 0; i < 20; i++ {
		c := newTestClient(t, cfg)
		clients = append(clients, c)
		checkEcho(t, dialTestStream(t, ctx, c, target), []byte("shared source"))
	}
	stats := waitCapacity(t, server, 20)
	if stats.MaxConnections != 2048 || stats.MaxConnectionsPerIP != 0 || stats.Accepted != 20 || stats.Peak != 20 || server.quicOptions().MaxIdleTimeout != 60*time.Second {
		t.Fatalf("unexpected capacity: %+v", stats)
	}
	for _, c := range clients {
		c.Close()
	}
	if got := waitCapacity(t, server, 0); got.Released != 20 {
		t.Fatalf("leaked peers: %+v", got)
	}
}

func TestConfiguredQUICLimits(t *testing.T) {
	for _, tc := range []struct {
		reason     string
		max, perIP int
	}{
		{"global_connection_limit", 1, 0}, {"source_connection_limit", 2, 1},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			target, _ := startTestEcho(t)
			reports := make(chan string, 3)
			server, cfg := startTestServer(t, target, func(c *ServerConfig) {
				c.ConnectionLimits = ConnectionLimits{MaxConnections: tc.max, MaxConnectionsPerIP: tc.perIP, IdleTimeoutSeconds: 20}
				c.OnConnectionRejected = func(reason string, used int, s ConnectionStats) {
					if used != 1 || s.Active != 1 || s.GlobalRejected+s.SourceRejected != 1 {
						t.Errorf("incorrect rejection: %+v used=%d", s, used)
					}
					reports <- reason
				}
			})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			first := newTestClient(t, cfg)
			checkEcho(t, dialTestStream(t, ctx, first, target), []byte("first"))
			if server.quicOptions().MaxIdleTimeout != 20*time.Second {
				t.Fatal("idle timeout ignored")
			}
			other := newTestClient(t, cfg)
			// QUIC handshake can finish before the listener checks capacity.
			_ = other.Warm(ctx)
			select {
			case reason := <-reports:
				if reason != tc.reason {
					t.Fatal(reason)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			first.Close()
			waitCapacity(t, server, 0)
			checkEcho(t, dialTestStream(t, ctx, newTestClient(t, cfg), target), []byte("reused"))
			if got := server.ConnectionStats(); got.Accepted != 2 || got.Released != 1 || got.Peak != 1 {
				t.Fatalf("bad counters: %+v", got)
			}
		})
	}
}

func TestIdleQUICSlotReclaimed(t *testing.T) {
	target, _ := startTestEcho(t)
	s, cfg := startTestServer(t, target, func(c *ServerConfig) {
		c.ConnectionLimits = ConnectionLimits{MaxConnections: 1, IdleTimeoutSeconds: 5}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	first := newTestClient(t, cfg)
	if err := first.Warm(ctx); err != nil {
		t.Fatal(err)
	}
	waitCapacity(t, s, 1)
	for s.ConnectionStats().Active > 0 {
		select {
		case <-ctx.Done():
			t.Fatal("idle slot not released")
		case <-time.After(50 * time.Millisecond):
		}
	}
	checkEcho(t, dialTestStream(t, ctx, newTestClient(t, cfg), target), []byte("after idle"))
}
