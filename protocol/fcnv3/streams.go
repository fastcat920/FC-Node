package fcnv3

import (
	"container/list"
	"context"
	"time"
)

type StreamStats struct {
	GlobalDenied, ConnectionDenied, UDPGlobalDenied, UDPConnectionDenied                     uint64
	Streams, UDPStreams, PeakStreams, Waiting                                                int
	Admitted, Returned, Queued, QueueFull, QueueExpired, AuthFailed, SetupTimeouts, Oversize uint64
}

type streamWaiter struct {
	conn     *serverConnection
	udp      bool
	ready    chan struct{}
	deadline time.Time
	granted  bool
}

// All stream accounting and queue operations are protected by Server.mu.
func (s *Server) blocked(c *serverConnection, udp bool) string {
	st := &s.capacity.stats
	switch {
	case st.Streams >= st.MaxStreams:
		return "global_stream_limit"
	case c.active >= st.MaxStreamsPerConnection:
		return "connection_stream_limit"
	case udp && st.UDPStreams >= st.MaxUDPStreams:
		return "udp_stream_limit"
	case udp && c.udp >= st.MaxUDPStreamsPerConnection:
		return "udp_connection_stream_limit"
	}
	return ""
}

func (s *Server) take(c *serverConnection, udp bool) {
	st := &s.capacity.stats
	c.active++
	st.Streams++
	st.Admitted++
	st.PeakStreams = max(st.PeakStreams, st.Streams)
	if udp {
		c.udp++
		st.UDPStreams++
	}
}

func (s *Server) removeWaiter(e *list.Element) {
	s.waiters.Remove(e)
	s.capacity.stats.Waiting--
}

// Reserve before waking one eligible waiter. A saturated connection must
// not block unrelated connections, and a UDP limit must not block TCP.
func (s *Server) giveBack(c *serverConnection, udp bool) {
	st := &s.capacity.stats
	c.active--
	st.Streams--
	st.Returned++
	if udp {
		c.udp--
		st.UDPStreams--
	}
	if s.ctx.Err() != nil {
		return
	}
	for e := s.waiters.Front(); e != nil; e = e.Next() {
		w := e.Value.(*streamWaiter)
		if s.blocked(w.conn, w.udp) != "" || !time.Now().Before(w.deadline) {
			continue
		}
		s.take(w.conn, w.udp)
		w.granted = true
		s.removeWaiter(e)
		close(w.ready)
		break
	}
}

// Enter and return with mu held. Never hold mu while waiting for a slot.
func (s *Server) acquire(req, conn context.Context, c *serverConnection, udp bool) string {
	if s.ctx.Err() != nil {
		return "server_closing"
	}
	if req.Err() != nil || conn.Err() != nil {
		return "lease_canceled"
	}
	reason := s.blocked(c, udp)
	if reason == "" {
		s.take(c, udp)
		return ""
	}
	st := &s.capacity.stats
	if st.Waiting >= st.MaxPendingStreams {
		st.QueueFull++
		st.denied(reason)
		return reason
	}
	delay := time.Duration(st.StreamWaitMillis) * time.Millisecond
	w := &streamWaiter{conn: c, udp: udp, ready: make(chan struct{}), deadline: time.Now().Add(delay)}
	e := s.waiters.PushBack(w)
	st.Waiting++
	st.Queued++
	s.mu.Unlock()
	timer := time.NewTimer(delay)
	select {
	case <-req.Done():
	case <-conn.Done():
	case <-s.ctx.Done():
	case <-timer.C:
	case <-w.ready:
	}
	timer.Stop()
	s.mu.Lock()
	if !w.granted {
		s.removeWaiter(e)
	}
	if req.Err() != nil || conn.Err() != nil || s.ctx.Err() != nil {
		if w.granted {
			s.giveBack(c, udp)
		}
		return "lease_canceled"
	}
	if w.granted {
		return ""
	}
	st.QueueExpired++
	st.denied(reason)
	return reason
}

func (s *Server) recordSetup(ctx context.Context, err error) {
	if ctx.Err() == context.DeadlineExceeded || err == context.DeadlineExceeded {
		s.mu.Lock()
		s.capacity.stats.SetupTimeouts++
		s.mu.Unlock()
	}
}

func (s *Server) recordOversize() {
	s.mu.Lock()
	s.capacity.stats.Oversize++
	s.mu.Unlock()
}
