package fcnv3

import (
	"errors"
	"time"
)

// ConnectionLimits bounds QUIC connections and authenticated streams per listener.
// Proxies and carrier NAT can aggregate many accounts behind a single IP.
type ConnectionLimits struct {
	V32Experiment                                       string
	EnableV31                                           bool // Optional transport profile for this listener.
	MaxConnections                                      int
	MaxConnectionsPerIP                                 int
	IdleTimeoutSeconds                                  int
	MaxQUICStreams, MaxStreams, MaxStreamsPerConnection int
	MaxUDPStreams, MaxUDPStreamsPerConnection           int
	MaxPendingStreams, StreamWaitMillis                 int
}

func (c ConnectionLimits) WithDefaults() (ConnectionLimits, error) {
	if err := checkExperiment(c.V32Experiment); err != nil {
		return c, err
	}
	if c.MaxConnections == 0 {
		c.MaxConnections = 2048
	}
	if c.IdleTimeoutSeconds == 0 {
		c.IdleTimeoutSeconds = 60
	}
	if c.MaxConnections < 1 || c.MaxConnectionsPerIP < 0 || c.MaxConnectionsPerIP > c.MaxConnections {
		return c, errors.New("FCNV3 requires MaxConnections > 0 and MaxConnectionsPerIP between 0 and MaxConnections")
	}
	if c.IdleTimeoutSeconds < 5 || c.IdleTimeoutSeconds > 600 {
		return c, errors.New("FCNV3 IdleTimeoutSeconds must be 5 to 600")
	}
	if c.MaxQUICStreams == 0 {
		c.MaxQUICStreams = 256
	}
	if c.MaxStreams == 0 {
		c.MaxStreams = 8192
	}
	if c.MaxStreamsPerConnection == 0 {
		c.MaxStreamsPerConnection = min(128, c.MaxStreams, c.MaxQUICStreams)
	}
	if c.MaxUDPStreams == 0 {
		c.MaxUDPStreams = min(2048, c.MaxStreams)
	}
	if c.MaxUDPStreamsPerConnection == 0 {
		c.MaxUDPStreamsPerConnection = min(64, c.MaxStreamsPerConnection, c.MaxUDPStreams)
	}
	if c.MaxPendingStreams == 0 {
		c.MaxPendingStreams = 256
	}
	if c.StreamWaitMillis == 0 {
		c.StreamWaitMillis = 500
	}
	if c.MaxQUICStreams < 1 || c.MaxQUICStreams > 1<<20 || c.MaxStreams < 1 || c.MaxStreamsPerConnection < 1 || c.MaxStreamsPerConnection > min(c.MaxStreams, c.MaxQUICStreams) {
		return c, errors.New("FCNV3 invalid stream limits: per connection must fit QUIC and instance limits")
	}
	if c.MaxUDPStreams < 1 || c.MaxUDPStreams > c.MaxStreams || c.MaxUDPStreamsPerConnection < 1 || c.MaxUDPStreamsPerConnection > min(c.MaxStreamsPerConnection, c.MaxUDPStreams) {
		return c, errors.New("FCNV3 UDP limits must fit stream limits")
	}
	if c.MaxPendingStreams < 1 || c.MaxPendingStreams > 4096 || c.StreamWaitMillis < 1 || c.StreamWaitMillis > 500 {
		return c, errors.New("FCNV3 requires 1..4096 pending streams and 1..500 ms wait")
	}
	return c, nil
}

// ConnectionStats contains no peer addresses or account identifiers.
type ConnectionStats struct {
	StreamStats
	ConnectionLimits
	Active, Peak                                       int
	Accepted, Released, GlobalRejected, SourceRejected uint64
}

type connectionCapacity struct {
	stats    ConnectionStats
	bySource map[string]int
}

func (s *Server) ConnectionStats() ConnectionStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.capacity.stats
}

func (s *Server) reserveSource(source string) (string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &s.capacity
	if c.stats.Active >= c.stats.MaxConnections {
		c.stats.GlobalRejected++
		return "global_connection_limit", c.stats.Active
	}
	if c.stats.MaxConnectionsPerIP > 0 {
		if c.bySource[source] >= c.stats.MaxConnectionsPerIP {
			c.stats.SourceRejected++
			return "source_connection_limit", c.bySource[source]
		}
		c.bySource[source]++
	}
	c.stats.Active++
	c.stats.Accepted++
	c.stats.Peak = max(c.stats.Peak, c.stats.Active)
	return "", 0
}

func (s *Server) releaseSource(source string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &s.capacity
	c.stats.Active--
	c.stats.Released++
	if c.stats.MaxConnectionsPerIP > 0 {
		c.bySource[source]--
		if c.bySource[source] == 0 {
			delete(c.bySource, source)
		}
	}
}

func (s *Server) shouldReport(network, reason string) bool {
	key := [2]string{network, reason}
	s.rejectionMu.Lock()
	defer s.rejectionMu.Unlock()
	now := time.Now()
	if now.Before(s.nextRejectionReport[key]) {
		return false
	}
	s.nextRejectionReport[key] = now.Add(10 * time.Second)
	return true
}
