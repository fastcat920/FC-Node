package fcnv3

import (
	"errors"
	"time"
)

// ConnectionLimits applies per listener, before a CONNECT identifies a user.
// Proxies and carrier NAT can aggregate many accounts behind a single IP.
type ConnectionLimits struct {
	MaxConnections      int
	MaxConnectionsPerIP int
	IdleTimeoutSeconds  int
}

func (c ConnectionLimits) WithDefaults() (ConnectionLimits, error) {
	if c.MaxConnections == 0 {
		c.MaxConnections = 256
	}
	if c.IdleTimeoutSeconds == 0 {
		c.IdleTimeoutSeconds = 30
	}
	if c.MaxConnections < 1 || c.MaxConnectionsPerIP < 0 || c.MaxConnectionsPerIP > c.MaxConnections {
		return c, errors.New("FCNV3 requires MaxConnections > 0 and MaxConnectionsPerIP between 0 and MaxConnections")
	}
	if c.IdleTimeoutSeconds < 5 || c.IdleTimeoutSeconds > 600 {
		return c, errors.New("FCNV3 IdleTimeoutSeconds must be 5 to 600")
	}
	return c, nil
}

// ConnectionStats contains no peer addresses or account identifiers.
type ConnectionStats struct {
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
