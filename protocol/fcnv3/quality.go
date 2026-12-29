package fcnv3

import "time"

// Count the original blocking reason once, only on final refusal.
func (s *StreamStats) denied(reason string) {
	switch reason {
	case "global_stream_limit":
		s.GlobalDenied++
	case "connection_stream_limit":
		s.ConnectionDenied++
	case "udp_stream_limit":
		s.UDPGlobalDenied++
	case "udp_connection_stream_limit":
		s.UDPConnectionDenied++
	}
}

type trafficSample struct {
	sent, received uint64
	valid          bool
}

func (p *trafficSample) observe(sent, received uint64, active bool) bool {
	stalled := p.valid && active && sent > p.sent && received == p.received
	*p = trafficSample{sent, received, true}
	return stalled
}

type Quality struct {
	Live, Stalled, RTTSamples int
	RTTTotal, RTTMax          time.Duration
	Sent, Lost                uint64
}

// SampleQuality is called by one periodic reporter. Packet totals cover
// currently live connections only. No receive progress is a symptom, not proof of loss.
func (s *Server) SampleQuality() (out Quality) {
	s.live.Range(func(_, v any) bool {
		c := v.(*serverConnection)
		st := c.path.stats()
		s.mu.Lock()
		stalled := c.sample.observe(st.PacketsSent, st.PacketsReceived, c.active > 0)
		s.mu.Unlock()
		if stalled {
			out.Stalled++
		}
		out.Live++
		out.Sent += st.PacketsSent
		out.Lost += st.PacketsLost
		if st.SmoothedRTT > 0 {
			out.RTTSamples++
			out.RTTTotal += st.SmoothedRTT
			out.RTTMax = max(out.RTTMax, st.SmoothedRTT)
		}
		return true
	})
	return
}
