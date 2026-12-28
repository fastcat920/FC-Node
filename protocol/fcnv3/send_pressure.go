package fcnv3

import "time"

// H observes synchronous submissions, including optional repairs. A delay
// alone is not evidence of spare bandwidth. Require two waits in one active
// train before notifying the connection. Only sendMu's owner writes here.
type sendPressure struct {
	last   time.Time
	notify func()
}

func (s *sendPressure) observe(end time.Time, waited time.Duration, warm bool, metrics *fecCounters) {
	if !warm {
		s.last = time.Time{}
		return
	}
	if waited < sendStall {
		return
	}
	metrics.sendStalls.Add(1)
	metrics.sendStallUS.Add(uint64(waited.Microseconds()))
	if !s.last.IsZero() && end.Sub(s.last) <= 2*burstSpan {
		s.notify()
	}
	s.last = end
}
