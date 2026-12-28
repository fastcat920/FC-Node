package fcnv3

import (
	"sync/atomic"
	"time"

	"github.com/metacubex/quic-go"
)

const (
	pressureSample = 30 * time.Millisecond
	pressureWindow = 80 * time.Millisecond
	pressureTick   = time.Millisecond
)

// A short admission guard, scoped to one L initiator. Never create an
// application queue. The QUIC pacer, ACK clock, window and loss recovery
// all remain J's. Only the receive loop writes returned, all other state
// belongs to the serialized sender.
type submitPressure struct {
	returned atomic.Uint64
	senderPressure
}

type senderPressure struct {
	first, sample, lastWait, blocked time.Time
	until, budget, window            time.Time
	written, received                uint64
	rate, credit                     int64
	paid                             time.Duration
}

func (p *submitPressure) observe(now time.Time, s quic.ConnectionStats) {
	if s.MinRTT < 160*time.Millisecond || s.MinRTT > 500*time.Millisecond ||
		s.SmoothedRTT < s.MinRTT-time.Microsecond || s.LatestRTT <= 0 {
		p.senderPressure = senderPressure{}
		return
	}
	d := now.Sub(p.sample)
	if p.sample.IsZero() || d < 0 || d >= 2*pressureSample {
		p.senderPressure = senderPressure{first: now, sample: now, received: p.returned.Load()}
		return
	}
	if d < pressureSample {
		return
	}
	received := p.returned.Load()
	in, out := received-p.received, p.written
	p.sample, p.received, p.written = now, received, 0
	// Never infer flow control from one-way traffic, a path-wide byte
	// count or an unusually small response. Only engage for sustained
	// bidirectional traffic with backpressure AND queueing delay.
	if in < uint64(d/time.Microsecond)*2 || out < uint64(d/time.Microsecond)*2 ||
		in < out/2 || out < in/2 || now.Sub(p.blocked) >= 3*s.MinRTT {
		p.rate = 0
		return
	}
	if now.Sub(p.first) < 3*s.MinRTT || s.SmoothedRTT < s.MinRTT+2*time.Millisecond {
		return
	}
	// Track a recovery immediately. A transient low sample may only
	// reduce an existing estimate gradually. Silence cannot renew it.
	rate := int64(in) * int64(time.Second) / int64(d)
	if p.rate == 0 || !now.Before(p.until) {
		p.budget, p.credit = now, rate/1000
	} else if rate < p.rate {
		rate = (7*p.rate + rate) / 8
	}
	p.rate, p.until = rate, now.Add(2*s.MinRTT)
}

func (p *submitPressure) submitted(now time.Time, wait time.Duration, warm bool, size int, m *fecCounters) {
	if p.first.IsZero() {
		return
	}
	if !warm {
		p.lastWait, p.blocked = time.Time{}, time.Time{}
		p.rate = 0
		return
	}
	p.written += uint64(size)
	if wait < replyStall {
		return
	}
	const span = 3 * burstSpan
	if !p.lastWait.IsZero() && now.Sub(p.lastWait) < span && !now.Before(p.lastWait) {
		if now.Sub(p.blocked) >= span {
			m.submitPressure.Add(1)
		}
		p.blocked = now
	}
	p.lastWait = now
}

// Do not wait on an unbounded send backlog or accumulate debt during an
// idle period. At most one tick per submission, and half a window in all.
// The timer is outside the measured QUIC send interval: it cannot be
// interpreted as another blocked datagram or extend its own lifetime.
func (p *submitPressure) delay(now time.Time, size int) time.Duration {
	if p.rate <= 0 || !now.Before(p.until) || now.Before(p.budget) || now.Sub(p.sample) >= 2*pressureSample {
		return 0
	}
	if now.Sub(p.window) >= pressureWindow {
		p.window, p.paid = now, 0
	}
	// Accept one normal read burst after a short gap. Discard any older
	// credit, but never charge a full burst of debt to the next packet.
	elapsed := min(burstSpan, now.Sub(p.budget))
	p.budget = now
	limit := p.rate * int64(burstSpan) / int64(time.Second)
	p.credit = min(limit, p.credit+int64(elapsed)*p.rate/int64(time.Second)) - int64(size)
	if p.credit >= 0 {
		return 0
	}
	p.credit = max(p.credit, -2*p.rate*int64(pressureTick)/int64(time.Second))
	remaining := pressureWindow/2 - p.paid
	if remaining <= 0 {
		return 0
	}
	return min(remaining, pressureTick, time.Duration(-p.credit*int64(time.Second)/p.rate)+400*time.Microsecond)
}

func (p *submitPressure) admit(now time.Time, size int, m *fecCounters) time.Time {
	if d := p.delay(now, size+fecHeader); d > 0 {
		time.Sleep(d)
		done := time.Now()
		p.paid += done.Sub(now)
		m.submitYields.Add(1)
		m.submitYieldUS.Add(uint64(done.Sub(now).Microseconds()))
		return done
	}
	return now
}
