package congestion

import (
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

const (
	maxBurstPackets               = 10
	maxBurstPacingDelayMultiplier = 4
)

// Pacer implements a token bucket pacing algorithm.
type Pacer struct {
	budgetAtLastSent congestion.ByteCount
	maxDatagramSize  congestion.ByteCount
	lastSentTime     monotime.Time
	getBandwidth     func() congestion.ByteCount // in bytes/s
	smoothDatagrams  bool
	assistUntil      monotime.Time
	rampRate         congestion.ByteCount
}

func NewPacer(getBandwidth func() congestion.ByteCount) *Pacer {
	p := &Pacer{
		budgetAtLastSent: maxBurstPackets * congestion.InitialPacketSize,
		maxDatagramSize:  congestion.InitialPacketSize,
		getBandwidth:     getBandwidth,
	}
	return p
}

func (p *Pacer) SentPacket(sendTime monotime.Time, size congestion.ByteCount) {
	budget := p.Budget(sendTime)
	if size > budget {
		p.budgetAtLastSent = 0
	} else {
		p.budgetAtLastSent = budget - size
	}
	p.lastSentTime = sendTime
}

// A local wait can assist a fresh, ACK-clocked UDP train. Never
// accrue assisted credit across an idle gap or past the last signal.
func (p *Pacer) rateAt(now monotime.Time) (congestion.ByteCount, bool) {
	rate := p.getBandwidth()
	if !p.smoothDatagrams || p.assistUntil.IsZero() || now >= p.assistUntil ||
		now < p.lastSentTime || now.Sub(p.lastSentTime) > 3*congestion.MinPacingDelay {
		return rate, false
	}
	if p.rampRate > 0 {
		return max(rate, p.rampRate), false
	}
	return rate, true
}

func (p *Pacer) Budget(now monotime.Time) congestion.ByteCount {
	if p.lastSentTime.IsZero() {
		return p.maxBurstSize()
	}
	rate, steady := p.rateAt(now)
	budget := p.budgetAtLastSent + (rate*congestion.ByteCount(now.Sub(p.lastSentTime).Nanoseconds()))/1e9
	if budget < 0 { // protect against overflows
		budget = congestion.ByteCount(1<<62 - 1)
	}
	limit := p.burstSize(rate)
	if steady {
		// Retain up to half a tick more of time actually elapsed. Never
		// manufacture tokens or bank the extra credit over an idle gap.
		tick := congestion.ByteCount(congestion.MinPacingDelay.Nanoseconds())
		limit = max(limit, min(16*p.maxDatagramSize, (tick+3*tick/4)*rate/1e9))
	}
	return Min(limit, budget)
}

func (p *Pacer) maxBurstSize() congestion.ByteCount { return p.burstSize(p.getBandwidth()) }

func (p *Pacer) burstSize(rate congestion.ByteCount) congestion.ByteCount {
	if p.smoothDatagrams {
		// Keep a timer tick plus 25% scheduling slack. Accumulating four
		// ticks of credit can release a full HTTP/3 datagram queue at once.
		// This changes saved credit, never the refill rate or cwnd.
		tick := congestion.ByteCount(congestion.MinPacingDelay.Nanoseconds())
		return max(8*p.maxDatagramSize, (tick+tick/4)*rate/1e9)
	}
	return Max(
		congestion.ByteCount((maxBurstPacingDelayMultiplier*congestion.MinPacingDelay).Nanoseconds())*rate/1e9,
		maxBurstPackets*p.maxDatagramSize,
	)
}

// TimeUntilSend returns when the next packet should be sent.
// It returns the zero value if a packet can be sent immediately.
func (p *Pacer) TimeUntilSend() monotime.Time {
	if p.budgetAtLastSent >= p.maxDatagramSize {
		return 0
	}
	diff := 1e9 * uint64(p.maxDatagramSize-p.budgetAtLastSent)
	rate, _ := p.rateAt(p.lastSentTime)
	bw := uint64(rate)
	// We might need to round up this value.
	// Otherwise, we might have a budget (slightly) smaller than the datagram size when the timer expires.
	d := diff / bw
	// this is effectively a math.Ceil, but using only integer math
	if diff%bw > 0 {
		d++
	}
	return p.lastSentTime.Add(Max(congestion.MinPacingDelay, time.Duration(d)*time.Nanosecond))
}

func (p *Pacer) SetMaxDatagramSize(s congestion.ByteCount) {
	p.maxDatagramSize = s
}
