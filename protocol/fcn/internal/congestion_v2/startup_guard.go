package congestion

import (
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

// GuardStartup selects E's startup policy on a fresh controller or one waiting
// for its first RTT sample. The latter stays on ordinary BBR until the
// same one-shot qualification as D succeeds. Only QUIC touches the guard.
func (b *bbrSender) GuardStartup(report func(confirmed bool)) {
	b.guard = &startupGuard{report: report}
}

type startupGuard struct {
	peak, previousPeak time.Duration
	limited            bool
	candidate          roundTripCount
	acked              congestion.ByteCount
	report             func(confirmed bool)
	steady             bool
	adaptive           *adaptiveFlow
	recordProbe        func()
	relayLimit         congestion.ByteCount
	relayPaceLimit     Bandwidth
	relayRate          int64
	review             datagramReview
	// Before a shallow datagram probe, retain the measured floor and
	// its original timestamp so a retry can't extend the deadline.
	probeStamp  monotime.Time
	probeMin    time.Duration
	streamLimit congestion.ByteCount
}

// observe runs after BBR's normal growth/loss test. A single ACK can
// change the temporary pacing ceiling, but cannot end STARTUP.
func (g *startupGuard) observe(b *bbrSender, newRound, expired bool, s *congestionEventSample) bool {
	g.limited = false
	if b.profile != ProfileSustained || b.datagramRole.Load() != 0 ||
		b.resumeSustainedAt != 0 || b.numLossEventsInRound != 0 || b.InRecovery() ||
		b.exitingQuiescence || expired || b.minRtt < 80*time.Millisecond {
		g.peak, g.previousPeak = 0, 0
		g.candidate = 0
		return false
	}

	// A delay already observed throughout the preceding packet-timed
	// round may just be path jitter. Repeated high peaks, however, must
	// not keep raising the bar and re-enable growth in a standing queue.
	rtt := b.rttStats.SmoothedRTT()
	if newRound {
		g.previousPeak, g.peak = g.peak, 0
	}
	g.peak = max(g.peak, rtt)
	if !s.lastPacketSendState.isValid || s.lastPacketSendState.isAppLimited ||
		s.sampleIsAppLimited || s.sampleRtt == infRTT || s.sampleRtt <= 0 || rtt <= 0 {
		g.candidate = 0
		return false
	}
	threshold := b.minRtt + max(15*time.Millisecond, b.minRtt/6)
	rise := min(threshold, max(b.minRtt, g.previousPeak)+max(2*time.Millisecond, b.minRtt/100))
	g.limited = b.roundTripCount >= 3 && min(s.sampleRtt, rtt) > rise &&
		b.getTargetCongestionWindow(1) >= 2*b.initialCongestionWindow &&
		b.bytesInFlight > b.getTargetCongestionWindow(1.20)

	// BBR allows <25% growth for three rounds. Only shortcut the third
	// round if cumulative growth stays below 10% and a full intervening
	// round never drains back near the propagation delay. The raw sample
	// is the minimum in the ACK batch, not the smoothed (lagging) value.
	if s.sampleRtt <= threshold {
		g.candidate = 0
		return false
	}
	if !newRound {
		return false
	}
	base := b.bandwidthAtLastRound
	if b.roundTripCount < 3 || base == 0 || b.roundsWithoutBandwidthGain == 0 ||
		b.bandwidthEstimate() >= base+base/10 || s.sampleMaxBandwidth == 0 ||
		rtt <= threshold ||
		b.bytesInFlight <= max(b.initialCongestionWindow, b.getTargetCongestionWindow(1.20)) {
		g.candidate = 0
		return false
	}
	acked := b.sampler.TotalBytesAcked()
	confirmed := g.candidate != 0 && g.candidate+1 == b.roundTripCount &&
		b.roundsWithoutBandwidthGain == 2 && acked-g.acked >= b.getTargetCongestionWindow(0.5)
	g.candidate = 0
	if !confirmed {
		if b.roundsWithoutBandwidthGain != 1 {
			return false
		}
		g.candidate, g.acked = b.roundTripCount, acked
	}
	if g.report != nil {
		g.report(confirmed)
	}
	return confirmed
}
