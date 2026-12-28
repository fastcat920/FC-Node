package congestion

import (
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

// EnableSteadyFlow selects F before the controller is given to QUIC.
// AwaitLongPath still has to qualify the path before the policy can run.
func (b *bbrSender) EnableSteadyFlow(recordProbe func()) {
	if b.guard != nil {
		b.guard.steady = true
		b.guard.recordProbe = recordProbe
	}
}

// Only the pacer reacts to the first signs of a queue. Neither the
// bandwidth model nor E's two-round decision to leave STARTUP changes.
// Keep the original ramp for small flights and the reverse ACK path.
// Even in recovery this ceiling can only reduce the normal pacing rate.
func (b *bbrSender) queueBuilding() bool {
	return b.profile == ProfileSustained && b.datagramRole.Load() == 0 &&
		b.minRtt >= 80*time.Millisecond && b.roundTripCount >= 3 &&
		b.bytesInFlight > b.initialCongestionWindow &&
		b.bandwidthEstimate() >= BytesPerSecond &&
		b.getTargetCongestionWindow(1) >= 2*b.initialCongestionWindow &&
		b.bytesInFlight > b.getTargetCongestionWindow(1.08) &&
		b.rttStats.SmoothedRTT() > b.minRtt+max(3*time.Millisecond, b.minRtt/80)
}

func (b *bbrSender) hasSteadyFlight() bool {
	return b.mode == bbrModeProbeBw && b.isAtFullBandwidth && !b.exitingQuiescence &&
		b.roundTripCount >= 8 && b.sampler.TotalBytesAcked() >= 8*b.initialCongestionWindow &&
		b.bytesInFlight > 4*b.minCongestionWindow
}

// Re-evaluate after BBR's regular calculation on each ACK. A queue visible
// in both RTT and flight calls for a small reduction during PROBE_BW,
// then a deeper drain before the ten-second RTT probe. Never change the
// bandwidth model, gain cycle, or RTT clock. Mixed-use connections stay
// on the datagram policy even between trains.
func (b *bbrSender) prepareSteadyProbe(now monotime.Time) {
	if b.guard == nil || !b.guard.steady || b.profile != ProfileSustained || b.minRtt < 80*time.Millisecond ||
		b.minRttTimestamp.IsZero() || b.datagramRole.Load() != 0 || b.InRecovery() || b.numLossEventsInRound != 0 ||
		b.roundTripCount < b.resumeSustainedAt || !b.hasSteadyFlight() {
		return
	}
	remaining := minRttExpiry - now.Sub(b.minRttTimestamp)
	gain := 0.86
	if b.rttStats.SmoothedRTT() > b.minRtt+b.minRtt/8 && b.bytesInFlight > b.getTargetCongestionWindow(1.05) {
		gain = 0.93
		if remaining <= min(4*b.minRtt, time.Second) {
			gain = 0.74
		}
	} else if remaining > min(2*b.minRtt, time.Second) {
		return
	} else if b.cleanStreamFlight(b.rttStats.SmoothedRTT()) {
		gain = 0.92
	}
	if rate := b.bandwidthEstimate(); rate > 0 {
		b.pacingRate = min(b.pacingRate, Bandwidth(float64(rate)*gain))
	}
}

// Use the bandwidth and propagation delay measured *before* the probe.
// A fresh, queued sample must never enlarge the probe budget. Only steady
// bulk flows qualify. PROBE_RTT still starts on its original schedule,
// waits for a full round after draining and tightens this budget on loss.
func (b *bbrSender) steadyStreamWindow(smoothed time.Duration) congestion.ByteCount {
	if !b.hasSteadyFlight() {
		return 0
	}
	// Retain up to 85% of a measured flight (90% for clean G traffic).
	// When the queue is growing or demand is low, drain more deeply.
	fraction := 0.85
	if smoothed > b.minRtt+b.minRtt/8 || b.bytesInFlight < b.getTargetCongestionWindow(0.60) {
		fraction = 0.65
	} else if b.cleanStreamFlight(smoothed) {
		fraction = 0.90
	}
	return min(b.getTargetCongestionWindow(fraction), b.bytesInFlight*98/100, b.congestionWindow/2, 4<<20)
}

// A deep PROBE_RTT on top of a small burst loss can hold a full UDP
// socket for several hundred milliseconds. Give ordinary BBR recovery
// time to complete. Never extend the old floor from the time of a loss.
// lost is the current event's byte count before round accounting, or
// zero if that accounting has already run.
func (b *bbrSender) canWaitForDatagrams(now, stamp monotime.Time, floor time.Duration, lost congestion.ByteCount) bool {
	if b.guard == nil || !b.guard.steady || b.profile != ProfileSustained ||
		b.datagramRole.Load() == 0 || b.datagramRounds < 3 || floor < 80*time.Millisecond ||
		stamp.IsZero() || b.exitingQuiescence || b.roundTripCount < 8 ||
		b.sampler.TotalBytesAcked() < 8*b.initialCongestionWindow ||
		b.bytesInFlight <= 4*b.minCongestionWindow || b.bandwidthEstimate() == 0 {
		return false
	}
	events := b.numLossEventsInRound
	if lost != 0 {
		events++
	}
	if events == 0 && !b.InRecovery() && b.roundTripCount >= b.resumeSustainedAt {
		return false
	}
	if events >= defaultStartupFullLossCount || b.bytesLostInRound+lost > b.bytesInFlight/100 {
		return false
	}
	late := now.Sub(stamp) - minRttExpiry
	rtt := b.rttStats.SmoothedRTT()
	bdp := bdpFromRttAndBandwidth(floor, b.bandwidthEstimate())
	return late > 0 && late < min(5*floor, 1500*time.Millisecond) &&
		rtt > 0 && rtt <= floor+floor/8 && b.bytesInFlight <= bdp+bdp/4
}

// If a small loss lands after the probe started, put the original
// measurement back on the clock. Keep any genuinely lower RTT learned
// during the probe. The normal recovery window and pacing still apply.
func (b *bbrSender) retryDatagramProbe(now monotime.Time) bool {
	g := b.guard
	if g == nil || g.probeStamp.IsZero() || b.probeWindow <= b.minCongestionWindow ||
		!b.canWaitForDatagrams(now, g.probeStamp, g.probeMin, 0) {
		return false
	}
	if b.minRtt >= g.probeMin {
		b.minRttTimestamp, b.minRtt = g.probeStamp, g.probeMin
	}
	b.exitProbeRttAt, b.probeRttRoundPassed = 0, false
	b.leaveProbeRtt(now)
	return true
}

// Snapshot the rate-delay product before adopting a new RTT sample.
// During recovery, leave at least 38% of that flight free to drain and
// never keep more than 80% of the current flight. Recovery and a large
// queue can each impose a smaller (or minimum) window.
func (b *bbrSender) beginProbeWindow() {
	b.probeWindow = b.sustainedProbeWindow()
	g := b.guard
	if g == nil || !g.steady || b.profile != ProfileSustained || b.mode == bbrModeProbeRtt {
		return
	}
	g.probeStamp, g.probeMin, g.streamLimit = 0, 0, 0
	if b.exitingQuiescence || b.minRtt < 80*time.Millisecond {
		return
	}
	if b.datagramRole.Load() != 0 {
		if b.probeWindow > b.minCongestionWindow {
			g.probeStamp, g.probeMin = b.minRttTimestamp, b.minRtt
		}
		return
	}
	if !b.hasSteadyFlight() || b.bandwidthEstimate() == 0 || b.bytesInFlight > b.getTargetCongestionWindow(1.125) {
		return
	}
	g.probeMin = b.minRtt
	if a := g.adaptive; a != nil {
		a.probeFlight, a.counted = b.bytesInFlight, false
	}
	g.streamLimit = min(b.getTargetCongestionWindow(0.62), b.bytesInFlight*80/100, b.congestionWindow/2, 1<<20)
	if b.InRecovery() || b.numLossEventsInRound != 0 || b.roundTripCount < b.resumeSustainedAt {
		b.probeWindow = b.recoveryProbeLimit()
	}
}

// Keep the snapshot constant, not a fraction of the shrinking flight
// on every ACK. Never raise a probe window after a loss or on recovery.
func (b *bbrSender) recoveryProbeLimit() congestion.ByteCount {
	g := b.guard
	if g == nil || !g.steady || g.streamLimit == 0 || b.datagramRole.Load() != 0 {
		return 0
	}
	if g.adaptive != nil {
		return b.adaptiveProbeLimit()
	}
	if b.numLossEventsInRound >= defaultStartupFullLossCount || b.bytesLostInRound > b.bytesInFlight/50 ||
		b.bytesInFlight <= 4*b.minCongestionWindow {
		return 0
	}
	rtt := b.rttStats.SmoothedRTT()
	if rtt <= 0 || rtt > g.probeMin+g.probeMin/8 {
		return 0
	}
	return g.streamLimit
}
