package congestion

import (
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

// G is entirely local to the QUIC sender. A pending handshake must still
// qualify for ProfileSustained. Only the QUIC loop mutates this state.
type adaptiveFlow struct {
	queue                          *queuePacing
	launch                         *datagramLaunch
	onCold, onDeferred, onRecovery func()
	coldLimit                      congestion.ByteCount
	deferredStamp                  monotime.Time
	probeFlight                    congestion.ByteCount
	counted                        bool
}

func (b *bbrSender) EnableAdaptiveFlow(cold, deferred, recovery func()) {
	if g := b.guard; g != nil && g.steady {
		g.adaptive = &adaptiveFlow{onCold: cold, onDeferred: deferred, onRecovery: recovery}
	}
}

// The first train can arrive before a delivery sample. Smooth accumulated
// credit immediately and spread the granted flight over its measured RTT until
// ACK pacing takes over. The original flight ceiling is frozen on first
// use by sizeDatagramFlight, for the initiator as well as the relay.
func (b *bbrSender) startColdTrain(rate int64, rtt time.Duration, target congestion.ByteCount) {
	a := b.guard.adaptive
	if target <= b.initialCongestionWindow || b.InRecovery() || b.numLossEventsInRound != 0 {
		return
	}
	if a.coldLimit == 0 && a.onCold != nil {
		a.onCold()
	}
	a.coldLimit = min(congestion.ByteCount(rate), congestion.ByteCount(BandwidthFromDelta(target, rtt)/BytesPerSecond))
	b.pacer.smoothDatagrams = true
}

// Do not change the model or add packet credit. Stop the temporary
// pacing cap when the ACK clock takes over. Loss still uses normal BBR.
func (b *bbrSender) coldPacing(rate congestion.ByteCount) congestion.ByteCount {
	if h := b.guard.adaptive.queue; h != nil {
		if b.datagramRole.Load() == 0 {
			return h.capStreamStartup(b, rate)
		}
		rate = h.capAfterGap(b, rate)
	}
	if b.profile != ProfileSustained || b.mode != bbrModeStartup || b.roundTripCount > 2 ||
		b.datagramRole.Load() == 0 || b.resumeSustainedAt != 0 || b.InRecovery() || b.numLossEventsInRound != 0 {
		return rate
	}
	if limit := b.guard.adaptive.coldLimit; limit > 0 {
		return min(rate, limit)
	}
	return rate
}

// During the faster ACK-clocked ramp, the initiating side can overshoot
// before F's eight-flight cap applies. Once delivery is already 25% above
// the initial train, allow at most 40% more pacing gain. Stop accelerating
// as soon as smoothed delay grows. Leave the relay free to drain replies.
// Called only for a sustained UDP sender in STARTUP with at least four
// initial flights of measured BDP. H can relax the relay ceiling
// within BBR's existing rate while the reader reports pending replies.
func (b *bbrSender) coldGain(gain float64) float64 {
	g := b.guard
	// Only the large-flight (8+ initial windows) cap can be below 1.5.
	if h := g.adaptive.queue; h != nil && gain < 1.5 && b.datagramRole.Load() == datagramRelay {
		return h.relayGain(b, gain, monotime.Now())
	}
	if g.adaptive.coldLimit == 0 || b.datagramRole.Load() != datagramInitiator {
		return gain
	}
	if b.rttStats.SmoothedRTT() > b.minRtt+5*time.Millisecond {
		return min(gain, 1)
	}
	delivered := int64(b.bandwidthEstimate() / BytesPerSecond)
	if delivered >= g.relayRate+g.relayRate/4 {
		return min(gain, 1.4)
	}
	return gain
}

// The delivery sample lags a rapidly growing train by roughly one flight.
// Once the first ACKs arrive, leave room for the next train. This only
// changes the STARTUP target: growth still requires newly ACKed bytes.
// A relay's first reply rate is constrained by the initiator's first
// flight, so use its own measured delivery rate instead of that old cap.
func (b *bbrSender) coldWindow(target congestion.ByteCount) congestion.ByteCount {
	if b.guard.adaptive.coldLimit == 0 || b.datagramRounds == 0 ||
		b.profile != ProfileSustained || b.mode != bbrModeStartup || b.roundTripCount > 8 ||
		b.isAtFullBandwidth || b.resumeSustainedAt != 0 || b.numLossEventsInRound != 0 || b.InRecovery() ||
		b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond || b.bandwidthEstimate() == 0 ||
		b.sampler.TotalBytesAcked() < b.initialCongestionWindow/2 {
		return target
	}
	rtt := b.rttStats.SmoothedRTT()
	if rtt <= 0 || rtt > b.minRtt+min(b.minRtt/16, 8*time.Millisecond) {
		return target
	}
	limit := min(8*b.initialCongestionWindow, b.maxCongestionWindow)
	gain := 3.5
	switch b.datagramRole.Load() {
	case datagramInitiator:
		gain = 3
		limit = min(limit, congestion.ByteCount(b.guard.relayRate*int64(b.minRtt)/int64(time.Second)))
	case datagramRelay:
		// Reserve return-path headroom for replies already in flight.
	default:
		return target
	}
	return max(target, min(limit, b.getTargetCongestionWindow(gain)))
}

// Both callers already exclude loss, recovery, mixed or short transfers.
// For an established, well-filled flight near its RTT floor, make the
// scheduled drain smaller. Keep at least a tenth of one BDP free for the
// RTT sample and immediately revert to F if either queue signal rises.
func (b *bbrSender) cleanStreamFlight(rtt time.Duration) bool {
	return b.guard.adaptive != nil && b.roundTripCount >= 16 &&
		b.sampler.TotalBytesAcked() >= 16*b.initialCongestionWindow &&
		rtt > 0 && rtt <= b.minRtt+min(8*time.Millisecond, b.minRtt/32) &&
		b.bytesInFlight >= b.getTargetCongestionWindow(0.85) &&
		b.bytesInFlight <= b.getTargetCongestionWindow(1.125)
}

// Suppress extra gain during packet conservation. Once growth resumes,
// only ramp back gradually if both RTT and flight still show pressure.
// A clean recovery can resume the symmetric PROBE_BW cycle immediately.
// Start draining before the RTT probe even if loss blocked F's preparation.
func (b *bbrSender) paceRecovery(now monotime.Time) {
	if b.profile != ProfileSustained || b.minRtt < 80*time.Millisecond || b.datagramRole.Load() != 0 ||
		!b.hasSteadyFlight() || b.minRttTimestamp.IsZero() {
		return
	}
	rate := b.bandwidthEstimate()
	if rate == 0 {
		return
	}
	nearProbe := minRttExpiry-now.Sub(b.minRttTimestamp) <= min(2*b.minRtt, 600*time.Millisecond)
	rtt := b.rttStats.SmoothedRTT()
	if !nearProbe && b.recoveryState != bbrRecoveryStateConservation &&
		(rtt <= b.minRtt+b.minRtt/16 || b.bytesInFlight <= b.getTargetCongestionWindow(1.03)) {
		return
	}
	gain := 1.0
	if !b.InRecovery() && b.numLossEventsInRound == 0 {
		if b.roundTripCount >= b.resumeSustainedAt {
			return
		}
		remaining := min(b.resumeSustainedAt-b.roundTripCount, 4)
		gain += float64(4-remaining) / 32
	}
	if nearProbe {
		gain = 0.86
	} else if rtt > b.minRtt+b.minRtt/8 && b.bytesInFlight > b.getTargetCongestionWindow(1.05) {
		gain = 0.94
	}
	b.pacingRate = min(b.pacingRate, Bandwidth(float64(rate)*gain))
}

// Avoid stacking a deep measurement pause on a transient loss. Delay
// only a steady, uncongested bulk flight. Never rebase the deadline on
// the latest ACK or loss. A better minimum is accepted immediately.
func (b *bbrSender) deferStreamProbe(now monotime.Time, sample time.Duration, lost congestion.ByteCount) bool {
	if b.profile != ProfileSustained || b.minRtt < 80*time.Millisecond || b.minRttTimestamp.IsZero() ||
		b.datagramRole.Load() != 0 || !b.hasSteadyFlight() || b.bandwidthEstimate() == 0 ||
		sample < b.minRtt || sample > b.minRtt+b.minRtt/8 ||
		(!b.InRecovery() && b.numLossEventsInRound == 0 && lost == 0) {
		return false
	}
	late := now.Sub(b.minRttTimestamp) - minRttExpiry
	rtt := b.rttStats.SmoothedRTT()
	if late <= 0 || late >= min(2*b.minRtt, 500*time.Millisecond) || rtt <= 0 || rtt > b.minRtt+b.minRtt/10 ||
		b.bytesInFlight > b.getTargetCongestionWindow(1.125) || b.bytesLostInRound+lost > b.bytesInFlight/50 {
		return false
	}
	a := b.guard.adaptive
	if a.deferredStamp != b.minRttTimestamp {
		a.deferredStamp = b.minRttTimestamp
		if a.onDeferred != nil {
			a.onDeferred()
		}
	}
	return true
}

// A large flight can generate many small loss reports. For G evaluate
// the byte fraction against the pre-drain flight, not a denominator
// shrinking on every ACK. Keep at most half of F's recovery allowance
// in that case. BBR's actual recovery window remains the tighter bound.
func (b *bbrSender) adaptiveProbeLimit() congestion.ByteCount {
	g := b.guard
	a := g.adaptive
	rtt := b.rttStats.SmoothedRTT()
	if a.probeFlight == 0 || rtt <= 0 || rtt > g.probeMin+g.probeMin/8 ||
		b.bytesLostInRound > a.probeFlight/50 || b.bytesInFlight <= 4*b.minCongestionWindow {
		return 0
	}
	limit := g.streamLimit
	if b.numLossEventsInRound >= defaultStartupFullLossCount || b.bytesLostInRound > b.bytesInFlight/50 {
		if rtt > g.probeMin+g.probeMin/12 {
			return 0
		}
		if a.queue != nil && !a.queue.heavy {
			// On a large flight even a small loss can be reported in
			// eight different ACKs. Scale with bytes, not ACK splitting.
			limit = gradedProbeLimit(limit, a.probeFlight, b.bytesLostInRound)
		} else {
			limit /= 2
		}
	}
	if !a.counted && limit > b.minCongestionWindow {
		a.counted = true
		if a.onRecovery != nil {
			a.onRecovery()
		}
	}
	return limit
}
