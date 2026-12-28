package congestion

import (
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

// A packet-timed round can straddle a rapid increase in the flight.
// Loss is measured against the older, smaller flight. If the path still
// has its propagation delay, check one more flight *without* startup gain.
// A nonzero deadline also records that this connection used its one review.
type datagramReview struct {
	deadline monotime.Time
	rate     Bandwidth
	window   congestion.ByteCount
}

// Called only for a loss-based STARTUP exit, never a normal plateau exit.
func (b *bbrSender) beginDatagramReview(now monotime.Time, expired bool, s *congestionEventSample) bool {
	g := b.guard
	if g == nil || !g.steady || !g.review.deadline.IsZero() || expired ||
		b.mode != bbrModeStartup || b.profile != ProfileSustained || b.isAtFullBandwidth ||
		b.datagramRole.Load() == 0 || b.datagramRounds < 2 || b.roundTripCount > 8 ||
		b.exitingQuiescence || b.InRecovery() || b.roundsWithoutBandwidthGain != 1 {
		return false
	}
	// Require a fresh delivery sample and both raw and smoothed RTT
	// near the floor. Retransmission gaps must not count as growth.
	rate := b.bandwidthEstimate()
	rtt := b.rttStats.SmoothedRTT()
	if b.minRtt < 80*time.Millisecond || b.bandwidthAtLastRound == 0 ||
		rate == 0 || rate > infBandwidth/2 || s.sampleMaxBandwidth == 0 ||
		s.sampleIsAppLimited || s.lastPacketSendState.isAppLimited ||
		s.sampleRtt <= 0 || s.sampleRtt > b.minRtt+b.minRtt/16 ||
		rtt <= 0 || rtt > b.minRtt+b.minRtt/32 {
		return false
	}
	// Reject a genuinely full pipe or heavy loss. A small packet count
	// alone is insufficient evidence of an expanding flight.
	flight := b.bytesInFlight
	sent := s.lastPacketSendState.bytesInFlight
	if b.numLossEventsInRound >= 2*defaultStartupFullLossCount ||
		b.bytesLostInRound > flight/16 || flight <= b.initialCongestionWindow ||
		flight > 6*b.initialCongestionWindow || flight <= sent+sent/2 ||
		flight <= b.getTargetCongestionWindow(1.5) {
		return false
	}

	// The next round normally starts in one RTT. Bound delayed feedback
	// as well. The usual loss accounting and recovery markers are retained.
	g.review = datagramReview{
		deadline: now.Add(min(b.minRtt+b.minRtt/2, 750*time.Millisecond)),
		rate:     rate,
		window:   max(b.minCongestionWindow, min(flight, b.congestionWindow)-b.bytesLostInRound),
	}
	return true
}

func (r *datagramReview) observe(b *bbrSender, now monotime.Time, round, expired bool) {
	rtt := b.rttStats.SmoothedRTT()
	// New loss is counted after the previous round's counters were reset.
	// Stop immediately on continuing pressure, stale or missing feedback.
	if expired || now >= r.deadline || b.exitingQuiescence || b.InRecovery() ||
		b.mode != bbrModeStartup || b.datagramRounds == 0 ||
		rtt <= 0 || rtt > b.minRtt+b.minRtt/16 ||
		b.numLossEventsInRound >= defaultStartupFullLossCount || b.bytesLostInRound > r.window/25 {
		b.isAtFullBandwidth = true
	} else if round {
		// BBR's normal growth check runs next if delivery grew by >=25%.
		if b.bandwidthEstimate() < Bandwidth(float64(r.rate)*startupGrowthTarget) {
			b.isAtFullBandwidth = true
		}
	} else {
		return
	}
	r.rate = 0
}

func (r *datagramReview) limit(b *bbrSender) {
	b.congestionWindow = min(b.congestionWindow, r.window)
	b.pacingRate = min(b.pacingRate, b.bandwidthEstimate(), 2*r.rate)
}
