package congestion

import (
	"sync/atomic"
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

// H keeps the bounded QUIC queues. Writers and the reply reader only
// publish timestamps. The QUIC event loop owns every decision.
type queuePacing struct {
	lastWait, lastQueued  atomic.Int64
	onBacklog, onRecovery func()
	seen, trainRound      roundTripCount
	paired, heavy         bool
	lastAcked             congestion.ByteCount
}

// EnableQueuePacing must run before handing the sender to QUIC.
func (b *bbrSender) EnableQueuePacing(backlog, recovery func()) {
	if g := b.guard; g != nil && g.adaptive != nil {
		g.adaptive.queue = &queuePacing{onBacklog: backlog, onRecovery: recovery}
	}
}

// ObserveDatagramBacklog is called by one or more application writers.
// No RTT, window, or credit is read or changed from those goroutines.
func (b *bbrSender) ObserveDatagramBacklog() {
	if g := b.guard; g != nil && g.adaptive != nil && g.adaptive.queue != nil {
		g.adaptive.queue.lastWait.Store(int64(monotime.Now()))
	}
}

// ObservePendingReplies is called by the relay reader, even when the
// submitter is blocked. It never reads the congestion state.
func (b *bbrSender) ObservePendingReplies() {
	if g := b.guard; g != nil && g.adaptive != nil && g.adaptive.queue != nil {
		g.adaptive.queue.lastQueued.Store(int64(monotime.Now()))
	}
}

func (h *queuePacing) endFlight(b *bbrSender) {
	b.pacer.assistUntil, b.pacer.rampRate = 0, 0
	h.paired, h.seen, h.trainRound = false, 0, 0
	h.heavy, h.lastAcked = false, 0
	h.lastWait.Store(0)
	h.lastQueued.Store(0)
}

// Keep a full round of loss evidence across the per-round counter reset.
// A tiny sample cannot establish or clear heavy loss. On idle the sample
// is discarded. lost/(delivered+lost) > 2% iff lost > delivered/49.
func (h *queuePacing) finishRound(b *bbrSender) {
	acked := b.sampler.TotalBytesAcked()
	if delivered := acked - h.lastAcked; h.lastAcked > 0 && delivered >= b.initialCongestionWindow {
		h.heavy = b.bytesLostInRound > delivered/49
	}
	h.lastAcked = acked
}

const pressureLifetime = 24 * time.Millisecond

func (h *queuePacing) update(b *bbrSender, now monotime.Time) {
	b.pacer.assistUntil, b.pacer.rampRate = 0, 0
	if b.exitingQuiescence {
		h.trainRound = 0
	} else if b.datagramRounds != 0 && b.mode == bbrModeStartup {
		h.trainRound = b.roundTripCount
	}
	if h.heavy || b.profile != ProfileSustained || b.datagramRole.Load() == 0 || b.datagramRounds == 0 ||
		(b.mode != bbrModeStartup && b.mode != bbrModeProbeBw) || b.exitingQuiescence ||
		b.InRecovery() || b.numLossEventsInRound != 0 || b.roundTripCount < b.resumeSustainedAt ||
		b.guard.review.rate != 0 || b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond ||
		b.bandwidthEstimate() == 0 || b.sampler.TotalBytesAcked() < b.initialCongestionWindow/4 {
		return
	}
	last := monotime.Time(h.lastWait.Load())
	if last.IsZero() || last > now || now.Sub(last) >= pressureLifetime {
		return
	}
	rtt := b.rttStats.SmoothedRTT()
	if rtt <= 0 || rtt > b.minRtt+min(b.minRtt/32, 4*time.Millisecond) {
		return
	}
	if b.mode == bbrModeStartup {
		// The delivery estimator can lag by a flight when the ACK
		// clock starts. Spread a bounded part of the acknowledged window
		// over one minRTT. Leave the initial train, cwnd and BBR model
		// untouched. Replies already en route need a little extra room.
		if b.roundTripCount <= 2 || b.roundTripCount > 6 || b.resumeSustainedAt != 0 ||
			b.guard.adaptive.coldLimit == 0 || b.guard.relayRate <= 0 ||
			b.congestionWindow >= 4*b.initialCongestionWindow {
			return
		}
		flight := min(b.congestionWindow, 2*b.initialCongestionWindow)
		demand := b.guard.relayRate
		if b.datagramRole.Load() == datagramRelay {
			// The first train can be limited by the initiator's first
			// window. Use a newer train observed in this round if faster.
			// Never raise the frozen initial rate or the flight ceiling.
			demand = max(demand, b.datagramRate.Load())
			flight = min(5*b.congestionWindow/4, 3*b.initialCongestionWindow)
		}
		b.pacer.rampRate = min(congestion.ByteCount(demand),
			congestion.ByteCount(BandwidthFromDelta(flight, b.minRtt)/BytesPerSecond))
	}
	b.pacer.assistUntil = last.Add(pressureLifetime)
	if h.seen != b.roundTripCount {
		h.seen = b.roundTripCount
		if h.onBacklog != nil {
			h.onBacklog()
		}
	}
}

// A reply train grows one delivery sample behind the initiator. Only
// relax the 50 ms ceiling for a real backlog on a clean return path.
// This is still bounded by the model pacing rate and the actual cwnd.
func (h *queuePacing) relayGain(b *bbrSender, gain float64, now monotime.Time) float64 {
	last := monotime.Time(h.lastQueued.Load())
	if h.heavy || last.IsZero() || last > now || now.Sub(last) >= pressureLifetime ||
		b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond ||
		b.datagramRounds < 2 || b.resumeSustainedAt != 0 || b.exitingQuiescence ||
		b.numLossEventsInRound != 0 || b.guard.review.rate != 0 || b.InRecovery() ||
		b.bytesInFlight > b.getTargetCongestionWindow(1.35) {
		return gain
	}
	rtt := b.rttStats.SmoothedRTT()
	if rtt <= 0 || rtt > b.minRtt+min(4*time.Millisecond, b.minRtt/32) {
		return gain
	}
	return max(gain, min(1.5, 1+float64(80*time.Millisecond)/float64(b.minRtt)))
}

// Pure streams can fill a shallow queue before the first inflated RTT
// comes back. Only trim STARTUP gain once a substantial delivery sample
// exists. Keep the lower caps for a measured queue or a pending review.
func (h *queuePacing) capStreamStartup(b *bbrSender, rate congestion.ByteCount) congestion.ByteCount {
	if b.mode != bbrModeStartup || b.profile != ProfileSustained || b.roundTripCount < 3 ||
		b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond || b.exitingQuiescence {
		return rate
	}
	bw := b.bandwidthEstimate()
	if bw < BytesPerSecond {
		return rate
	}
	bdp := b.getTargetCongestionWindow(1)
	if bdp < 4*b.initialCongestionWindow {
		return rate
	}
	gain := 2.0
	if b.bytesInFlight > bdp+bdp/2 {
		gain = 1.5
	}
	return min(rate, congestion.ByteCount(gain*float64(bw)/float64(BytesPerSecond)))
}

// A blocked writer can miss the next train sample. Do not switch back
// to unrestricted STARTUP gain while the previous flight is still queued.
// Only a ceiling may outlive the sample, for at most the following round.
func (h *queuePacing) capAfterGap(b *bbrSender, rate congestion.ByteCount) congestion.ByteCount {
	if b.mode != bbrModeStartup || b.datagramRounds != 0 || h.seen == 0 ||
		h.trainRound == 0 || b.roundTripCount != h.trainRound+1 || b.exitingQuiescence ||
		b.profile != ProfileSustained || b.datagramRole.Load() != datagramInitiator ||
		b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond ||
		b.bandwidthEstimate() < BytesPerSecond ||
		b.rttStats.SmoothedRTT() <= b.minRtt+5*time.Millisecond ||
		b.bytesInFlight <= b.getTargetCongestionWindow(1.08) {
		return rate
	}
	return min(rate, congestion.ByteCount(b.bandwidthEstimate()/BytesPerSecond))
}

// Pair a smaller gain with a smaller drain. A full drain after a clipped
// upward probe can stall the sender for a large part of one long RTT.
// Do not shorten the drain if the path actually acquired a queue.
func (h *queuePacing) smoothCycle(b *bbrSender) bool {
	if h.heavy || b.profile != ProfileSustained || b.mode != bbrModeProbeBw || b.minRtt < 80*time.Millisecond ||
		b.roundTripCount < 8 || b.exitingQuiescence || b.cycleCurrentOffset > 1 ||
		b.bytesInFlight <= 4*b.minCongestionWindow || b.bytesLostInRound > b.bytesInFlight/50 ||
		(b.datagramRole.Load() != 0 && b.datagramRounds < 3) ||
		b.sampler.TotalBytesAcked() < 8*b.initialCongestionWindow || b.bandwidthEstimate() == 0 {
		h.paired = false
		return false
	}
	rtt := b.rttStats.SmoothedRTT()
	if rtt <= 0 || rtt > b.minRtt+b.minRtt/10 || b.bytesInFlight > b.getTargetCongestionWindow(1.125) {
		h.paired = false
		return false
	}
	if b.cycleCurrentOffset == 1 {
		ok := h.paired
		h.paired = false
		return ok
	}
	h.paired = b.InRecovery() || b.roundTripCount < b.resumeSustainedAt
	if h.paired && h.onRecovery != nil {
		h.onRecovery()
	}
	return h.paired
}

// At most 80% of G's pre-drain allowance, falling to 50% by
// 2% byte loss. The caller still enforces the recovery window, heavy
// loss, RTT growth and a never-increasing cap for the ongoing probe.
func gradedProbeLimit(limit, flight, lost congestion.ByteCount) congestion.ByteCount {
	if flight <= 0 || lost < 0 || lost > flight/50 {
		return 0
	}
	return limit*4/5 - limit*15*lost/flight
}
