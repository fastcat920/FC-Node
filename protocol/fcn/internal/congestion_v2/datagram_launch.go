package congestion

import (
	"sync/atomic"
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

// J is armed before the controller is published. The application only
// timestamps complete trains. All other state is owned by the QUIC loop.
type datagramLaunch struct {
	first, last, gap atomic.Int64
	ramp             *datagramRamp
	report           func()
	seen             roundTripCount
	retryRelay       bool
}

const launchSpan = 2 * time.Second

// Return a per-train signal for CONNECT-UDP associations whose relay
// supports the faster ramp. Ordinary demand samples never arm this path.
func (b *bbrSender) EnableDatagramLaunch(report func()) func() {
	if g := b.guard; g != nil && g.adaptive != nil && g.adaptive.queue == nil {
		j := &datagramLaunch{report: report}
		g.adaptive.launch = j
		return func() { j.train(monotime.Now()) }
	}
	return nil
}

func (j *datagramLaunch) train(now monotime.Time) {
	first := monotime.Time(j.first.Load())
	if first.IsZero() {
		j.first.CompareAndSwap(0, int64(now))
	} else if now.Sub(first) >= launchSpan {
		return
	}
	j.last.Store(int64(now))
}

// Called from the receiving association. A hole in the responses can
// precede loss feedback on the peer. Hold the extra pacing allowance for
// one RTT without reporting congestion or slowing the relay's drain.
func (b *bbrSender) ObserveDatagramGap() {
	if b.datagramRole.Load() != datagramInitiator || b.guard == nil || b.guard.adaptive == nil {
		return
	}
	if j := b.guard.adaptive.launch; j != nil {
		now := monotime.Now()
		first := monotime.Time(j.first.Load())
		if !first.IsZero() && now >= first && now.Sub(first) < launchSpan {
			j.gap.Store(int64(now))
		}
	}
}

// A handshake spike can leave the first train of replies with a stale
// smoothed RTT. Do not irrevocably size the relay on this sample. It may
// try again only inside the existing two-round window, under the original
// RTT gate and with live demand. A loss or an idle gap ends the retry.
func (j *datagramLaunch) canRetryRelay(b *bbrSender, now monotime.Time) bool {
	if b.datagramRole.Load() != datagramRelay || b.guard.relayLimit != 0 ||
		b.numLossEventsInRound != 0 || b.resumeSustainedAt != 0 || b.InRecovery() ||
		b.guard.review.rate != 0 || b.exitingQuiescence || b.isAtFullBandwidth {
		return false
	}
	first, last := monotime.Time(j.first.Load()), monotime.Time(j.last.Load())
	return !first.IsZero() && last >= first && last <= now && now.Sub(last) < pressureLifetime &&
		now.Sub(first) < launchSpan
}

// A handshake can consume round one. Round counters for datagram
// trains start at round three. K can use a live, ACKed train in between.
func (j *datagramLaunch) canPace(b *bbrSender) bool {
	return b.datagramRounds != 0 || b.roundTripCount == 2 && j.ramp != nil && j.ramp.last.Load() != 0
}

// Keep I's first flight. Its delivery estimator can then lag by a full
// flight, leaving earned send credit unused. With both live ACKs and a
// live UDP train, pace up to one window plus its expected ACKs per RTT.
// This only sets a refill rate, before G's queue and BDP caps. It does
// not enlarge the window, add tokens or change BBR's delivery estimator.
func (j *datagramLaunch) pace(b *bbrSender, rate congestion.ByteCount, now monotime.Time) congestion.ByteCount {
	g := b.guard
	if b.profile != ProfileSustained || !j.canPace(b) || g.adaptive.coldLimit == 0 ||
		b.mode != bbrModeStartup || b.isAtFullBandwidth || b.roundTripCount > 6 ||
		b.resumeSustainedAt != 0 || b.InRecovery() || b.numLossEventsInRound != 0 ||
		b.exitingQuiescence || g.review.rate != 0 || b.bandwidthEstimate() == 0 ||
		b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond ||
		b.sampler.TotalBytesAcked() < b.initialCongestionWindow/16 || b.bytesInFlight < b.initialCongestionWindow/2 {
		return rate
	}
	first, last := monotime.Time(j.first.Load()), monotime.Time(j.last.Load())
	ack := b.sampler.lastAckedPacketAckTime
	if first.IsZero() || last < first || last > now || now.Sub(first) >= launchSpan ||
		now.Sub(last) >= pressureLifetime || ack < first || ack > now || now.Sub(ack) >= pressureLifetime {
		return rate
	}
	rtt := b.rttStats.SmoothedRTT()
	if rtt <= 0 || (rtt > b.minRtt+min(b.minRtt/16, 6*time.Millisecond) &&
		(j.ramp == nil || !j.ramp.queuedRelay(b, now))) ||
		b.rttStats.LatestRTT() > b.minRtt+min(b.minRtt/8, 12*time.Millisecond) {
		return rate
	}
	demand := max(g.relayRate, b.datagramRate.Load())
	windows, ackGain := congestion.ByteCount(4), congestion.ByteCount(2)
	if k := j.ramp; k != nil && k.room(b, now) {
		// Grow the reply flight in step with the request flight. The
		// relay's initial measurement may have been source limited.
		windows, ackGain = 8, 3
		if b.datagramRole.Load() == datagramRelay {
			k.peak = max(k.peak, congestion.ByteCount(demand))
			demand = int64(k.peak)
		}
	} else if b.datagramRounds == 0 {
		return rate
	}
	flight := min(2*b.congestionWindow, windows*b.initialCongestionWindow)
	if b.datagramRole.Load() == datagramInitiator {
		if gap := monotime.Time(j.gap.Load()); !gap.IsZero() && now.Sub(gap) < b.minRtt {
			return rate
		}
		// Start with one flight. Only ACKs can raise this ceiling.
		flight = min(flight, b.initialCongestionWindow+ackGain*b.sampler.TotalBytesAcked())
	}
	bound := min(congestion.ByteCount(demand), congestion.ByteCount(BandwidthFromDelta(flight, b.minRtt)/BytesPerSecond))
	if bound > rate && j.seen != b.roundTripCount {
		j.seen = b.roundTripCount
		if j.report != nil {
			j.report()
		}
	}
	return max(rate, bound)
}

// Called synchronously from QUIC's per-packet loss callback, before the
// extended callback retires sampler entries. A timestamp is a hint only:
// a packet on this connection may belong to a different association.
func (b *bbrSender) DatagramSentTime(n congestion.PacketNumber) monotime.Time {
	if b.datagramRole.Load() != 0 {
		if p := b.sampler.connectionStateMap.GetEntry(n); p != nil {
			return p.sentTime
		}
	}
	return 0
}
