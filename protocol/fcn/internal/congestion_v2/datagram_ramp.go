package congestion

import (
	"sync/atomic"
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

// Share the regular bandwidth probe's time budget with clean STARTUP.
const datagramProbeSpan = 7 * time.Millisecond

// A batched path may hold its measured delivery through a longer
// scheduling gap. This is not a license to accelerate a queued source.
const datagramBatchTolerance = 10 * time.Millisecond

// K reuses J's ACK clock and loss detection. Only the callback returned by
// EnableDatagramRamp records a mutually negotiated train. All fields except
// the atomic timestamps are private to the congestion-control loop.
type datagramRamp struct {
	last, draining, pending atomic.Int64

	acks                            ackCadence
	demandAt                        monotime.Time
	demand                          int64
	peak                            congestion.ByteCount
	probe                           float64
	recent, pressure                roundTripCount
	accelerated, limited, assisted  roundTripCount
	onAccelerate, onLimit, onAssist func()
}

// EnableDatagramRamp must be called before publishing the sender. Keep the
// ordinary launch callback available for J peers on the same implementation.
func (b *bbrSender) EnableDatagramRamp(accelerate, limit, assist func()) func() {
	g := b.guard
	if g == nil || g.adaptive == nil || g.adaptive.launch == nil {
		return nil
	}
	j := g.adaptive.launch
	k := &datagramRamp{onAccelerate: accelerate, onLimit: limit, onAssist: assist}
	j.ramp = k
	return func() {
		now := monotime.Now()
		j.train(now)
		k.last.Store(int64(now))
	}
}

func (b *bbrSender) datagramRamp() *datagramRamp {
	if g := b.guard; g != nil && g.adaptive != nil && g.adaptive.launch != nil {
		return g.adaptive.launch.ramp
	}
	return nil
}

func (k *datagramRamp) endFlight() {
	k.peak, k.recent, k.pressure, k.probe = 0, 0, 0, 0
	k.acks = ackCadence{}
	k.demandAt, k.demand = 0, 0
	k.draining.Store(0)
	k.pending.Store(0)
}

// While parity is suspended the source can still be busy. This is
// only a brake. Do not renew the launch, rate estimate or ACK clock.
func (b *bbrSender) ObserveDatagramDrain() {
	if k := b.datagramRamp(); k != nil && k.last.Load() != 0 && b.datagramRole.Load() == datagramInitiator {
		k.draining.Store(int64(monotime.Now()))
	}
}

func (k *datagramRamp) inDrain(now monotime.Time) bool {
	at := monotime.Time(k.draining.Load())
	return at != 0 && at <= now && now.Sub(at) < pressureLifetime
}

// Only the reader of a negotiated relay queue publishes this timestamp.
// The adaptive relay checks both age and depth before calling us.
func (b *bbrSender) ObserveQueuedReplies() {
	if k := b.datagramRamp(); k != nil && k.last.Load() != 0 && b.datagramRole.Load() == datagramRelay {
		k.pending.Store(int64(monotime.Now()))
	}
}

// If the first two QUIC rounds end before the first dense replies,
// the source can run a full flight ahead of the relay. Recheck once
// only with healthy ACKs and RTT. A real queue can bridge a blocked
// writer's train sample for at most one propagation RTT.
// Keep the ordinary two-window limit. Never compound an earlier grant.
func (k *datagramRamp) sizeLateRelay(b *bbrSender, now monotime.Time) {
	g := b.guard
	iw := b.initialCongestionWindow
	if g.adaptive.coldLimit != 0 || g.relayLimit != 0 || !b.startupSized ||
		b.datagramRole.Load() != datagramRelay || b.roundTripCount < 2 || b.roundTripCount > 4 ||
		b.profile != ProfileSustained || b.mode != bbrModeStartup || b.isAtFullBandwidth ||
		b.exitingQuiescence || b.InRecovery() || g.review.rate != 0 ||
		b.bytesInFlight < iw/4 || b.congestionWindow >= 2*iw ||
		b.numLossEventsInRound >= defaultStartupFullLossCount || b.bytesLostInRound > b.bytesInFlight/32 {
		return
	}
	first := monotime.Time(g.adaptive.launch.first.Load())
	last := monotime.Time(k.last.Load())
	at := monotime.Time(k.pending.Load())
	ack := b.sampler.lastAckedPacketAckTime
	rtt := b.rttStats.MinRTT()
	if rtt < 80*time.Millisecond || rtt > 500*time.Millisecond ||
		first == 0 || now.Sub(first) >= launchSpan || last < first || last > now || now.Sub(last) >= rtt ||
		ack == 0 || ack > now || now.Sub(ack) >= rtt || b.sampler.TotalBytesAcked() == 0 {
		return
	}
	queued := at >= first && at <= now && now.Sub(at) < pressureLifetime
	if now.Sub(last) >= pressureLifetime && !queued {
		return
	}
	// The ACK loop can clear the per-round rate before the pacer can
	// retry this grant. Save a real sample while waiting for RTT to
	// settle. Never replace a nonzero current measurement, nor use an
	// older train without a live queue. The original deadline still wins.
	rate := b.datagramRate.Load()
	measured := rate > 0
	if measured {
		bytes := congestion.ByteCount(rate * int64(rtt) / int64(time.Second))
		if bytes > iw && last > k.demandAt && now.Sub(last) < pressureLifetime &&
			(k.demandAt == 0 || now.Sub(k.demandAt) >= rtt || rate >= k.demand || bytes >= 2*iw) {
			k.demandAt, k.demand = last, rate
		}
	} else if k.demandAt >= first && k.demandAt <= last && now.Sub(k.demandAt) < rtt &&
		(queued || k.demandAt == last) {
		rate = k.demand
	}
	smooth, latest := b.rttStats.SmoothedRTT(), b.rttStats.LatestRTT()
	if smooth <= 0 || latest <= 0 || smooth > rtt+3*time.Millisecond {
		return
	}
	if latest > rtt+10*time.Millisecond {
		// A delayed ACK already present at the start of the train
		// cannot describe queuing of these replies. Allow only that
		// earlier ACK, reject spikes during the train, and never
		// use this exception with a saved rate or a recovery flight.
		if ack > first || now.Sub(ack) >= pressureLifetime || b.roundTripCount != 2 ||
			rtt < 8*pressureLifetime || latest > rtt+pressureLifetime ||
			b.resumeSustainedAt != 0 || b.numLossEventsInRound != 0 || b.bytesLostInRound != 0 ||
			k.demandAt != last || k.demand != rate || !measured {
			return
		}
	}
	target := min(2*iw, b.maxCongestionWindow, congestion.ByteCount(rate*int64(rtt)/int64(time.Second)))
	if target <= iw {
		return
	}
	// Size from actual demand, not queue depth. Do not add credit,
	// count another cold start, or modify the loss/recovery state.
	g.relayRate, g.relayLimit = rate, target
	g.adaptive.coldLimit = min(congestion.ByteCount(rate), congestion.ByteCount(BandwidthFromDelta(target, rtt)/BytesPerSecond))
	b.pacer.smoothDatagrams = true
	b.applyDatagramFlight(target, rtt, 2*b.pacingRate)
	k.reportAssist(b)
}

// The source can grow a flight before the first reply loss is visible
// to it. Spend existing window space on those replies while the relay
// has a backlog and short ACK times. Never grow the recovery window,
// grant tokens, or interrupt a drain or an RTT probe.
func (k *datagramRamp) relayPace(b *bbrSender, rate congestion.ByteCount, now monotime.Time) congestion.ByteCount {
	if b.profile != ProfileSustained || b.exitingQuiescence || b.roundTripCount >= b.resumeSustainedAt ||
		b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond || b.guard.adaptive.coldLimit == 0 ||
		b.datagramRole.Load() != datagramRelay || k.last.Load() == 0 ||
		(b.mode != bbrModeStartup && (b.mode != bbrModeProbeBw || b.pacingGain < 1)) {
		return rate
	}
	at := monotime.Time(k.pending.Load())
	ack := b.sampler.lastAckedPacketAckTime
	if at == 0 || at > now || now.Sub(at) >= pressureLifetime || ack == 0 || ack > now || now.Sub(ack) >= pressureLifetime {
		return rate
	}
	rtt, latest := b.rttStats.SmoothedRTT(), b.rttStats.LatestRTT()
	if rtt <= 0 || latest <= 0 || rtt > b.minRtt+4*time.Millisecond || latest > b.minRtt+10*time.Millisecond {
		return rate
	}
	target := rate
	if b.mode == bbrModeStartup && b.roundTripCount <= 5 && b.bytesInFlight > b.initialCongestionWindow/2 &&
		rtt <= b.minRtt+3*time.Millisecond {
		// Use the *smaller* of the congestion and recovery windows.
		flight := congestion.ByteCount(BandwidthFromDelta(b.GetCongestionWindow(), b.minRtt) / BytesPerSecond)
		target = max(target, min(2*rate, 2*flight))
	}
	if b.datagramRounds > 0 {
		bw := congestion.ByteCount(b.bandwidthEstimate() / BytesPerSecond)
		if b.mode == bbrModeStartup {
			target = max(target, min(congestion.ByteCount(b.PacingRate()/BytesPerSecond), bw*135/100))
		} else {
			target = max(target, bw+bw*7/100)
		}
	}
	if target > rate {
		k.reportAssist(b)
	}
	return target
}

func (k *datagramRamp) reportAssist(b *bbrSender) {
	if k.assisted != b.roundTripCount {
		k.assisted = b.roundTripCount
		if k.onAssist != nil {
			k.onAssist()
		}
	}
}

// An early short loss can leave the reply flight a whole round behind
// the source. Allow clean ACKs to catch it up only while the relay still
// reports aged replies. This does not change BBR's loss exit or recovery.
func (k *datagramRamp) catchUp(b *bbrSender, now monotime.Time) bool {
	if b.datagramRole.Load() != datagramRelay || b.roundTripCount >= b.resumeSustainedAt ||
		b.numLossEventsInRound >= defaultStartupFullLossCount ||
		b.bytesLostInRound*100 > max(b.initialCongestionWindow, b.bytesInFlight)*3 {
		return false
	}
	at := monotime.Time(k.pending.Load())
	return at != 0 && at <= now && now.Sub(at) < pressureLifetime &&
		b.rttStats.SmoothedRTT() <= b.minRtt+2*time.Millisecond &&
		b.rttStats.LatestRTT() <= b.minRtt+10*time.Millisecond
}

// Called only after the STARTUP, train and ACK checks. A high-RTT
// relay can see its ACKs arrive in groups on the same link as the
// requests. With a live backlog allow a little extra smoothed delay,
// still subject to the same instantaneous RTT, pacing and cwnd caps.
func (k *datagramRamp) queuedRelay(b *bbrSender, now monotime.Time) bool {
	if b.datagramRole.Load() != datagramRelay || b.minRtt/32 < datagramProbeSpan ||
		b.guard.adaptive.launch.gap.Load() != 0 || b.rttStats.LatestRTT() <= 0 ||
		b.rttStats.SmoothedRTT() > b.minRtt+datagramBatchTolerance {
		return false
	}
	at, last := monotime.Time(k.pending.Load()), monotime.Time(k.last.Load())
	return at != 0 && at <= now && now.Sub(at) < pressureLifetime &&
		last != 0 && last <= now && now.Sub(last) < pressureLifetime
}

// Room for K's early ACK ramp is determined by the live train, not by
// the permanent CONNECT-UDP marker. A gap during launch disables the
// extra growth. The first train and the two-second deadline never move.
func (k *datagramRamp) room(b *bbrSender, now monotime.Time) bool {
	if b.profile != ProfileSustained || b.mode != bbrModeStartup || b.isAtFullBandwidth ||
		b.roundTripCount < 2 || b.roundTripCount > 6 || b.exitingQuiescence ||
		b.InRecovery() ||
		b.guard.review.rate != 0 || b.guard.adaptive.coldLimit == 0 ||
		b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond {
		return false
	}
	j := b.guard.adaptive.launch
	first, last := monotime.Time(j.first.Load()), monotime.Time(k.last.Load())
	ack := b.sampler.lastAckedPacketAckTime
	if first == 0 || last < first || last > now || now.Sub(first) >= launchSpan ||
		now.Sub(last) >= pressureLifetime || j.gap.Load() != 0 || k.inDrain(now) ||
		ack < first || ack > now || now.Sub(ack) >= pressureLifetime {
		return false
	}
	rtt, latest := b.rttStats.SmoothedRTT(), b.rttStats.LatestRTT()
	if b.resumeSustainedAt != 0 || b.numLossEventsInRound != 0 {
		return rtt > 0 && latest > 0 && k.catchUp(b, now)
	}
	return rtt > 0 && (rtt <= b.minRtt+6*time.Millisecond || k.queuedRelay(b, now)) &&
		latest > 0 && latest <= b.minRtt+12*time.Millisecond
}

// At most one extra byte of growth per byte actually ACKed, only while
// BBR is still increasing the window. Do not enlarge the initial flight,
// invent a delivery sample, or grow past demand for one propagation RTT.
func (k *datagramRamp) extraGrowth(b *bbrSender, acked congestion.ByteCount, now monotime.Time) congestion.ByteCount {
	iw := b.initialCongestionWindow
	if acked <= 0 || b.sampler.TotalBytesAcked() < iw/4 || b.bytesInFlight < iw/2 ||
		b.congestionWindow >= 8*iw || b.datagramRole.Load() == 0 || b.bandwidthEstimate() == 0 ||
		!k.room(b, now) {
		return 0
	}
	demand := max(b.guard.relayRate, b.datagramRate.Load())
	bytes := congestion.ByteCount(demand * int64(b.minRtt) / int64(time.Second))
	limit := min(8*iw, bytes, b.maxCongestionWindow)
	extra := max(0, min(acked, limit-b.congestionWindow-acked))
	if extra != 0 && b.resumeSustainedAt != 0 {
		k.reportAssist(b)
	}
	return extra
}

// A quarter of a 240 ms flight would queue 60 ms on a full link.
// Bound the probe to seven milliseconds of delivery for active UDP.
// Match the drain to the actual probe even if the train goes quiet.
func (k *datagramRamp) probeGain(b *bbrSender, gain float64, now monotime.Time) float64 {
	prev := k.probe
	k.probe = 0
	if b.cycleCurrentOffset == 1 && prev != 0 {
		return 1 - prev
	}
	if b.cycleCurrentOffset != 0 || b.profile != ProfileSustained || b.mode != bbrModeProbeBw ||
		b.roundTripCount < 5 || b.datagramRounds == 0 || b.exitingQuiescence ||
		b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond {
		return gain
	}
	last := monotime.Time(k.last.Load())
	if last == 0 || now < last || now.Sub(last) >= 2*pressureLifetime {
		return gain
	}
	k.probe = min(gain-1, float64(datagramProbeSpan)/float64(b.minRtt))
	return 1 + k.probe
}

// The repair sender intentionally stops sampling trains during a drain.
// Missing one sample must not restore full STARTUP gain while the previous
// flight is still queued. Never synthesize demand or renew a stale train.
func (k *datagramRamp) bridge(b *bbrSender, now monotime.Time) bool {
	if k.recent == 0 || b.roundTripCount != k.recent+1 || b.exitingQuiescence ||
		b.datagramRole.Load() != datagramInitiator || b.rttStats.SmoothedRTT() <= b.minRtt+5*time.Millisecond {
		return false
	}
	last := monotime.Time(k.last.Load())
	return last != 0 && last <= now && now.Sub(last) < 2*b.minRtt
}

// An ACK batch can inflate the smoothed RTT even when the path
// repeatedly returns to its propagation delay. Keep two independent
// low-delay batches. Multiple ACKs in the same millisecond count once.
type ackCadence struct {
	seen, near, prior monotime.Time
	intervals         uint8
}

func (d *ackCadence) observe(b *bbrSender, now, last monotime.Time) bool {
	// No extra tolerance on paths too short for the normal probe budget.
	if b.minRtt/32 < datagramProbeSpan || b.resumeSustainedAt != 0 || b.numLossEventsInRound != 0 ||
		b.InRecovery() || b.exitingQuiescence || last == 0 || last > now ||
		now.Sub(last) >= pressureLifetime || b.roundTripCount > 13 {
		if d.seen != 0 {
			*d = ackCadence{}
		}
		return false
	}
	ack := b.sampler.lastAckedPacketAckTime
	if ack == 0 || ack > now || now.Sub(ack) >= pressureLifetime {
		*d = ackCadence{}
		return false
	}
	const batch = pressureLifetime / 3
	gap := ack.Sub(d.seen)
	switch {
	case d.seen == 0 || gap < 0 || gap > 2*batch || (gap >= time.Millisecond && gap < batch):
		*d = ackCadence{seen: ack}
	case gap >= batch:
		d.seen = ack
		d.intervals = min(2, d.intervals+1)
	}
	if latest := b.rttStats.LatestRTT(); d.near != d.seen && latest > 0 && latest <= b.minRtt+2*time.Millisecond {
		d.prior, d.near = d.near, d.seen
	}
	return d.intervals == 2 && d.prior != 0 && now.Sub(d.prior) <= 4*pressureLifetime
}

// A clean measured flight may use more of the existing BBR refill rate.
// Never extend J's start time, create tokens in the pacer,
// or use a train alone as an estimate of path capacity.
func (k *datagramRamp) clean(b *bbrSender, now, last monotime.Time, batched bool) bool {
	g := b.guard
	j := g.adaptive.launch
	if b.datagramRounds < 2 || b.roundTripCount > 13 || b.isAtFullBandwidth || b.exitingQuiescence ||
		b.InRecovery() || b.resumeSustainedAt != 0 || b.numLossEventsInRound != 0 ||
		g.review.rate != 0 || g.adaptive.coldLimit == 0 || now.Sub(last) >= pressureLifetime ||
		b.bytesInFlight < b.initialCongestionWindow/2 || b.sampler.TotalBytesAcked() < b.initialCongestionWindow {
		return false
	}
	first := monotime.Time(j.first.Load())
	ack := b.sampler.lastAckedPacketAckTime
	if first == 0 || last < first || now.Sub(first) >= launchSpan || k.inDrain(now) ||
		ack < first || ack > now || now.Sub(ack) >= pressureLifetime {
		return false
	}
	if gap := monotime.Time(j.gap.Load()); gap != 0 && now.Sub(gap) < b.minRtt {
		return false
	}
	rtt, latest := b.rttStats.SmoothedRTT(), b.rttStats.LatestRTT()
	limit := min(b.minRtt/32, 5*time.Millisecond)
	if batched {
		limit = datagramBatchTolerance
	}
	return rtt > 0 && rtt <= b.minRtt+limit &&
		latest > 0 && latest <= b.minRtt+min(b.minRtt/8, 12*time.Millisecond)
}

// Called at four measured initial windows and above. The relay needs room
// to drain replies already in flight. Only the initiator limits new load.
func (k *datagramRamp) pace(b *bbrSender, rate, ordinary, bdp congestion.ByteCount, now monotime.Time) congestion.ByteCount {
	last := monotime.Time(k.last.Load())
	if last == 0 || last > now || b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond ||
		now.Sub(last) >= 2*b.minRtt || b.exitingQuiescence {
		return ordinary
	}
	bw := congestion.ByteCount(b.bandwidthEstimate() / BytesPerSecond)
	if bw <= 0 {
		return ordinary
	}
	bound := ordinary
	source := b.datagramRole.Load() == datagramInitiator
	batched := source && k.acks.observe(b, now, last)
	fresh := k.clean(b, now, last, batched)
	if fresh {
		// Smooth the transition out of the first ACK-limited flights.
		limit := bw + bw/2
		if bdp < 10*b.initialCongestionWindow {
			limit += bw
		}
		bound = max(bound, min(rate, limit))
	}
	if source {
		bound = k.sourceLimit(b, bound, bdp, bw, fresh, batched)
	}
	if bound > ordinary && k.accelerated != b.roundTripCount {
		k.accelerated = b.roundTripCount
		if k.onAccelerate != nil {
			k.onAccelerate()
		}
	} else if bound < ordinary {
		k.reportLimit(b)
	}
	return bound
}

func (k *datagramRamp) reportLimit(b *bbrSender) {
	if k.limited != b.roundTripCount {
		k.limited = b.roundTripCount
		if k.onLimit != nil {
			k.onLimit()
		}
	}
}

// On shorter sustained paths, four measured windows can already fill
// a narrow link. Bound the preceding flights too. When the FEC sampler
// pauses, keep draining only while real datagrams and delay agree.
func (k *datagramRamp) guardSource(b *bbrSender, rate, bdp congestion.ByteCount, now monotime.Time) congestion.ByteCount {
	last := monotime.Time(k.last.Load())
	if last == 0 || last > now || b.exitingQuiescence || b.guard.adaptive.coldLimit == 0 ||
		b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond {
		return rate
	}
	bw := congestion.ByteCount(b.bandwidthEstimate() / BytesPerSecond)
	if bw <= 0 {
		return rate
	}
	// Learn the spacing before the four-window source limit starts.
	if bdp < 4*b.initialCongestionWindow {
		k.acks.observe(b, now, last)
	}
	bound := rate
	if k.inDrain(now) && b.rttStats.SmoothedRTT() > b.minRtt+5*time.Millisecond {
		bound = min(rate, bw-bw/20)
	} else if bdp < 4*b.initialCongestionWindow && b.minRtt <= 140*time.Millisecond &&
		b.datagramRounds > 0 && now.Sub(last) < 2*b.minRtt && b.resumeSustainedAt == 0 {
		demand := congestion.ByteCount(max(b.guard.relayRate, b.datagramRate.Load()))
		if demand > 0 && bw*4 >= demand {
			bound = min(rate, max(demand*17/10, bw+bw/16))
		}
	}
	if bound < rate {
		k.reportLimit(b)
	}
	return bound
}

// A short burst can end STARTUP while an active train is still backlogged.
// During the first few seconds of PROBE_BW only, try another small amount
// of delivery. Never interrupt draining or raise either window. Loss
// accounting, the bandwidth estimate and the pacer's credit are untouched.
func (k *datagramRamp) refill(b *bbrSender, rate congestion.ByteCount, now monotime.Time) congestion.ByteCount {
	if b.mode != bbrModeProbeBw || b.pacingGain < 1 || b.profile != ProfileSustained ||
		b.datagramRole.Load() != datagramInitiator || b.datagramRounds < 2 ||
		b.roundTripCount >= b.resumeSustainedAt || b.exitingQuiescence ||
		b.minRtt < 80*time.Millisecond || b.minRtt > 500*time.Millisecond ||
		b.guard.adaptive.coldLimit == 0 || b.bytesInFlight < b.initialCongestionWindow ||
		k.recentPressure(b) || b.bytesLostInRound*100 > b.bytesInFlight*3 {
		return rate
	}
	first := monotime.Time(b.guard.adaptive.launch.first.Load())
	last := monotime.Time(k.last.Load())
	ack := b.sampler.lastAckedPacketAckTime
	if first == 0 || last == 0 || last < first || last > now || now.Sub(first) >= 2*launchSpan ||
		now.Sub(last) >= pressureLifetime || ack == 0 || ack < first || ack > now ||
		now.Sub(ack) >= pressureLifetime || k.inDrain(now) {
		return rate
	}
	smooth, latest := b.rttStats.SmoothedRTT(), b.rttStats.LatestRTT()
	if smooth <= 0 || latest <= 0 || smooth > b.minRtt+time.Millisecond ||
		latest > b.minRtt+3*time.Millisecond || b.bytesInFlight > b.getTargetCongestionWindow(1.1) {
		return rate
	}
	// At most an extra 18 ms of measured delivery per RTT, and never
	// more than 10%. Reuse the loss ceiling even on the positive probe.
	bw := congestion.ByteCount(b.bandwidthEstimate() / BytesPerSecond)
	peak := max(k.peak, congestion.ByteCount(b.datagramRate.Load()))
	bonus := min(bw/10, bw*congestion.ByteCount(18*time.Millisecond)/congestion.ByteCount(b.minRtt))
	return max(rate, min(peak*18/10, bw+bonus))
}

func (k *datagramRamp) recentPressure(b *bbrSender) bool {
	return k.pressure != 0 && b.roundTripCount <= k.pressure+2
}

func (k *datagramRamp) sourceLimit(b *bbrSender, rate, bdp, bw congestion.ByteCount, fresh, batched bool) congestion.ByteCount {
	if b.datagramRounds > 0 {
		k.recent = b.roundTripCount
		k.peak = max(k.peak, congestion.ByteCount(b.guard.relayRate), congestion.ByteCount(b.datagramRate.Load()))
	}
	smooth := b.rttStats.SmoothedRTT()
	if fresh && batched && k.peak > 0 && !k.recentPressure(b) {
		// Treat mild variation as batching only while the low-delay
		// evidence persists. Above 5 ms hold delivery steady; do not
		// let a single batch latch a two-round queue penalty. Otherwise
		// halve the usual 5% parity margin and skip the extra probe.
		if smooth > b.minRtt+5*time.Millisecond {
			return min(rate, bw)
		}
		return min(rate, max(bw, k.peak*61/40))
	}
	if smooth > b.minRtt+min(3*time.Millisecond, b.minRtt/32) {
		k.pressure = b.roundTripCount
		if smooth > b.minRtt+14*time.Millisecond && b.bytesInFlight > bdp+bdp/12 {
			return min(rate, bw-bw/20)
		}
		return min(rate, bw)
	}
	if k.peak <= 0 || b.datagramRounds == 0 {
		return rate
	}
	// A single low-delay ACK after a queue or loss is not evidence
	// that the return path has drained. Use measured delivery for the
	// next two rounds, even if a repair is currently pending.
	recentLoss := b.roundTripCount < b.resumeSustainedAt || b.numLossEventsInRound != 0
	allowance := datagramProbeSpan
	if recentLoss {
		allowance = 12 * time.Millisecond
	}
	headroom := bw * congestion.ByteCount(allowance) / congestion.ByteCount(b.minRtt)
	if k.recentPressure(b) {
		return min(rate, bw+min(bw/12, headroom))
	}
	// Keep some room for parity. Otherwise earn the higher demand
	// ceiling with actual delivery and both recent and smoothed RTT.
	floor := k.peak * 31 / 20
	if recentLoss {
		// A fixed rate multiplier builds a larger burst on longer paths.
		// Above 1.5 times the train rate allow at most 72 ms of extra
		// demand per flight, with a hard cap of twice the train rate.
		extra := k.peak * congestion.ByteCount(3*pressureLifetime) / congestion.ByteCount(b.minRtt)
		floor = k.peak + k.peak/2 + min(k.peak/2, extra)
	} else if latest := b.rttStats.LatestRTT(); bw*2 >= k.peak*3 && smooth > 0 &&
		smooth <= b.minRtt+2*time.Millisecond && latest > 0 && latest <= b.minRtt+4*time.Millisecond {
		floor = k.peak * 17 / 10
		if fresh && smooth <= b.minRtt+time.Millisecond && latest <= b.minRtt+3*time.Millisecond &&
			b.guard.adaptive.launch.gap.Load() == 0 {
			// The train sample is capped by a minimum observation interval,
			// so a busy sender of short packets can hit the demand cap
			// while ACKs still show spare capacity. Allow a bounded step
			// within the existing pacer. Never add credit or grow a window.
			// Spread at most two initial windows over a full RTT or one
			// eighth of launch, whichever is longer.
			span := max(b.minRtt, launchSpan/8)
			room := congestion.ByteCount(BandwidthFromDelta(b.initialCongestionWindow, span) / BytesPerSecond)
			step := min(bw/5, bw*congestion.ByteCount(pressureLifetime)/congestion.ByteCount(b.minRtt))
			floor = max(floor, min(2*k.peak, k.peak*31/20+2*room, bw+step))
		}
	}
	return min(rate, max(floor, bw+headroom))
}
