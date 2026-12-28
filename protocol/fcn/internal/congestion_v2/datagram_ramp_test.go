package congestion

import (
	"sync"
	"testing"
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

func rampSender(now monotime.Time) (*bbrSender, *datagramRamp) {
	b := launchSender(now, nil)
	b.EnableDatagramRamp(nil, nil, nil)
	k := b.datagramRamp()
	k.last.Store(int64(now))
	b.datagramRounds = 3
	b.roundTripCount = 7
	b.sampler.totalBytesAcked = b.initialCongestionWindow * 8
	b.pacingRate = 160000000
	b.bytesInFlight = 750000
	return b, k
}

func TestRampOnlyReleasesExistingPacing(t *testing.T) {
	now := monotime.Now()
	b, k := rampSender(now)
	var accelerated, limited int
	k.onAccelerate = func() { accelerated++ }
	k.onLimit = func() { limited++ }
	flight, model, budget, window := b.bytesInFlight, b.pacingRate, b.pacer.budgetAtLastSent, b.GetCongestionWindow()
	for i := 0; i < 2; i++ {
		if got := k.pace(b, 20e6, 6e6, 850000, now); got != 7500000 {
			t.Fatal("late flight", got)
		}
		if got := k.pace(b, 7e6, 6e6, 850000, now); got != 7e6 {
			t.Fatal("crossed BBR ceiling", got)
		}
	}
	if accelerated != 1 || limited != 0 || b.bytesInFlight != flight || b.pacingRate != model ||
		b.pacer.budgetAtLastSent != budget || b.GetCongestionWindow() != window {
		t.Fatal("changed model, added credit or counted a round twice")
	}
	b.roundTripCount++
	if got := k.pace(b, 20e6, 8750000, 500000, now); got != 9300000 {
		t.Fatal("unbounded initiator", got)
	}
	b.MarkDatagramPath(false)
	if got := k.pace(b, 20e6, 8750000, 500000, now); got != 12500000 {
		t.Fatal("relay could not drain", got)
	}
	if accelerated != 2 {
		t.Fatal("round counter", accelerated)
	}
}

func TestRampRevertsWithoutLiveEvidence(t *testing.T) {
	now := monotime.Now()
	for key, change := range map[string]func(*bbrSender, *datagramRamp){
		"J-only":       func(_ *bbrSender, k *datagramRamp) { k.last.Store(0) },
		"future":       func(_ *bbrSender, k *datagramRamp) { k.last.Store(int64(now + 1)) },
		"stale":        func(_ *bbrSender, k *datagramRamp) { k.last.Store(int64(now.Add(-pressureLifetime))) },
		"stale-ack":    func(b *bbrSender, _ *datagramRamp) { b.sampler.lastAckedPacketAckTime = now.Add(-pressureLifetime) },
		"stale-first":  func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.first.Store(int64(now.Add(-launchSpan))) },
		"gap":          func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.gap.Store(int64(now)) },
		"loss":         func(b *bbrSender, _ *datagramRamp) { b.numLossEventsInRound = 1 },
		"review":       func(b *bbrSender, _ *datagramRamp) { b.guard.review.rate = 1 },
		"recovery":     func(b *bbrSender, _ *datagramRamp) { b.resumeSustainedAt = b.roundTripCount + 1 },
		"conservation": func(b *bbrSender, _ *datagramRamp) { b.recoveryState = bbrRecoveryStateConservation },
		"quiescent":    func(b *bbrSender, _ *datagramRamp) { b.exitingQuiescence = true },
		"short":        func(b *bbrSender, _ *datagramRamp) { b.minRtt = 79 * time.Millisecond },
		"too-long":     func(b *bbrSender, _ *datagramRamp) { b.minRtt = 501 * time.Millisecond },
		"late-sample": func(b *bbrSender, _ *datagramRamp) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt + 13*time.Millisecond})
		},
		"not-sized":    func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.coldLimit = 0 },
		"single-train": func(b *bbrSender, _ *datagramRamp) { b.datagramRounds = 1 },
		"too-early":    func(b *bbrSender, _ *datagramRamp) { b.sampler.totalBytesAcked = 0 },
		"late-round":   func(b *bbrSender, _ *datagramRamp) { b.roundTripCount = 14 },
	} {
		t.Run(key, func(t *testing.T) {
			b, k := rampSender(now)
			change(b, k)
			if got := k.pace(b, 20e6, 6e6, 850000, now); got > 6e6 || k.accelerated != 0 {
				t.Fatal("unearned ramp", got)
			}
		})
	}
}

func TestRampBridgeAndMeasuredRestart(t *testing.T) {
	now := monotime.Now()
	b, k := rampSender(now)
	limited := 0
	k.onLimit = func() { limited++ }
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + 40*time.Millisecond}, b.minRtt + 42*time.Millisecond})
	b.bytesInFlight = 1000000
	if got := b.bandwidthForPacer(); got != 4750000 {
		t.Fatal("queue did not drain", got)
	}
	b.roundTripCount++
	b.datagramRate.Store(0)
	b.observeDatagramRound()
	if !k.bridge(b, now) || k.bridge(b, now.Add(2*b.minRtt)) || b.datagramRounds != 0 {
		t.Fatal("bridge lifetime or synthetic demand")
	}
	if got := b.bandwidthForPacer(); got != 4750000 || limited != 2 {
		t.Fatal("missed train escaped to full rate", got, limited)
	}
	b.roundTripCount++
	if k.bridge(b, now) || b.bandwidthForPacer() != 20000000 {
		t.Fatal("stale bridge changed mixed stream")
	}
	b.datagramRounds = 2
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt})
	for _, want := range []congestion.ByteCount{5233333, 5233333, 7500000} {
		if got := k.pace(b, 20e6, 7e6, 850000, now); got != want {
			t.Fatalf("recovery round %d: %d, want %d", b.roundTripCount, got, want)
		}
		b.roundTripCount++
	}
	b.MarkDatagramPath(false)
	if k.bridge(b, now) {
		t.Fatal("applied initiator limit to relay")
	}
}

func TestRampOptInAndConcurrentTrains(t *testing.T) {
	b := steadySender(nil)
	if b.datagramRamp() != nil || b.EnableDatagramRamp(nil, nil, nil) != nil {
		t.Fatal("ramp without launch")
	}
	b.EnableAdaptiveFlow(nil, nil, nil)
	if b.EnableDatagramRamp(nil, nil, nil) != nil {
		t.Fatal("ramp changed G")
	}
	j := b.EnableDatagramLaunch(nil)
	ramp := b.EnableDatagramRamp(nil, nil, nil)
	j()
	if b.datagramRamp().last.Load() != 0 {
		t.Fatal("ordinary J train armed K")
	}
	b.MarkDatagramPath(true)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 1000 {
				b.ObserveDatagramRate(5400000)
				ramp()
				b.ObserveDatagramDrain()
			}
		})
	}
	for range 1000 {
		b.observeDatagramRound()
		_ = b.bandwidthForPacer()
	}
	wg.Wait()
	if b.datagramRamp().last.Load() == 0 || b.guard.adaptive.launch.first.Load() == 0 {
		t.Fatal("no published train")
	}
}

func TestRampDoesNotBorrowFromFirstFlightOrJ(t *testing.T) {
	now := monotime.Now()
	b := launchSender(now, nil)
	j := b.guard.adaptive.launch
	b.EnableDatagramRamp(nil, nil, nil)
	k := j.ramp
	b.datagramRounds = 0
	b.roundTripCount = 2
	if got := j.pace(b, 512000, now); got != 512000 || k.extraGrowth(b, 1200, now) != 0 {
		t.Fatal("J-only train armed K", got)
	}
	k.last.Store(int64(now))
	b.roundTripCount = 1
	if j.canPace(b) || k.extraGrowth(b, 1200, now) != 0 {
		t.Fatal("unearned first flight")
	}
	b.roundTripCount = 2
	iw := b.initialCongestionWindow
	b.sampler.totalBytesAcked = iw/4 - 1
	if k.extraGrowth(b, 1200, now) != 0 {
		t.Fatal("small ACK sample enabled extra growth")
	}
	b.sampler.totalBytesAcked = iw / 2
	if got := j.pace(b, 512000, now); got != 1280000 || b.datagramRounds != 0 {
		t.Fatal("second round did not use its ACKs", got)
	}
	b.congestionWindow = 4 * iw
	b.sampler.totalBytesAcked = 3 * iw
	for _, initiator := range []bool{true, false} {
		b.MarkDatagramPath(initiator)
		if got := j.pace(b, 512000, now); got != 4096000 {
			t.Fatal("unmatched eight-flight bound", got)
		}
	}
	b.MarkDatagramPath(true)
	k.last.Store(0)
	b.datagramRounds = 1
	if got := j.pace(b, 512000, now); got != 2048000 {
		t.Fatal("J four-flight ceiling changed", got)
	}
}

func TestRampGrowthBoundAndCancellation(t *testing.T) {
	now := monotime.Now()
	newFlow := func() (*bbrSender, *datagramRamp) {
		b := launchSender(now, nil)
		b.EnableDatagramRamp(nil, nil, nil)
		k := b.datagramRamp()
		k.last.Store(int64(now))
		return b, k
	}
	b, k := newFlow()
	iw := b.initialCongestionWindow
	if k.extraGrowth(b, 0, now) != 0 || k.extraGrowth(b, 1, now) != 1 || k.extraGrowth(b, 1200, now) != 1200 {
		t.Fatal("growth not clocked by the ACK")
	}
	b.congestionWindow = 8*iw - 1500
	if got := k.extraGrowth(b, 1200, now); got != 300 {
		t.Fatal("crossed eight-flight limit", got)
	}
	b.guard.relayRate, b.congestionWindow = 1000000, 149000
	if got := k.extraGrowth(b, 600, now); got != 400 {
		t.Fatal("exceeded demand over one RTT", got)
	}
	b.maxCongestionWindow = 149650
	if got := k.extraGrowth(b, 600, now); got != 50 {
		t.Fatal("exceeded configured limit", got)
	}
	for name, change := range map[string]func(*bbrSender, *datagramRamp){
		"no-udp":     func(b *bbrSender, _ *datagramRamp) { b.datagramRole.Store(0) },
		"no-train":   func(_ *bbrSender, k *datagramRamp) { k.last.Store(0) },
		"expired":    func(_ *bbrSender, k *datagramRamp) { k.last.Store(int64(now.Add(-pressureLifetime))) },
		"future":     func(_ *bbrSender, k *datagramRamp) { k.last.Store(int64(now + 1)) },
		"old-ack":    func(b *bbrSender, _ *datagramRamp) { b.sampler.lastAckedPacketAckTime = now.Add(-pressureLifetime) },
		"gap":        func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.gap.Store(int64(now)) },
		"loss":       func(b *bbrSender, _ *datagramRamp) { b.numLossEventsInRound = 1 },
		"prior-loss": func(b *bbrSender, _ *datagramRamp) { b.resumeSustainedAt = 2 },
		"review":     func(b *bbrSender, _ *datagramRamp) { b.guard.review.rate = 1 },
		"recovery":   func(b *bbrSender, _ *datagramRamp) { b.recoveryState = bbrRecoveryStateConservation },
		"delay": func(b *bbrSender, _ *datagramRamp) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + 7*time.Millisecond}, b.minRtt})
		},
		"late":     func(b *bbrSender, _ *datagramRamp) { b.roundTripCount = 7 },
		"drain":    func(b *bbrSender, _ *datagramRamp) { b.mode = bbrModeDrain },
		"idle":     func(b *bbrSender, _ *datagramRamp) { b.exitingQuiescence = true },
		"deadline": func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.first.Store(int64(now.Add(-launchSpan))) },
		"short":    func(b *bbrSender, _ *datagramRamp) { b.minRtt = 79 * time.Millisecond },
		"profile":  func(b *bbrSender, _ *datagramRamp) { b.profile = ProfileStandard },
	} {
		t.Run(name, func(t *testing.T) {
			b, k := newFlow()
			change(b, k)
			if got := k.extraGrowth(b, 1200, now); got != 0 {
				t.Fatal("unexpected ACK credit", got)
			}
		})
	}
}

func TestRampCatchUpOnlyForAgedRepliesWithCleanACKs(t *testing.T) {
	now := monotime.Now()
	newRelay := func() (*bbrSender, *datagramRamp) {
		b := launchSender(now, nil)
		b.EnableDatagramRamp(nil, nil, nil)
		b.MarkDatagramPath(false)
		k := b.datagramRamp()
		k.pending.Store(int64(now))
		k.last.Store(int64(now))
		b.resumeSustainedAt = b.roundTripCount + 2
		b.numLossEventsInRound = 1
		b.bytesLostInRound = b.initialCongestionWindow / 100
		return b, k
	}
	b, k := newRelay()
	reports := 0
	k.onAssist = func() { reports++ }
	for range 2 {
		if got := k.extraGrowth(b, 1200, now); got != 1200 {
			t.Fatalf("relay did not make up one acknowledged packet: %d", got)
		}
	}
	if reports != 1 {
		t.Fatal("assist was not counted once per round", reports)
	}
	b.congestionWindow = 8*b.initialCongestionWindow - 1500
	if got := k.extraGrowth(b, 1200, now); got != 300 {
		t.Fatal("lost bound on assisted flight", got)
	}
	for name, change := range map[string]func(*bbrSender, *datagramRamp){
		"initiator":       func(b *bbrSender, _ *datagramRamp) { b.MarkDatagramPath(true) },
		"no queue":        func(_ *bbrSender, k *datagramRamp) { k.pending.Store(0) },
		"stale queue":     func(_ *bbrSender, k *datagramRamp) { k.pending.Store(int64(now.Add(-pressureLifetime))) },
		"future queue":    func(_ *bbrSender, k *datagramRamp) { k.pending.Store(int64(now + 1)) },
		"stale train":     func(_ *bbrSender, k *datagramRamp) { k.last.Store(int64(now.Add(-pressureLifetime))) },
		"gap":             func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.gap.Store(int64(now)) },
		"review":          func(b *bbrSender, _ *datagramRamp) { b.guard.review.rate = 1 },
		"old loss":        func(b *bbrSender, _ *datagramRamp) { b.resumeSustainedAt = b.roundTripCount },
		"too many losses": func(b *bbrSender, _ *datagramRamp) { b.numLossEventsInRound = defaultStartupFullLossCount },
		"heavy loss":      func(b *bbrSender, _ *datagramRamp) { b.bytesLostInRound = b.initialCongestionWindow*3/100 + 1 },
		"post startup":    func(b *bbrSender, _ *datagramRamp) { b.mode = bbrModeProbeBw },
		"in recovery":     func(b *bbrSender, _ *datagramRamp) { b.recoveryState = bbrRecoveryStateGrowth },
		"stale ack":       func(b *bbrSender, _ *datagramRamp) { b.sampler.lastAckedPacketAckTime = now.Add(-pressureLifetime) },
		"smoothed delay": func(b *bbrSender, _ *datagramRamp) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + 2*time.Millisecond + 1}, b.minRtt})
		},
		"instant delay": func(b *bbrSender, _ *datagramRamp) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt + 10*time.Millisecond + 1})
		},
	} {
		t.Run(name, func(t *testing.T) {
			b, k := newRelay()
			change(b, k)
			if got := k.extraGrowth(b, 1200, now); got != 0 || k.assisted != 0 {
				t.Fatal("unexpected extra growth", got, k.assisted)
			}
		})
	}
}

func TestRampProbeAndDrainStayPaired(t *testing.T) {
	now := monotime.Now()
	b, k := rampSender(now)
	b.mode, b.isAtFullBandwidth, b.minRtt = bbrModeProbeBw, true, 240*time.Millisecond
	b.lastCycleStart, b.cycleCurrentOffset = now, 0
	up := b.cycleGain()
	if up <= 1 || up > 1.03 {
		t.Fatal("deep positive probe", up)
	}
	b.cycleCurrentOffset = 1
	k.last.Store(0)
	if down := b.cycleGain(); up+down != 2 || down >= 1 {
		t.Fatal("asymmetric drain", up, down)
	}
	if b.cycleGain() != 0.75 {
		t.Fatal("probe state leaked to another cycle")
	}
	b.cycleCurrentOffset = 0
	for _, stamp := range []monotime.Time{0, now + 1, now.Add(-2 * pressureLifetime)} {
		k.last.Store(int64(stamp))
		if b.cycleGain() != 1.25 {
			t.Fatal("changed cycle without recent K demand")
		}
	}
	k.last.Store(int64(now))
	k.peak, k.recent, k.pressure = 5400000, 8, 9
	_ = b.cycleGain()
	k.endFlight()
	if k.peak != 0 || k.recent != 0 || k.pressure != 0 || k.probe != 0 {
		t.Fatal("stale flight")
	}
	b.datagramRole.Store(0)
	if b.cycleGain() != 1.125 {
		t.Fatal("K changed stream probes")
	}
}

func TestRampDrainNeverArmsGrowthOrExtendsTrain(t *testing.T) {
	now := monotime.Now()
	b, k := rampSender(now)
	b.roundTripCount = 4
	k.last.Store(0)
	b.ObserveDatagramDrain()
	if k.draining.Load() != 0 {
		t.Fatal("drain without negotiation")
	}
	k.last.Store(int64(now))
	b.MarkDatagramPath(false)
	b.ObserveDatagramDrain()
	if k.draining.Load() != 0 {
		t.Fatal("braked replies")
	}
	b.MarkDatagramPath(true)
	b.ObserveDatagramDrain()
	at := monotime.Time(k.draining.Load())
	last := monotime.Time(k.last.Load())
	if last != now || at == 0 || !k.inDrain(at) || k.inDrain(at-1) || k.inDrain(at.Add(pressureLifetime)) {
		t.Fatal("guard changed sample time or did not expire")
	}
	if k.extraGrowth(b, 1200, at) != 0 || k.clean(b, at, last, false) {
		t.Fatal("accelerated while draining")
	}
	b.datagramRounds = 0
	k.last.Store(int64(at.Add(-3 * b.minRtt)))
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + 10*time.Millisecond}, b.minRtt})
	if got := k.guardSource(b, 15e6, 750000, at); got != 4750000 {
		t.Fatal("escaped the guard", got)
	}
	if got := k.guardSource(b, 15e6, 750000, at.Add(pressureLifetime)); got != 15e6 {
		t.Fatal("stale guard", got)
	}
	if got := k.guardSource(b, 2e6, 750000, at); got != 2e6 {
		t.Fatal("raised a lower rate")
	}
	if b.datagramRounds != 0 || b.datagramRate.Load() != 0 {
		t.Fatal("synthetic train")
	}
	k.endFlight()
	if k.draining.Load() != 0 {
		t.Fatal("retained drain across idle")
	}
}

func TestRampSmallFlightAndLossCeilings(t *testing.T) {
	now := monotime.Now()
	b, k := rampSender(now)
	b.minRtt = 120 * time.Millisecond
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt})
	reports := 0
	k.onLimit = func() { reports++ }
	bdp := 4*b.initialCongestionWindow - 1
	for range 2 {
		if got := k.guardSource(b, 20e6, bdp, now); got != 10200000 {
			t.Fatal("early burst", got)
		}
	}
	if reports != 1 || k.guardSource(b, 20e6, bdp+1, now) != 20e6 || k.guardSource(b, 20e6, bdp, now.Add(2*b.minRtt)) != 20e6 {
		t.Fatal("guard outlived recent demand or double-counted")
	}
	b.numLossEventsInRound = 1
	if got := k.sourceLimit(b, 20e6, 750000, 5000000, false, false); got != 12000000 {
		t.Fatal("uncapped repair burst", got)
	}
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + 9*time.Millisecond}, b.minRtt})
	if got := k.sourceLimit(b, 20e6, 750000, 5000000, false, false); got != 5e6 {
		t.Fatal("loss bypassed queue guard", got)
	}
}

func TestRampSourceNeedsDeliveryAndLowDelay(t *testing.T) {
	b, k := rampSender(monotime.Now())
	b.minRtt = 240 * time.Millisecond
	for _, tc := range []struct {
		name           string
		bw, want       congestion.ByteCount
		smooth, latest time.Duration
	}{
		{"insufficient delivery", 8900000, 9300000, 240, 240},
		{"both RTT limits", 9000000, 10200000, 242, 244},
		{"one late ACK", 9000000, 9300000, 240, 245},
		{"queue forming", 9000000, 9300000, 243, 240},
		{"no latest RTT", 9000000, 9300000, 240, 0},
		{"no smoothed RTT", 9000000, 9300000, 0, 240},
		{"measured capacity", 12000000, 12350000, 240, 240},
	} {
		b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: tc.smooth * time.Millisecond}, tc.latest * time.Millisecond})
		if got := k.sourceLimit(b, 20e6, 1500000, tc.bw, false, false); got != tc.want {
			t.Errorf("%s: got %d, want %d", tc.name, got, tc.want)
		}
		if got := k.sourceLimit(b, 7e6, 1500000, tc.bw, false, false); got != 7e6 {
			t.Errorf("%s: changed lower pacing rate to %d", tc.name, got)
		}
	}
}

func TestRampQueueTakesPrecedenceOverLoss(t *testing.T) {
	b, k := rampSender(monotime.Now())
	b.minRtt = 240 * time.Millisecond
	b.resumeSustainedAt = b.roundTripCount + 4
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + 4*time.Millisecond}, b.minRtt})
	if got := k.sourceLimit(b, 20e6, 1500000, 6e6, false, false); got != 6e6 {
		t.Fatal("loss overrode queue", got)
	}
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt})
	for _, want := range []congestion.ByteCount{6300000, 6300000, 6300000, 10800000, 9300000} {
		if got := k.sourceLimit(b, 20e6, 1500000, 6e6, false, false); got != want {
			t.Errorf("round %d: got %d, want %d", b.roundTripCount, got, want)
		}
		b.roundTripCount++
	}
}

func TestRampRepairAllowanceIsBoundedPerFlight(t *testing.T) {
	b, k := rampSender(monotime.Now())
	b.numLossEventsInRound = 1
	for _, tc := range []struct {
		ms   time.Duration
		want congestion.ByteCount
	}{
		{80, 12000000}, {120, 12000000}, {150, 11880000},
		{200, 11160000}, {240, 10800000}, {480, 9900000},
	} {
		b.minRtt = tc.ms * time.Millisecond
		b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt})
		if got := k.sourceLimit(b, 20e6, 750000, 5e6, false, false); got != tc.want {
			t.Errorf("%v: got %d, want %d", b.minRtt, got, tc.want)
		}
	}
}

func refillSender(now monotime.Time) (*bbrSender, *datagramRamp) {
	b, k := rampSender(now)
	b.minRtt = 240 * time.Millisecond
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt})
	b.mode, b.isAtFullBandwidth = bbrModeProbeBw, true
	b.pacingRate, b.pacingGain = 40000000, 1
	b.congestionWindow, b.bytesInFlight = 2400000, 1200000
	b.resumeSustainedAt = b.roundTripCount + 2
	k.peak = 6e6
	return b, k
}

func TestRampRefillRespectsMeasuredDeliveryAndRecovery(t *testing.T) {
	now := monotime.Now()
	b, k := refillSender(now)
	b.recoveryState, b.recoveryWindow = bbrRecoveryStateConservation, 1240000
	credit, model := b.pacer.budgetAtLastSent, b.bandwidthEstimate()
	if got := b.bandwidthForPacer(); got != 5375000 {
		t.Fatal("missing limited probe after a loss", got)
	}
	if b.recoveryWindow != 1240000 || b.congestionWindow != 2400000 || b.bytesInFlight != 1200000 ||
		b.pacer.budgetAtLastSent != credit || b.bandwidthEstimate() != model || b.pacingRate != 40000000 {
		t.Fatal("probe changed available credit, bandwidth model or window")
	}
	if k.refill(b, 6e6, now) != 6e6 {
		t.Fatal("existing probe reduced")
	}
	k.peak = 2900000
	b.datagramRate.Store(0)
	if got := k.refill(b, 5e6, now); got != 5220000 {
		t.Fatal("ignored train demand", got)
	}
	b.minRtt = 100 * time.Millisecond
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt})
	b.bytesInFlight = 500000
	b.ObserveDatagramRate(6e6)
	if got := k.refill(b, 5e6, now); got != 5500000 {
		t.Fatal("shorter path exceeded 10% or ignored the latest train", got)
	}
}

func TestRampRefillStopsWhenFeedbackChanges(t *testing.T) {
	now := monotime.Now()
	for name, change := range map[string]func(*bbrSender, *datagramRamp){
		"J peer":     func(_ *bbrSender, k *datagramRamp) { k.last.Store(0) },
		"no launch":  func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.first.Store(0) },
		"new launch": func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.first.Store(int64(now + 1)) },
		"late": func(b *bbrSender, _ *datagramRamp) {
			b.guard.adaptive.launch.first.Store(int64(now.Add(-2 * launchSpan)))
		},
		"no startup sample": func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.coldLimit = 0 },
		"relay":             func(b *bbrSender, _ *datagramRamp) { b.MarkDatagramPath(false) },
		"drain":             func(b *bbrSender, _ *datagramRamp) { b.mode = bbrModeDrain },
		"drain phase":       func(b *bbrSender, _ *datagramRamp) { b.pacingGain = 0.97 },
		"probe rtt":         func(b *bbrSender, _ *datagramRamp) { b.mode = bbrModeProbeRtt },
		"idle":              func(b *bbrSender, _ *datagramRamp) { b.exitingQuiescence = true },
		"one sparse round":  func(b *bbrSender, _ *datagramRamp) { b.datagramRounds = 1 },
		"loss aged out":     func(b *bbrSender, _ *datagramRamp) { b.resumeSustainedAt = b.roundTripCount },
		"heavy loss":        func(b *bbrSender, _ *datagramRamp) { b.bytesLostInRound = b.bytesInFlight*3/100 + 1 },
		"old train":         func(_ *bbrSender, k *datagramRamp) { k.last.Store(int64(now.Add(-pressureLifetime))) },
		"future train":      func(_ *bbrSender, k *datagramRamp) { k.last.Store(int64(now + 1)) },
		"old ACK":           func(b *bbrSender, _ *datagramRamp) { b.sampler.lastAckedPacketAckTime = now.Add(-pressureLifetime) },
		"future ACK":        func(b *bbrSender, _ *datagramRamp) { b.sampler.lastAckedPacketAckTime = now + 1 },
		"previous queue":    func(b *bbrSender, k *datagramRamp) { k.pressure = b.roundTripCount - 2 },
		"repair pause":      func(_ *bbrSender, k *datagramRamp) { k.draining.Store(int64(now)) },
		"large flight":      func(b *bbrSender, _ *datagramRamp) { b.bytesInFlight = b.getTargetCongestionWindow(1.1) + 1 },
		"small flight":      func(b *bbrSender, _ *datagramRamp) { b.bytesInFlight = b.initialCongestionWindow - 1 },
		"RTT rose": func(b *bbrSender, _ *datagramRamp) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + time.Millisecond + 1}, b.minRtt})
		},
		"last ACK slow": func(b *bbrSender, _ *datagramRamp) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt + 3*time.Millisecond + 1})
		},
	} {
		t.Run(name, func(t *testing.T) {
			b, k := refillSender(now)
			change(b, k)
			if got := k.refill(b, 5e6, now); got != 5e6 {
				t.Fatal("probe should have stopped", got)
			}
		})
	}
}

func TestRampReplyAssistRequiresRealQueueAndRecentLoss(t *testing.T) {
	now := monotime.Now()
	b, k := rampSender(now)
	b.ObserveQueuedReplies()
	if k.pending.Load() != 0 {
		t.Fatal("source marked as a relay")
	}
	b.MarkDatagramPath(false)
	b.ObserveQueuedReplies()
	at := monotime.Time(k.pending.Load())
	if at == 0 || k.relayPace(b, 5e6, at) != 5e6 {
		t.Fatal("queue without loss raised the rate")
	}
	b.resumeSustainedAt = b.roundTripCount + 2
	b.sampler.lastAckedPacketAckTime = at
	reports := 0
	k.onAssist = func() { reports++ }
	for range 2 {
		if got := k.relayPace(b, 5e6, at); got != 6750000 {
			t.Fatal("startup relief", got)
		}
	}
	if reports != 1 {
		t.Fatal("duplicate report", reports)
	}
	for _, event := range []monotime.Time{at - 1, at.Add(pressureLifetime)} {
		if k.relayPace(b, 5e6, event) != 5e6 {
			t.Fatal("stale or future queue report")
		}
	}
	b.mode = bbrModeDrain
	if k.relayPace(b, 3e6, at) != 3e6 {
		t.Fatal("drain interrupted")
	}
	b.mode, b.pacingGain = bbrModeProbeBw, 0.97
	if k.relayPace(b, 4e6, at) != 4e6 {
		t.Fatal("negative probe interrupted")
	}
	b.pacingGain = 1
	if k.relayPace(b, 5e6, at) != 5350000 {
		t.Fatal("bounded relay probe")
	}
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + 5*time.Millisecond}, b.minRtt})
	if k.relayPace(b, 5e6, at) != 5e6 {
		t.Fatal("accelerated while queuing on the path")
	}
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt})
	b.roundTripCount = b.resumeSustainedAt
	if k.relayPace(b, 5e6, at) != 5e6 {
		t.Fatal("stale loss")
	}
	k.endFlight()
	if k.pending.Load() != 0 {
		t.Fatal("carried backlog into next flight")
	}
}

func TestRampReplyRefillDoesNotInflateRecoveryWindow(t *testing.T) {
	now := monotime.Now()
	b, k := rampSender(now)
	b.MarkDatagramPath(false)
	b.roundTripCount, b.resumeSustainedAt = 3, 7
	b.recoveryState = bbrRecoveryStateConservation
	b.congestionWindow, b.recoveryWindow, b.bytesInFlight = 600000, 150000, 120000
	b.datagramRounds = 0
	k.pending.Store(int64(now))
	tokens := b.pacer.budgetAtLastSent
	for _, tc := range []struct{ rate, want congestion.ByteCount }{{750000, 1500000}, {1400000, 2000000}, {3000000, 3000000}} {
		if got := k.relayPace(b, tc.rate, now); got != tc.want {
			t.Fatalf("got %d, want %d", got, tc.want)
		}
	}
	if b.recoveryWindow != 150000 || b.congestionWindow != 600000 || b.pacer.budgetAtLastSent != tokens || b.bytesInFlight != 120000 {
		t.Fatal("relay pacing altered model, tokens or window")
	}
	b.sampler.lastAckedPacketAckTime = now.Add(-pressureLifetime)
	if k.relayPace(b, 750000, now) != 750000 {
		t.Fatal("reactivated after ACK clock stopped")
	}
}

func TestRampShortPacketHeadroomRequiresFreshACKs(t *testing.T) {
	now := monotime.Now()
	b, k := rampSender(now)
	b.minRtt = 240 * time.Millisecond
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt})
	b.initialCongestionWindow = 153600
	b.guard.relayRate = 2880000 // 24 480-byte datagrams in a four millisecond sample
	b.ObserveDatagramRate(2880000)
	b.bytesInFlight, b.congestionWindow = 1200000, 2400000
	prev := b.pacer.budgetAtLastSent
	// This sender already delivers 5 MB/s. The low train estimate should
	// not undo an entire round's progress on an otherwise idle link.
	if got := k.pace(b, 12e6, 6e6, 1200000, now); got != 5500000 {
		t.Fatal("unexpected measured step on a small-packet train", got)
	}
	if got := k.pace(b, 5010000, 5010000, 1200000, now); got != 5010000 {
		t.Fatal("exceeded the raw BBR rate", got)
	}
	if b.pacer.budgetAtLastSent != prev || b.congestionWindow != 2400000 || b.bytesInFlight != 1200000 ||
		b.bandwidthEstimate()/BytesPerSecond != 5e6 {
		t.Fatal("the step must only change the pacing ceiling")
	}

	for _, tc := range []struct {
		name   string
		change func(*bbrSender, *datagramRamp)
	}{
		{"old ACK", func(b *bbrSender, _ *datagramRamp) { b.sampler.lastAckedPacketAckTime = now.Add(-pressureLifetime) }},
		{"previous reply gap", func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.gap.Store(int64(now.Add(-2 * b.minRtt))) }},
		{"recent pressure", func(b *bbrSender, k *datagramRamp) { k.pressure = b.roundTripCount - 2 }},
		{"drain", func(_ *bbrSender, k *datagramRamp) { k.draining.Store(int64(now)) }},
		{"end of launch", func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.first.Store(int64(now.Add(-launchSpan))) }},
		{"rising smoothed RTT", func(b *bbrSender, _ *datagramRamp) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + time.Millisecond + 1}, b.minRtt})
		}},
		{"rising last RTT", func(b *bbrSender, _ *datagramRamp) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt + 3*time.Millisecond + 1})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u, v := rampSender(now)
			u.minRtt, u.initialCongestionWindow = b.minRtt, b.initialCongestionWindow
			u.SetRTTStatsProvider(launchRTT{pathRTT{smooth: u.minRtt}, u.minRtt})
			u.guard.relayRate = 2880000
			u.ObserveDatagramRate(2880000)
			tc.change(u, v)
			if got := v.pace(u, 12e6, 6e6, 1200000, now); got != 5145833 {
				t.Fatal("expected regular 7 ms headroom", got)
			}
		})
	}
}

func TestRampCleanTrainBoundFollowsWindowAndDemand(t *testing.T) {
	b, k := rampSender(monotime.Now())
	b.initialCongestionWindow = 153600
	b.guard.relayRate = 5400000
	b.ObserveDatagramRate(5400000)
	for _, tc := range []struct {
		rtt      time.Duration
		bw, want congestion.ByteCount
	}{
		{200 * time.Millisecond, 9200000, 9598800},
		{320 * time.Millisecond, 8900000, 9330000}, // room from two initial windows
		{320 * time.Millisecond, 9200000, 9401250}, // preserve the ordinary 7 ms probe
		{240 * time.Millisecond, 8000000, 8370000}, // less than 1.5 times sample
		{240 * time.Millisecond, 8100000, 9180000}, // existing cap is higher than this step
	} {
		b.minRtt = tc.rtt
		b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: tc.rtt}, tc.rtt})
		if got := k.sourceLimit(b, 15e6, 1500000, tc.bw, true, false); got != tc.want {
			t.Errorf("RTT %v delivery %d: got %d want %d", tc.rtt, tc.bw, got, tc.want)
		}
	}
}

func unsizedRelay(now monotime.Time) (*bbrSender, *datagramRamp) {
	b := launchSender(now, nil)
	b.MarkDatagramPath(false)
	b.EnableDatagramRamp(nil, nil, nil)
	k := b.datagramRamp()
	b.startupSized = true
	b.guard.relayRate, b.guard.relayLimit, b.guard.adaptive.coldLimit = 0, 0, 0
	b.congestionWindow = b.initialCongestionWindow
	b.pacingRate = BandwidthFromDelta(b.initialCongestionWindow, b.minRtt)
	b.ObserveDatagramRate(6000000)
	k.last.Store(int64(now))
	return b, k
}

func TestRampMissedRelaySizingIsBoundedAndOnceOnly(t *testing.T) {
	now := monotime.Now()
	for _, round := range []roundTripCount{2, 3, 4} {
		b, k := unsizedRelay(now)
		b.roundTripCount = round
		iw, rate := b.initialCongestionWindow, b.pacingRate
		acked, budget := b.sampler.TotalBytesAcked(), b.pacer.budgetAtLastSent
		seen := 0
		k.onAssist = func() { seen++ }
		b.guard.adaptive.onCold = func() { t.Fatal("double counted as initial sizing") }
		b.OnPacketSent(now, iw/2, 1, 1200, true)
		if b.initialCongestionWindow != 2*iw || b.congestionWindow != 2*iw ||
			b.pacingRate != 2*rate || !b.pacer.smoothDatagrams ||
			b.guard.adaptive.coldLimit != congestion.ByteCount(2*rate/BytesPerSecond) ||
			b.guard.relayLimit != 2*iw || seen != 1 {
			t.Fatalf("round %d: cwnd %d pacing %d assists %d", round, b.congestionWindow, b.pacingRate, seen)
		}
		b.ObserveDatagramRate(12000000)
		k.sizeLateRelay(b, now)
		if b.initialCongestionWindow != 2*iw || b.guard.relayRate != 6000000 || b.pacingRate != 2*rate ||
			b.sampler.TotalBytesAcked() != acked || b.pacer.budgetAtLastSent > budget || seen != 1 {
			t.Fatal("compounded sizing, recorded false delivery or granted credit")
		}
	}
	b, k := unsizedRelay(now)
	b.ObserveDatagramRate(600000)
	k.sizeLateRelay(b, now)
	if b.initialCongestionWindow != 90000 {
		t.Fatalf("exceeded one RTT of measured demand: %d", b.initialCongestionWindow)
	}
	b, k = unsizedRelay(now)
	b.maxCongestionWindow = 100000
	k.sizeLateRelay(b, now)
	if b.initialCongestionWindow != 100000 {
		t.Fatalf("missed configured window bound: %d", b.initialCongestionWindow)
	}
}

func TestRampMissedRelaySizingRequiresLiveEvidence(t *testing.T) {
	now := monotime.Now()
	for name, change := range map[string]func(*bbrSender, *datagramRamp){
		"initiator":   func(b *bbrSender, _ *datagramRamp) { b.MarkDatagramPath(true) },
		"stream":      func(b *bbrSender, _ *datagramRamp) { b.datagramRole.Store(0) },
		"first":       func(b *bbrSender, _ *datagramRamp) { b.roundTripCount = 1 },
		"late":        func(b *bbrSender, _ *datagramRamp) { b.roundTripCount = 5 },
		"deadline":    func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.first.Store(int64(now.Add(-launchSpan))) },
		"unarmed":     func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.first.Store(0) },
		"J only":      func(_ *bbrSender, k *datagramRamp) { k.last.Store(0) },
		"other mode":  func(b *bbrSender, _ *datagramRamp) { b.mode = bbrModeProbeBw },
		"not sized":   func(b *bbrSender, _ *datagramRamp) { b.startupSized = false },
		"normal":      func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.coldLimit = 1 },
		"prior grant": func(b *bbrSender, _ *datagramRamp) { b.guard.relayLimit = 2 * b.initialCongestionWindow },
		"window":      func(b *bbrSender, _ *datagramRamp) { b.congestionWindow = 2 * b.initialCongestionWindow },
		"no demand":   func(b *bbrSender, _ *datagramRamp) { b.datagramRate.Store(0) },
		"sparse":      func(b *bbrSender, _ *datagramRamp) { b.ObserveDatagramRate(10000) },
		"no flight":   func(b *bbrSender, _ *datagramRamp) { b.bytesInFlight = b.initialCongestionWindow/4 - 1 },
		"old train":   func(_ *bbrSender, k *datagramRamp) { k.last.Store(int64(now.Add(-pressureLifetime))) },
		"old both": func(_ *bbrSender, k *datagramRamp) {
			k.last.Store(int64(now.Add(-pressureLifetime)))
			k.pending.Store(k.last.Load())
		},
		"old queued": func(b *bbrSender, k *datagramRamp) {
			k.last.Store(int64(now.Add(-b.minRtt)))
			k.pending.Store(int64(now))
		},
		"future":      func(_ *bbrSender, k *datagramRamp) { k.last.Store(int64(now + 1)) },
		"no delivery": func(b *bbrSender, _ *datagramRamp) { b.sampler.totalBytesAcked = 0 },
		"no ack":      func(b *bbrSender, _ *datagramRamp) { b.sampler.lastAckedPacketAckTime = 0 },
		"old ack":     func(b *bbrSender, _ *datagramRamp) { b.sampler.lastAckedPacketAckTime = now.Add(-b.minRtt) },
		"future ack":  func(b *bbrSender, _ *datagramRamp) { b.sampler.lastAckedPacketAckTime = now + 1 },
		"loss count":  func(b *bbrSender, _ *datagramRamp) { b.numLossEventsInRound = defaultStartupFullLossCount },
		"loss volume": func(b *bbrSender, _ *datagramRamp) { b.bytesLostInRound = b.bytesInFlight/32 + 1 },
		"recovery":    func(b *bbrSender, _ *datagramRamp) { b.recoveryState = bbrRecoveryStateConservation },
		"review":      func(b *bbrSender, _ *datagramRamp) { b.guard.review.rate = 1 },
		"after idle":  func(b *bbrSender, _ *datagramRamp) { b.exitingQuiescence = true },
		"at capacity": func(b *bbrSender, _ *datagramRamp) { b.isAtFullBandwidth = true },
		"not K":       func(b *bbrSender, _ *datagramRamp) { b.profile = ProfileStandard },
		"queue": func(b *bbrSender, _ *datagramRamp) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + 4*time.Millisecond}, b.minRtt})
		},
		"spike": func(b *bbrSender, _ *datagramRamp) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt + 11*time.Millisecond})
		},
	} {
		b, k := unsizedRelay(now)
		change(b, k)
		iw, cw, rate, limit := b.initialCongestionWindow, b.congestionWindow, b.pacingRate, b.guard.adaptive.coldLimit
		k.sizeLateRelay(b, now)
		if b.initialCongestionWindow != iw || b.congestionWindow != cw || b.pacingRate != rate ||
			b.guard.adaptive.coldLimit != limit || k.assisted != 0 {
			t.Fatal("incorrect sizing", name)
		}
	}
}

func TestRampAgedRepliesBridgeStalledSampleOnlyUntilNextRTT(t *testing.T) {
	now := monotime.Now()
	b, k := unsizedRelay(now)
	k.last.Store(int64(now.Add(-2 * pressureLifetime)))
	k.pending.Store(int64(now.Add(-time.Millisecond)))
	b.resumeSustainedAt = b.roundTripCount + 1
	before := b.resumeSustainedAt
	k.sizeLateRelay(b, now)
	if k.assisted == 0 || b.resumeSustainedAt != before || b.guard.adaptive.coldLimit == 0 {
		t.Fatal("did not preserve recovery and size an aged queue")
	}
}

// The stock test RTT provider has a fixed 150 ms minimum. Override
// only that value to model the long path and keep the raw RTT samples.
type rampPath struct {
	launchRTT
	minRTT time.Duration
}

func (p rampPath) MinRTT() time.Duration { return p.minRTT }

func queueRTT(b *bbrSender, smooth, latest time.Duration) {
	b.minRtt = 240 * time.Millisecond
	b.SetRTTStatsProvider(rampPath{launchRTT{pathRTT{smooth: b.minRtt + smooth}, b.minRtt + latest}, b.minRtt})
}

func TestRampCadenceRequiresDistinctFreshLowDelayGroups(t *testing.T) {
	now := monotime.Now()
	b, k := rampSender(now)
	sample := func(offset time.Duration, delta time.Duration) bool {
		at := now.Add(offset)
		b.sampler.lastAckedPacketAckTime = at
		queueRTT(b, 4*time.Millisecond, delta)
		return k.acks.observe(b, at, at)
	}
	const ms = time.Millisecond
	if sample(0, 0) || sample(0, 0) || sample(500*time.Microsecond, 0) || sample(8*ms, 5*ms) || sample(24*ms, 5*ms) {
		t.Fatal("counted one near-floor batch as two or accelerated before two intervals")
	}
	if !sample(24*ms, ms) || !sample(32*ms, 6*ms) {
		t.Fatal("missed two recent distinct low-delay batches")
	}
	if sample(34*ms, 0) || sample(44*ms, 0) || !sample(55*ms, ms) ||
		sample(72*ms, 0) || sample(70*ms, 0) {
		t.Fatal("did not reset on a short, long, or reversed interval")
	}
	for i := 1; i <= 12; i++ {
		delta := 5 * ms
		if i == 1 {
			delta = 0
		}
		if sample((70+10*time.Duration(i))*ms, delta) && i >= 10 {
			t.Fatal("expired low-delay evidence")
		}
	}
	for _, bad := range []monotime.Time{0, now + 1, now.Add(-pressureLifetime)} {
		b.sampler.lastAckedPacketAckTime = bad
		if k.acks.observe(b, now, now) || k.acks != (ackCadence{}) {
			t.Fatal("stale or future ACK")
		}
	}
}

func groupedRamp(now monotime.Time) (*bbrSender, *datagramRamp) {
	b, k := rampSender(now)
	queueRTT(b, 4*time.Millisecond, time.Millisecond)
	for _, offset := range []time.Duration{-20 * time.Millisecond, -10 * time.Millisecond} {
		at := now.Add(offset)
		k.last.Store(int64(at))
		b.sampler.lastAckedPacketAckTime = at
		k.guardSource(b, 6e6, 2*b.initialCongestionWindow, at)
	}
	k.last.Store(int64(now))
	b.sampler.lastAckedPacketAckTime = now
	return b, k
}

func TestRampCadenceDoesNotBypassQueueOrLossCaps(t *testing.T) {
	const ms = time.Millisecond
	now := monotime.Now()
	pace := func(b *bbrSender, k *datagramRamp) congestion.ByteCount {
		return k.pace(b, 20e6, 5e6, 5*b.initialCongestionWindow, now)
	}
	b, k := groupedRamp(now)
	before := b.pacer.budgetAtLastSent
	if got := pace(b, k); got != 9150000 || k.pressure != 0 || before != b.pacer.budgetAtLastSent {
		t.Fatal("did not reuse controlled refill or granted extra credit", got)
	}
	if got := k.pace(b, 6e6, 5e6, 5*b.initialCongestionWindow, now); got != 6e6 {
		t.Fatal("exceeded available pacing", got)
	}
	queueRTT(b, 10*ms, 3*ms)
	if got := pace(b, k); got != 5e6 || k.pressure != 0 {
		t.Fatal("must hold delivery", got)
	}
	queueRTT(b, 10*ms+1, ms)
	if got := pace(b, k); got != 5e6 || k.pressure != b.roundTripCount {
		t.Fatal("did not latch queue pressure", got)
	}
	queueRTT(b, ms, ms)
	b.roundTripCount += 2
	if got := pace(b, k); got > 5000000+5000000*7/240 {
		t.Fatal("cleared two-round cooldown", got)
	}
	for name, change := range map[string]func(*bbrSender, *datagramRamp){
		"short": func(b *bbrSender, _ *datagramRamp) {
			b.minRtt = 220 * ms
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + 4*ms}, b.minRtt})
		},
		"loss":     func(b *bbrSender, _ *datagramRamp) { b.numLossEventsInRound = 1 },
		"recovery": func(b *bbrSender, _ *datagramRamp) { b.recoveryState = bbrRecoveryStateConservation },
		"gap":      func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.gap.Store(int64(now)) },
		"paused":   func(b *bbrSender, _ *datagramRamp) { b.resumeSustainedAt = b.roundTripCount + 1 },
		"spike":    func(b *bbrSender, _ *datagramRamp) { queueRTT(b, 4*ms, 13*ms) },
		"old":      func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.first.Store(int64(now.Add(-launchSpan))) },
		"drain":    func(_ *bbrSender, k *datagramRamp) { k.draining.Store(int64(now)) },
		"stale":    func(_ *bbrSender, k *datagramRamp) { k.last.Store(int64(now.Add(-pressureLifetime))) },
		"idle":     func(b *bbrSender, _ *datagramRamp) { b.exitingQuiescence = true },
		"not K":    func(_ *bbrSender, k *datagramRamp) { k.last.Store(0) },
	} {
		b, k := groupedRamp(now)
		change(b, k)
		if got := pace(b, k); got > 5e6 {
			t.Fatal(name, got)
		}
	}
}

func TestRampLateRelayRemembersOneDemandSample(t *testing.T) {
	const ms = time.Millisecond
	now := monotime.Now()
	for _, tc := range []struct {
		name                string
		age                 time.Duration
		agedQueue, newTrain bool
		current             int64
		want                bool
	}{
		{"next ACK", ms, false, false, 0, true},
		{"blocked writer", 239 * ms, true, false, 0, true},
		{"late", 240 * ms, true, false, 0, false},
		{"different train", ms, false, true, 0, false},
		{"new low demand", ms, true, true, 1000, false},
		{"no backlog", 25 * ms, false, false, 0, false},
	} {
		b, k := unsizedRelay(now)
		queueRTT(b, 6*ms, ms)
		iw := b.initialCongestionWindow
		k.sizeLateRelay(b, now)
		if b.initialCongestionWindow != iw || k.demand != 6e6 {
			t.Fatal("must wait for RTT to settle")
		}
		b.observeDatagramRound()
		at := now.Add(tc.age)
		b.sampler.lastAckedPacketAckTime = at
		if tc.agedQueue {
			k.pending.Store(int64(at))
		}
		if tc.newTrain {
			k.last.Store(int64(at))
		}
		b.ObserveDatagramRate(tc.current)
		queueRTT(b, ms, ms)
		k.sizeLateRelay(b, at)
		if (b.initialCongestionWindow == 2*iw) != tc.want || b.datagramRate.Load() != tc.current {
			t.Fatal(tc.name, b.initialCongestionWindow, k.demand, iw)
		}
		k.acks.intervals = 2
		k.endFlight()
		if k.demand != 0 || k.demandAt != 0 || k.acks != (ackCadence{}) {
			t.Fatal("leaked across flights")
		}
	}
}

func TestRampOnlyPreTrainDelayedACKMaySizeEarly(t *testing.T) {
	now := monotime.Now()
	const ms = time.Millisecond
	for name, change := range map[string]func(*bbrSender, *datagramRamp){
		"pre-train":         nil,
		"data already sent": func(b *bbrSender, _ *datagramRamp) { b.sampler.lastAckedPacketAckTime++ },
		"loss":              func(b *bbrSender, _ *datagramRamp) { b.numLossEventsInRound = 1 },
		"previous recovery": func(b *bbrSender, _ *datagramRamp) { b.resumeSustainedAt = 3 },
		"next round":        func(b *bbrSender, _ *datagramRamp) { b.roundTripCount = 3 },
		"old ACK":           func(b *bbrSender, _ *datagramRamp) { b.sampler.lastAckedPacketAckTime = now.Add(-pressureLifetime) },
		"real queue":        func(b *bbrSender, _ *datagramRamp) { queueRTT(b, 3*ms+1, 24*ms) },
		"spike":             func(b *bbrSender, _ *datagramRamp) { queueRTT(b, 3*ms, 24*ms+1) },
		"saved":             func(b *bbrSender, k *datagramRamp) { k.demand, k.demandAt = b.datagramRate.Swap(0), now },
	} {
		b, k := unsizedRelay(now)
		queueRTT(b, 3*ms, 24*ms)
		b.roundTripCount = 2
		first := now.Add(-8 * ms)
		b.guard.adaptive.launch.first.Store(int64(first))
		b.sampler.lastAckedPacketAckTime = first
		iw := b.initialCongestionWindow
		if change != nil {
			change(b, k)
		}
		k.sizeLateRelay(b, now)
		if (b.initialCongestionWindow == 2*iw) != (change == nil) {
			t.Fatal(name, b.initialCongestionWindow)
		}
	}
}

func TestRampRelayOnlyReleasesExistingPacingForLiveQueue(t *testing.T) {
	now := monotime.Now()
	const ms = time.Millisecond
	for name, change := range map[string]func(*bbrSender, *datagramRamp){
		"queued":      nil,
		"old backlog": func(_ *bbrSender, k *datagramRamp) { k.pending.Store(int64(now.Add(-pressureLifetime))) },
		"future":      func(_ *bbrSender, k *datagramRamp) { k.pending.Store(int64(now + 1)) },
		"not K":       func(_ *bbrSender, k *datagramRamp) { k.last.Store(0) },
		"stale K":     func(_ *bbrSender, k *datagramRamp) { k.last.Store(int64(now.Add(-pressureLifetime))) },
		"source":      func(b *bbrSender, _ *datagramRamp) { b.MarkDatagramPath(true) },
		"queue":       func(b *bbrSender, _ *datagramRamp) { queueRTT(b, 10*ms+1, ms) },
		"spike":       func(b *bbrSender, _ *datagramRamp) { queueRTT(b, 8*ms, 12*ms+1) },
		"loss":        func(b *bbrSender, _ *datagramRamp) { b.numLossEventsInRound = 1 },
		"gap":         func(b *bbrSender, _ *datagramRamp) { b.guard.adaptive.launch.gap.Store(int64(now)) },
		"idle":        func(b *bbrSender, _ *datagramRamp) { b.exitingQuiescence = true },
	} {
		b, k := rampSender(now)
		b.MarkDatagramPath(false)
		b.roundTripCount = 4
		k.pending.Store(int64(now))
		queueRTT(b, 10*ms, ms)
		if change != nil {
			change(b, k)
		}
		budget := b.pacer.budgetAtLastSent
		rate := b.guard.adaptive.launch.pace(b, 6e5, now)
		extra := k.extraGrowth(b, 1200, now)
		if (rate > 6e5) != (change == nil) || (extra > 0) != (change == nil) || budget != b.pacer.budgetAtLastSent {
			t.Fatal(name, rate, extra)
		}
	}
}
