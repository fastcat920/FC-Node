package congestion

import (
	"testing"
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

func TestAdaptiveColdDemandAndStop(t *testing.T) {
	for _, init := range []bool{true, false} {
		b := relayStartup()
		b.MarkDatagramPath(init)
		original, pace := b.initialCongestionWindow, b.pacingRate
		cold := 0
		b.EnableAdaptiveFlow(func() { cold++ }, nil, nil)
		b.ObserveDatagramRate(100000)
		b.sizeDatagramFlight()
		if cold != 0 || b.pacer.smoothDatagrams || b.initialCongestionWindow != original {
			t.Fatal("sparse train accelerated")
		}
		for _, rate := range []int64{550000, 900000, 8000000, 1 << 40} {
			b.ObserveDatagramRate(rate)
			b.sizeDatagramFlight()
		}
		if cold != 1 || !b.pacer.smoothDatagrams || b.initialCongestionWindow != 2*original ||
			b.congestionWindow != 2*original || b.pacingRate != 2*pace || b.bandwidthEstimate() != 0 {
			t.Fatalf("bad cold start role=%v count=%d window=%d rate=%d", init, cold, b.initialCongestionWindow, b.pacingRate)
		}
		base := congestion.ByteCount(b.pacingRate / BytesPerSecond)
		if got := b.bandwidthForPacer(); got != base {
			t.Fatal("unbounded pacing", got)
		}
		b.pacingRate *= 2
		if b.bandwidthForPacer() != base {
			t.Fatal("burst drained the window early")
		}
		b.pacingRate /= 4
		if b.bandwidthForPacer() != base/2 {
			t.Fatal("raised a slower existing pace")
		}
		b.pacingRate *= 4
		base *= 2
		b.resumeSustainedAt = b.roundTripCount + 4
		if b.bandwidthForPacer() != base {
			t.Fatal("accelerated after loss")
		}
		b.resumeSustainedAt = 0
		b.roundTripCount++
		if b.bandwidthForPacer() != base {
			t.Fatal("late acceleration")
		}
	}
}
func TestAdaptiveFlowRequiresExplicitSelection(t *testing.T) {
	b := sustainedSender()
	b.EnableAdaptiveFlow(nil, nil, nil)
	if b.guard != nil {
		t.Fatal("D acquired a guard")
	}
	b.GuardStartup(nil)
	b.EnableAdaptiveFlow(nil, nil, nil)
	if b.guard.adaptive != nil {
		t.Fatal("E acquired adaptive flow")
	}
	b = relayStartup()
	b.MarkDatagramPath(true)
	b.ObserveDatagramRate(100000)
	b.sizeDatagramFlight()
	if !b.startupSized || b.guard.adaptive != nil || b.pacer.smoothDatagrams {
		t.Fatal("F changed")
	}
}

func adaptiveDownload() *bbrSender {
	b := steadySender(nil)
	b.EnableAdaptiveFlow(nil, nil, nil)
	b.recoveryState = bbrRecoveryStateConservation
	b.recoveryWindow = 325000
	b.resumeSustainedAt = b.roundTripCount + 4
	return b
}

func TestAdaptiveDeadlineAndRecovery(t *testing.T) {
	b := adaptiveDownload()
	deferred, used := 0, 0
	b.EnableAdaptiveFlow(nil, func() { deferred++ }, func() { used++ })
	original := b.minRttTimestamp
	due := original.Add(minRttExpiry)
	b.numLossEventsInRound = defaultStartupFullLossCount + 2
	b.bytesLostInRound = 12000
	for _, dt := range []time.Duration{1, time.Millisecond, b.minRtt, 2*b.minRtt - 1} {
		if b.maybeUpdateMinRtt(due.Add(dt), b.minRtt+time.Millisecond, 1200) || b.minRttTimestamp != original ||
			b.probeWindow != 0 || deferred != 1 {
			t.Fatal("moving or early deadline", dt, deferred)
		}
	}
	stamp := due.Add(2 * b.minRtt)
	if !b.maybeUpdateMinRtt(stamp, b.minRtt+time.Millisecond, 1200) {
		t.Fatal("indefinite deferral")
	}
	b.maybeEnterOrExitProbeRtt(stamp, false, true)
	limit := b.GetCongestionWindow()
	if limit != 232500 || limit > b.recoveryWindow || used != 1 || b.mode != bbrModeProbeRtt {
		t.Fatal("unsafe probe", limit, used)
	}
	b.recoveryWindow = 190000
	b.bytesInFlight = 188000
	b.maybeEnterOrExitProbeRtt(stamp.Add(2), false, false)
	if b.GetCongestionWindow() != 190000 || b.exitProbeRttAt.IsZero() {
		t.Fatal("probe ignored recovery")
	}
	// Reports relative to a shrinking window alone cannot collapse a probe.
	b.numLossEventsInRound = 0
	b.bytesLostInRound = 0
	b.recoveryWindow = 400000
	b.maybeEnterOrExitProbeRtt(stamp.Add(3), false, false)
	if b.probeWindow != limit || used != 1 {
		t.Fatal("regrowth or double count")
	}
	b.bytesLostInRound = 15001
	b.maybeEnterOrExitProbeRtt(stamp.Add(4), false, false)
	if b.GetCongestionWindow() != b.minCongestionWindow || !b.exitProbeRttAt.IsZero() {
		t.Fatal("severe loss failed to drain")
	}
	b.bytesInFlight = b.minCongestionWindow
	b.maybeEnterOrExitProbeRtt(stamp.Add(5), false, false)
	end := b.exitProbeRttAt
	b.maybeEnterOrExitProbeRtt(end, false, false)
	if b.mode != bbrModeProbeRtt {
		t.Fatal("left before full round")
	}
	b.maybeEnterOrExitProbeRtt(end.Add(1), true, false)
	if b.mode != bbrModeProbeBw || b.probeWindow != 0 || b.guard.streamLimit != 0 || b.guard.adaptive.probeFlight != 0 {
		t.Fatal("stale probe state")
	}
}

func TestAdaptiveStreamWaitBoundaries(t *testing.T) {
	for name, change := range map[string]func(*bbrSender){
		"recent loss over cap": func(b *bbrSender) { b.bytesLostInRound = 15000 },
		"queue":                func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{smooth: 166 * time.Millisecond}) },
		"unknown":              func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{}) },
		"short":                func(b *bbrSender) { b.minRtt = 50 * time.Millisecond },
		"large flight":         func(b *bbrSender) { b.bytesInFlight = 850000 },
		"mixed":                func(b *bbrSender) { b.MarkDatagramPath(false) },
		"startup":              func(b *bbrSender) { b.mode = bbrModeStartup },
		"short transfer":       func(b *bbrSender) { b.sampler.totalBytesAcked = 10000 },
		"ordinary":             func(b *bbrSender) { b.profile = ProfileStandard },
		"idle":                 func(b *bbrSender) { b.exitingQuiescence = true },
		"probing":              func(b *bbrSender) { b.mode = bbrModeProbeRtt },
		"early":                func(b *bbrSender) { b.roundTripCount = 7 },
		"no timestamp":         func(b *bbrSender) { b.minRttTimestamp = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			b := adaptiveDownload()
			change(b)
			if b.deferStreamProbe(b.minRttTimestamp.Add(minRttExpiry+1), b.minRtt, 1) {
				t.Fatal("unsafe probe delay")
			}
		})
	}
	b := adaptiveDownload()
	d := b.minRttTimestamp.Add(minRttExpiry + 1)
	if b.deferStreamProbe(d, b.minRtt-time.Nanosecond, 1) || b.deferStreamProbe(d, b.minRtt+b.minRtt/8+1, 1) {
		t.Fatal("bad RTT sample accepted")
	}
	b.minRtt = 350 * time.Millisecond
	b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt})
	if b.deferStreamProbe(d.Add(500*time.Millisecond), b.minRtt, 0) {
		t.Fatal("absolute cap")
	}
}

func TestAdaptiveRecoveryPacing(t *testing.T) {
	b := adaptiveDownload()
	stamp := b.minRttTimestamp
	bw := b.bandwidthEstimate()
	b.pacingRate = bw * 5 / 4
	b.paceRecovery(stamp)
	if b.pacingRate != bw {
		t.Fatal("gain on top of loss")
	}
	for offset, want := range []float64{1.125, 0.875, 1} {
		b.cycleCurrentOffset = offset
		if got := b.cycleGain(); got != want {
			t.Fatal("unbalanced recovery", offset, got)
		}
	}
	b.recoveryState = bbrRecoveryStateGrowth
	b.pacingRate = bw * 9 / 8
	b.paceRecovery(stamp)
	if b.pacingRate != bw*9/8 {
		t.Fatal("clean recovery must not suppress all subsequent growth")
	}
	b.SetRTTStatsProvider(pathRTT{smooth: 163 * time.Millisecond})
	b.bytesInFlight = 800000
	b.recoveryState = bbrRecoveryStateNotInRecovery
	for i := 1; i <= 3; i++ {
		b.roundTripCount++
		b.pacingRate = bw * 5 / 4
		b.paceRecovery(stamp)
		if b.pacingRate != bw+bw*Bandwidth(i)/32 {
			t.Fatal("bad recovery step", i, b.pacingRate)
		}
	}
	b.pacingRate = bw
	b.paceRecovery(stamp.Add(minRttExpiry - b.minRtt))
	if b.pacingRate != bw*86/100 {
		t.Fatal("missing pre-drain")
	}
	b.pacingRate = bw / 2
	b.paceRecovery(stamp)
	if b.pacingRate != bw/2 || b.bandwidthEstimate() != bw || b.minRttTimestamp != stamp {
		t.Fatal("changed rate model or raised low pace")
	}
	b.MarkDatagramPath(true)
	b.pacingRate = bw * 5 / 4
	b.paceRecovery(monotime.Now())
	if b.pacingRate != bw*5/4 {
		t.Fatal("mixed flow changed")
	}
}

func ackedTrain(initiator bool) *bbrSender {
	b := relayStartup()
	b.EnableAdaptiveFlow(nil, nil, nil)
	b.MarkDatagramPath(initiator)
	b.ObserveDatagramRate(5400000)
	b.sizeDatagramFlight()
	b.minRtt = 150 * time.Millisecond
	b.maxBandwidth.Update(BandwidthFromDelta(210000, b.minRtt), 3)
	b.sampler.totalBytesAcked = b.initialCongestionWindow
	b.roundTripCount = 3
	b.observeDatagramRound()
	return b
}

func TestAdaptiveColdWindowIsACKClocked(t *testing.T) {
	for _, initiator := range []bool{true, false} {
		b := ackedTrain(initiator)
		want := congestion.ByteCount(735000)
		if initiator {
			want = 630000
		}
		if target := b.coldWindow(400000); target != want {
			t.Fatalf("initiator=%t, target=%d, want=%d", initiator, target, want)
		}
		// The first relay train can only echo what already arrived. It
		// should not cap later flights once ACKs show spare capacity.
		b.guard.relayRate = 1000000
		if initiator {
			want = 400000
		}
		if target := b.coldWindow(400000); target != want {
			t.Fatalf("initiator=%t, stale demand target=%d, want=%d", initiator, target, want)
		}
		b.guard.relayRate = 5400000
		b.congestionWindow = 520000
		b.calculateCongestionWindow(0, 0)
		if b.congestionWindow != 520000 {
			t.Fatal("grew without an ACK")
		}
		b.calculateCongestionWindow(1200, 0)
		if b.congestionWindow != 521200 {
			t.Fatal("window growth not ACK-clocked", b.congestionWindow)
		}
		b.maxCongestionWindow = 530000
		if b.coldWindow(400000) != b.maxCongestionWindow {
			t.Fatal("transport ceiling ignored")
		}
		if b.coldWindow(800000) != 800000 {
			t.Fatal("lowered existing BBR target")
		}
	}
}

func TestAdaptiveColdWindowGates(t *testing.T) {
	for name, change := range map[string]func(*bbrSender){
		"no flight":     func(b *bbrSender) { b.guard.adaptive.coldLimit = 0 },
		"no ACK":        func(b *bbrSender) { b.sampler.totalBytesAcked = 0 },
		"no demand":     func(b *bbrSender) { b.observeDatagramRound() },
		"queue growing": func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{smooth: 159 * time.Millisecond}) },
		"unknown RTT":   func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{}) },
		"short path":    func(b *bbrSender) { b.minRtt = 30 * time.Millisecond },
		"loss":          func(b *bbrSender) { b.numLossEventsInRound = 1 },
		"prior loss":    func(b *bbrSender) { b.resumeSustainedAt = 1 },
		"recovery":      func(b *bbrSender) { b.recoveryState = bbrRecoveryStateGrowth },
		"plateau":       func(b *bbrSender) { b.isAtFullBandwidth = true },
		"round nine":    func(b *bbrSender) { b.roundTripCount = 9 },
		"drain":         func(b *bbrSender) { b.mode = bbrModeDrain },
		"ordinary":      func(b *bbrSender) { b.profile = ProfileStandard },
		"no role":       func(b *bbrSender) { b.datagramRole.Store(0) },
	} {
		t.Run(name, func(t *testing.T) {
			b := ackedTrain(false)
			change(b)
			if target := b.coldWindow(400000); target != 400000 {
				t.Fatal("unexpected headroom", target)
			}
		})
	}
}

func TestAdaptiveSteadyStreamDrain(t *testing.T) {
	b := steadySender(nil)
	b.EnableAdaptiveFlow(nil, nil, nil)
	b.sampler.totalBytesAcked = 16 * b.initialCongestionWindow
	rate := b.bandwidthEstimate()
	b.pacingRate = rate
	b.prepareSteadyProbe(b.minRttTimestamp.Add(minRttExpiry - b.minRtt))
	if b.pacingRate != rate*92/100 || b.sustainedProbeWindow() != 675000 {
		t.Fatal("wrong clean drain", b.pacingRate, b.sustainedProbeWindow())
	}
	b.SetRTTStatsProvider(pathRTT{smooth: 156 * time.Millisecond})
	if b.sustainedProbeWindow() != 637500 {
		t.Fatal("stale clean window")
	}
	b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt})
	b.bytesInFlight = 850000
	if b.sustainedProbeWindow() != 637500 {
		t.Fatal("oversized flight")
	}
	b.bytesInFlight = 750000
	b.numLossEventsInRound = 1
	if b.sustainedProbeWindow() != 0 {
		t.Fatal("continued clean probe in recovery")
	}
}

func TestAdaptiveColdPacingAtBottleneck(t *testing.T) {
	b := ackedTrain(true)
	b.maxBandwidth.Update(BandwidthFromDelta(900000, b.minRtt), 4)
	if b.coldGain(1.75) != 1.75 {
		t.Fatal("too early to throttle")
	}
	b.maxBandwidth.Update(BandwidthFromDelta(1050000, b.minRtt), 5)
	b.pacingRate = 3 * b.bandwidthEstimate()
	if b.coldGain(1.75) != 1.4 || b.bandwidthForPacer() != 9800000 {
		t.Fatal("missed rising demand", b.bandwidthForPacer())
	}
	if b.coldGain(1.1) != 1.1 {
		t.Fatal("raised an existing ceiling")
	}
	b.SetRTTStatsProvider(pathRTT{smooth: 156 * time.Millisecond})
	if b.bandwidthForPacer() != 7000000 || b.coldGain(0.9) != 0.9 {
		t.Fatal("did not drain queue")
	}
	b.MarkDatagramPath(false)
	if b.coldGain(1.75) != 1.75 {
		t.Fatal("limited the return path")
	}
	b.MarkDatagramPath(true)
	b.guard.adaptive.coldLimit = 0
	if b.coldGain(1.75) != 1.75 {
		t.Fatal("no train")
	}
}
