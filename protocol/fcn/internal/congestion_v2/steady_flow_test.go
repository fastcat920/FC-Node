package congestion

import (
	"testing"
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

func steadySender(report func()) *bbrSender {
	b := sustainedSender()
	b.GuardStartup(nil)
	b.EnableSteadyFlow(report)
	b.sampler.totalBytesAcked = 8 * b.initialCongestionWindow
	b.bytesInFlight = 750000
	b.minRttTimestamp = monotime.Now()
	return b
}

func TestBurstPacingTracksDemandNotStreamLifetime(t *testing.T) {
	for _, init := range []bool{true, false} {
		b := steadySender(nil)
		b.MarkDatagramPath(init)
		b.pacingRate = 160000000
		b.pacer.SetMaxDatagramSize(1200)
		b.observeDatagramRound()
		if b.pacer.maxBurstSize() != 80000 {
			t.Fatal("no active train")
		}
		b.ObserveDatagramRate(8000000)
		b.observeDatagramRound()
		if b.pacer.maxBurstSize() != 25000 || b.bandwidthForPacer() != 20000000 {
			t.Fatal("wrong accumulated credit or refill rate")
		}
		now := monotime.Now()
		b.pacer.SentPacket(now, 24000)
		if b.pacer.Budget(now.Add(time.Millisecond)) != 21000 {
			t.Fatal("changed refill")
		}
		if b.pacer.Budget(now.Add(time.Second)) != 25000 {
			t.Fatal("accumulated idle burst")
		}
		b.pacingRate = 800000
		if b.pacer.maxBurstSize() != 8*1200 {
			t.Fatal("wrong low rate floor")
		}
		b.observeDatagramRound()
		if b.pacer.smoothDatagrams || b.pacer.maxBurstSize() != 10*1200 {
			t.Fatal("stale UDP policy")
		}
	}
	for _, guarded := range []bool{true, false} {
		b := sustainedSender()
		if guarded {
			b.GuardStartup(nil)
		}
		b.MarkDatagramPath(true)
		b.ObserveDatagramRate(8000000)
		b.observeDatagramRound()
		if b.pacer.smoothDatagrams {
			t.Fatal("changed D or E")
		}
	}
	p := NewPacer(func() congestion.ByteCount { return 1000000 })
	if p.smoothDatagrams {
		t.Fatal("changed default pacer")
	}
}

func TestSteadyProbePreparation(t *testing.T) {
	b := steadySender(nil)
	rate, stamp, cwnd := b.bandwidthEstimate(), b.minRttTimestamp, b.congestionWindow
	edge := stamp.Add(minRttExpiry - 2*b.minRtt)
	b.pacingGain = 1.125
	b.calculatePacingRate(0)
	normal := b.pacingRate
	b.prepareSteadyProbe(edge.Add(-time.Nanosecond))
	if normal != 45000000 || b.pacingRate != normal {
		t.Fatal("premature drain", normal, b.pacingRate)
	}
	b.prepareSteadyProbe(edge)
	if b.pacingRate != 34400000 || b.bandwidthEstimate() != rate || b.congestionWindow != cwnd || b.minRttTimestamp != stamp {
		t.Fatal("expected a temporary rate ceiling without a model change", b.pacingRate)
	}
	b.pacingRate = rate / 2
	b.prepareSteadyProbe(edge)
	if b.pacingRate != rate/2 {
		t.Fatal("raised a low pacing rate")
	}
	// A better RTT sample cancels the pending drain even without a round boundary.
	b.maybeUpdateMinRtt(edge.Add(time.Millisecond), b.minRtt-time.Millisecond, 0)
	b.calculatePacingRate(0)
	b.prepareSteadyProbe(edge.Add(2 * time.Millisecond))
	if b.pacingRate != normal {
		t.Fatal("stale drain after a better sample")
	}
	b.minRtt = time.Second
	b.prepareSteadyProbe(b.minRttTimestamp.Add(minRttExpiry - time.Second - time.Nanosecond))
	if b.pacingRate != normal {
		t.Fatal("preparation longer than one second")
	}
}

func TestSteadyStartupPacingIsReversible(t *testing.T) {
	b := steadySender(nil)
	b.mode, b.isAtFullBandwidth = bbrModeStartup, false
	b.pacingRate = 2 * b.bandwidthEstimate()
	window, model := b.congestionWindow, b.pacingRate
	b.roundTripCount = 3
	b.bytesInFlight = b.getTargetCongestionWindow(1.08) + 1
	at := b.minRtt + 3*time.Millisecond
	assert := func(rtt time.Duration, want congestion.ByteCount) {
		t.Helper()
		b.SetRTTStatsProvider(pathRTT{smooth: rtt})
		if got := b.bandwidthForPacer(); got != want {
			t.Fatalf("pacer = %d, want %d", got, want)
		}
		if b.mode != bbrModeStartup || b.isAtFullBandwidth || b.guard.candidate != 0 ||
			b.congestionWindow != window || b.pacingRate != model {
			t.Fatal("pacing changed startup decision or window")
		}
	}
	assert(at, 10000000)
	assert(at+1, 5000000)
	assert(at, 10000000)
	b.bytesInFlight--
	assert(at+1, 10000000)
	b.bytesInFlight++
	b.roundTripCount--
	assert(at+1, 10000000)
	b.roundTripCount++
	b.minRtt = 320 * time.Millisecond
	b.bytesInFlight = b.getTargetCongestionWindow(1.08) + 1
	at = b.minRtt + 4*time.Millisecond
	assert(at, 10000000)
	assert(at+1, 5000000)
	b.pacingRate = b.bandwidthEstimate() / 2
	model = b.pacingRate
	assert(at+1, 2500000)
	b.pacingRate = 2 * b.bandwidthEstimate()
	model = b.pacingRate
	b.MarkDatagramPath(false)
	assert(at+1, 10000000)
	b.datagramRole.Store(0)
	b.GuardStartup(nil) // E
	assert(at+1, 10000000)
}

func relayStartup() *bbrSender {
	b := NewBbrSender(1200, 64, ProfileSustained)
	b.GuardStartup(nil)
	b.EnableSteadyFlow(nil)
	b.SetRTTStatsProvider(pathRTT{smooth: 151 * time.Millisecond})
	b.roundTripCount = 2
	b.bytesInFlight = b.initialCongestionWindow
	b.pacingRate = BandwidthFromDelta(b.initialCongestionWindow, 150*time.Millisecond)
	b.MarkDatagramPath(false)
	return b
}

func TestSteadyRelayRechecksSlowFirstTrain(t *testing.T) {
	b := relayStartup()
	original, pace := b.initialCongestionWindow, b.pacingRate
	// Simulate a scheduling delay inside the first set of replies.
	for _, sample := range []struct {
		rate int64
		want congestion.ByteCount
	}{
		{550000, 82500}, {500000, 82500}, {550000, 82500},
		{750000, 112500}, {8000000, 2 * original}, {1 << 40, 2 * original},
	} {
		b.ObserveDatagramRate(sample.rate)
		b.sizeDatagramFlight()
		if b.initialCongestionWindow != sample.want || b.congestionWindow != sample.want ||
			b.pacingRate != BandwidthFromDelta(sample.want, 150*time.Millisecond) ||
			b.startupSized != (sample.want == 2*original) {
			t.Fatalf("sample %d yielded %d bytes at %d", sample.rate, b.congestionWindow, b.pacingRate)
		}
	}
	if b.pacingRate != 2*pace || b.guard.relayLimit != 2*original || b.bandwidthEstimate() != 0 {
		t.Fatal("relay compounded its budget or promoted demand to capacity")
	}
	// The original pace may be set lower than a flight per RTT. A
	// sequence of demand reports can't repeatedly double a low pace.
	b = relayStartup()
	b.pacingRate = pace / 4
	b.congestionWindow = 4 * original
	for _, rate := range []int64{550000, 750000, 8000000} {
		b.ObserveDatagramRate(rate)
		b.sizeDatagramFlight()
	}
	if b.pacingRate != pace/2 || b.congestionWindow != 4*original {
		t.Fatal("failed to preserve pacing ceiling or ACK-driven growth")
	}
}

func TestSteadyRelayDemandBoundaries(t *testing.T) {
	for name, change := range map[string]func(*bbrSender){
		"late":  func(b *bbrSender) { b.roundTripCount++ },
		"loss":  func(b *bbrSender) { b.resumeSustainedAt = b.roundTripCount + 4 },
		"queue": func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{smooth: 190 * time.Millisecond}) },
	} {
		t.Run(name, func(t *testing.T) {
			b := relayStartup()
			b.ObserveDatagramRate(550000)
			b.sizeDatagramFlight()
			change(b)
			b.ObserveDatagramRate(8000000)
			b.sizeDatagramFlight()
			if b.congestionWindow != 82500 || !b.startupSized {
				t.Fatal("unsafe top-up")
			}
		})
	}
	for name, change := range map[string]func(*bbrSender){
		"D":      func(b *bbrSender) { b.guard = nil },
		"E":      func(b *bbrSender) { b.GuardStartup(nil) },
		"client": func(b *bbrSender) { b.MarkDatagramPath(true) },
	} {
		t.Run(name, func(t *testing.T) {
			b := relayStartup()
			change(b)
			for _, rate := range []int64{550000, 8000000} {
				b.ObserveDatagramRate(rate)
				b.sizeDatagramFlight()
			}
			if b.congestionWindow != 82500 || !b.startupSized {
				t.Fatal("changed one-shot sizing")
			}
		})
	}
}

func TestSteadyQueueDrainBoundaries(t *testing.T) {
	b := steadySender(nil)
	deep := b.minRtt + b.minRtt/8
	end := b.minRttTimestamp.Add(minRttExpiry)
	test := func(rtt, untilExpiry time.Duration, want Bandwidth) {
		t.Helper()
		b.SetRTTStatsProvider(pathRTT{smooth: rtt})
		b.pacingRate = b.bandwidthEstimate()
		b.prepareSteadyProbe(end.Add(-untilExpiry))
		if b.pacingRate != want {
			t.Fatalf("rtt=%v remaining=%v got=%d want=%d", rtt, untilExpiry, b.pacingRate, want)
		}
	}
	b.bytesInFlight = b.getTargetCongestionWindow(1.05)
	test(deep+1, time.Second, 40000000)
	b.bytesInFlight++
	test(deep, time.Second, 40000000)
	test(deep+1, time.Second, 37200000)
	test(deep+1, 4*b.minRtt+1, 37200000)
	test(deep+1, 4*b.minRtt, 29600000)
	// An ACK that brings flight back to the target lifts the extra cap.
	b.bytesInFlight--
	test(deep+1, 4*b.minRtt, 40000000)
	test(deep+1, 2*b.minRtt, 34400000)
	b.bytesInFlight++
	b.numLossEventsInRound = 1
	test(deep+1, b.minRtt, 40000000)
	b.numLossEventsInRound = 0
	b.resumeSustainedAt = b.roundTripCount + 1
	test(deep+1, b.minRtt, 40000000)
	b.roundTripCount++
	test(deep+1, b.minRtt, 29600000)
	b.MarkDatagramPath(true)
	test(deep+1, b.minRtt, 40000000)
}

func TestSteadyProbeFallbacks(t *testing.T) {
	for name, change := range map[string]func(*bbrSender){
		"E":            func(b *bbrSender) { b.GuardStartup(nil) },
		"standard":     func(b *bbrSender) { b.applyProfile(ProfileStandard) },
		"short":        func(b *bbrSender) { b.minRtt = 79 * time.Millisecond },
		"warming":      func(b *bbrSender) { b.roundTripCount = 7 },
		"little data":  func(b *bbrSender) { b.sampler.totalBytesAcked-- },
		"small flight": func(b *bbrSender) { b.bytesInFlight = 4 * b.minCongestionWindow },
		"loss":         func(b *bbrSender) { b.numLossEventsInRound = 1 },
		"recovery":     func(b *bbrSender) { b.recoveryState = bbrRecoveryStateGrowth },
		"cooldown":     func(b *bbrSender) { b.resumeSustainedAt = b.roundTripCount + 1 },
		"drain":        func(b *bbrSender) { b.mode = bbrModeDrain },
		"startup":      func(b *bbrSender) { b.isAtFullBandwidth = false },
		"idle":         func(b *bbrSender) { b.exitingQuiescence = true },
		"shared":       func(b *bbrSender) { b.MarkDatagramPath(false) },
	} {
		t.Run(name, func(t *testing.T) {
			b := steadySender(nil)
			change(b)
			b.pacingRate = b.bandwidthEstimate()
			b.prepareSteadyProbe(b.minRttTimestamp.Add(minRttExpiry))
			if b.pacingRate != b.bandwidthEstimate() || b.sustainedProbeWindow() != 0 {
				t.Fatal("relaxed an ineligible flow")
			}
		})
	}
	b := steadySender(nil)
	b.SetRTTStatsProvider(pathRTT{smooth: 190 * time.Millisecond})
	if b.sustainedProbeWindow() != 0 {
		t.Fatal("standing queue must drain deeply")
	}
}

func TestSteadyProbeBounds(t *testing.T) {
	b := steadySender(nil)
	if w := b.sustainedProbeWindow(); w != 637500 {
		t.Fatal("expected 85% of measured BDP", w)
	}
	b.SetRTTStatsProvider(pathRTT{smooth: 173 * time.Millisecond})
	if w := b.sustainedProbeWindow(); w != 487500 {
		t.Fatal("shallow queue did not reduce flight", w)
	}
	b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt})
	b.bytesInFlight = 300000
	if w := b.sustainedProbeWindow(); w != 294000 {
		t.Fatal("probe increased flight", w)
	}
	b.congestionWindow = 200000
	if w := b.sustainedProbeWindow(); w != 100000 {
		t.Fatal("more than half cwnd", w)
	}
	b.maxBandwidth.Update(BandwidthFromDelta(10000000, b.minRtt), 2)
	b.congestionWindow, b.bytesInFlight = 20000000, 10000000
	if w := b.sustainedProbeWindow(); w != 4<<20 {
		t.Fatal("budget above memory cap", w)
	}
}

func TestSteadyProbeTimingAndLoss(t *testing.T) {
	for _, abort := range []bool{false, true} {
		count := 0
		b := steadySender(func() { count++ })
		end := b.minRttTimestamp.Add(minRttExpiry)
		if b.maybeUpdateMinRtt(end, b.minRtt, 0) {
			t.Fatal("early expiry")
		}
		begin := end.Add(time.Millisecond)
		if !b.maybeUpdateMinRtt(begin, 180*time.Millisecond, 0) || b.probeWindow != 637500 {
			t.Fatal("probe used new RTT")
		}
		b.maybeEnterOrExitProbeRtt(begin, true, true)
		if b.mode != bbrModeProbeRtt || count != 1 || !b.exitProbeRttAt.IsZero() {
			t.Fatal("timer started before drain")
		}
		b.bytesInFlight = b.probeWindow - 1
		b.maybeEnterOrExitProbeRtt(begin.Add(time.Millisecond), true, false)
		if abort {
			b.numLossEventsInRound++
			b.bytesLostInRound = b.bytesInFlight/50 + 1
			b.maybeEnterOrExitProbeRtt(begin.Add(2*time.Millisecond), false, false)
			if b.GetCongestionWindow() != b.minCongestionWindow || !b.exitProbeRttAt.IsZero() {
				t.Fatal("failed to revert on loss")
			}
			b.bytesInFlight = 0
			b.maybeEnterOrExitProbeRtt(begin.Add(3*time.Millisecond), false, false)
		}
		stop := b.exitProbeRttAt
		if stop.IsZero() {
			t.Fatal("missing timer")
		}
		b.maybeEnterOrExitProbeRtt(stop, false, false)
		if b.mode != bbrModeProbeRtt {
			t.Fatal("no round elapsed")
		}
		b.maybeEnterOrExitProbeRtt(stop.Add(time.Millisecond), true, false)
		if b.mode != bbrModeProbeBw || b.probeWindow != 0 || count != 1 {
			t.Fatal("did not leave probe cleanly")
		}
	}
}

func TestSteadyGainAndUDPSeparation(t *testing.T) {
	b := steadySender(func() { t.Error("UDP counted as a streaming probe") })
	for i, g := range pacingGain {
		b.cycleCurrentOffset = i
		if b.cycleGain() != 1+(g-1)/2 {
			t.Fatal("unexpected long flow gain")
		}
	}
	b.MarkDatagramPath(true)
	for i, g := range pacingGain {
		b.cycleCurrentOffset = i
		if b.cycleGain() != g {
			t.Fatal("changed UDP gain")
		}
	}
	b.datagramRounds = 3
	b.probeWindow = b.sustainedProbeWindow()
	if b.probeWindow != 675000 {
		t.Fatal("lost the active UDP probe budget", b.probeWindow)
	}
	b.maybeEnterOrExitProbeRtt(monotime.Now(), true, true)
}
