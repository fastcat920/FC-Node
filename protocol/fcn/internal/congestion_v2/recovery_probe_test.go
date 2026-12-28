package congestion

import (
	"testing"
	"time"
)

func TestRecoveryProbeLimits(t *testing.T) {
	for name, change := range map[string]func(*bbrSender){
		"stream recovery": func(b *bbrSender) { b.recoveryState = bbrRecoveryStateGrowth; b.recoveryWindow = 600000 },
		"small loss":      func(b *bbrSender) { b.numLossEventsInRound = 1; b.bytesLostInRound = 1200 },
		"cooldown":        func(b *bbrSender) { b.resumeSustainedAt = b.roundTripCount + 2 },
	} {
		t.Run(name, func(t *testing.T) {
			probes := 0
			b := steadySender(func() { probes++ })
			change(b)
			stamp := b.minRttTimestamp
			begin := stamp.Add(minRttExpiry + 1)
			if !b.maybeUpdateMinRtt(begin, 180*time.Millisecond, 0) || b.probeWindow != 465000 {
				t.Fatal("wrong pre-probe budget", b.probeWindow)
			}
			b.maybeEnterOrExitProbeRtt(begin, true, true)
			if probes != 1 || b.GetCongestionWindow() != 465000 || b.mode != bbrModeProbeRtt || !b.exitProbeRttAt.IsZero() {
				t.Fatal("early drain timer or missed probe")
			}
			b.bytesInFlight = 460000
			b.maybeEnterOrExitProbeRtt(begin.Add(time.Millisecond), false, false)
			stop := b.exitProbeRttAt
			if stop.IsZero() {
				t.Fatal("no measurement timer")
			}
			b.maybeEnterOrExitProbeRtt(stop, false, false)
			if b.mode != bbrModeProbeRtt || b.GetCongestionWindow() != 465000 {
				t.Fatal("budget compounded during drain")
			}
			b.maybeEnterOrExitProbeRtt(stop.Add(1), true, false)
			if b.mode != bbrModeProbeBw || b.guard.streamLimit != 0 || b.guard.probeMin != 0 || probes != 1 {
				t.Fatal("probe state not cleared")
			}
		})
	}
}

func TestLossDuringStreamMeasurement(t *testing.T) {
	b := steadySender(nil)
	now := b.minRttTimestamp.Add(minRttExpiry + 1)
	b.maybeUpdateMinRtt(now, b.minRtt, 0)
	b.maybeEnterOrExitProbeRtt(now, false, true)
	b.bytesInFlight = 600000
	b.maybeEnterOrExitProbeRtt(now.Add(1), false, false)
	if b.probeWindow != 637500 || b.exitProbeRttAt.IsZero() {
		t.Fatal("expected normal window")
	}
	b.recoveryState = bbrRecoveryStateConservation
	b.recoveryWindow = 410000
	b.numLossEventsInRound = 1
	b.bytesLostInRound = 1200
	b.maybeEnterOrExitProbeRtt(now.Add(2), false, false)
	if b.probeWindow != 465000 || b.GetCongestionWindow() != 410000 || !b.exitProbeRttAt.IsZero() {
		t.Fatal("violated recovery bound")
	}
	b.recoveryWindow = 0
	if b.GetCongestionWindow() != b.minCongestionWindow {
		t.Fatal("missing recovery floor")
	}
	b.recoveryWindow = 470000
	b.bytesInFlight = 450000
	b.maybeEnterOrExitProbeRtt(now.Add(3), false, false)
	if b.exitProbeRttAt.IsZero() {
		t.Fatal("measurement did not restart")
	}
	b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + b.minRtt/8 + 1})
	b.maybeEnterOrExitProbeRtt(now.Add(4), false, false)
	if b.GetCongestionWindow() != b.minCongestionWindow || !b.exitProbeRttAt.IsZero() {
		t.Fatal("growing queue didn't trigger deep probe")
	}
	b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt})
	b.maybeEnterOrExitProbeRtt(now.Add(5), false, false)
	if b.GetCongestionWindow() != b.minCongestionWindow {
		t.Fatal("budget restored too early")
	}
}

func TestLossBudgetScope(t *testing.T) {
	for name, change := range map[string]func(*bbrSender){
		"D":             func(b *bbrSender) { b.guard = nil },
		"E":             func(b *bbrSender) { b.GuardStartup(nil) },
		"short":         func(b *bbrSender) { b.minRtt = 79 * time.Millisecond; b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt}) },
		"shared":        func(b *bbrSender) { b.MarkDatagramPath(true) },
		"quiescent":     func(b *bbrSender) { b.exitingQuiescence = true },
		"overfilled":    func(b *bbrSender) { b.bytesInFlight = b.getTargetCongestionWindow(1.125) + 1 },
		"rising":        func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + b.minRtt/8 + 1}) },
		"large loss":    func(b *bbrSender) { b.bytesLostInRound = b.bytesInFlight/50 + 1 },
		"many losses":   func(b *bbrSender) { b.numLossEventsInRound = defaultStartupFullLossCount },
		"too small":     func(b *bbrSender) { b.bytesInFlight = 4 * b.minCongestionWindow },
		"startup":       func(b *bbrSender) { b.mode = bbrModeStartup },
		"too few acked": func(b *bbrSender) { b.sampler.totalBytesAcked-- },
	} {
		t.Run(name, func(t *testing.T) {
			b := steadySender(nil)
			b.numLossEventsInRound = 1
			change(b)
			b.beginProbeWindow()
			if b.probeWindow != 0 {
				t.Fatal("relaxed an ineligible probe", b.probeWindow)
			}
		})
	}
	b := steadySender(nil)
	b.numLossEventsInRound = 1
	b.bytesInFlight = 400000
	b.beginProbeWindow()
	if b.probeWindow != 320000 {
		t.Fatal("retained more than 80% of flight")
	}
	b.congestionWindow = 400000
	b.beginProbeWindow()
	if b.probeWindow != 200000 {
		t.Fatal("retained more than half cwnd")
	}
	b.bytesInFlight = 10000000
	b.congestionWindow = 20000000
	b.maxBandwidth.Update(BandwidthFromDelta(b.bytesInFlight, b.minRtt), 2)
	b.beginProbeWindow()
	if b.probeWindow != 1<<20 {
		t.Fatal("unbounded window")
	}
}
