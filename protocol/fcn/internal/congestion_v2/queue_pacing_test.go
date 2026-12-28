package congestion

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

func pressureSender(backlog func()) *bbrSender {
	b := steadySender(nil)
	b.EnableAdaptiveFlow(nil, nil, nil)
	b.EnableQueuePacing(backlog, nil)
	b.MarkDatagramPath(true)
	b.ObserveDatagramRate(6000000)
	b.observeDatagramRound()
	return b
}

func TestQueuePacingRequiresExplicitSelection(t *testing.T) {
	b := steadySender(nil)
	b.EnableQueuePacing(nil, nil)
	b.ObserveDatagramBacklog()
	b.ObservePendingReplies()
	if b.guard.adaptive != nil {
		t.Fatal("F acquired G or H state")
	}
	b.EnableAdaptiveFlow(nil, nil, nil)
	b.ObserveDatagramBacklog()
	b.ObservePendingReplies()
	if b.guard.adaptive.queue != nil {
		t.Fatal("G acquired H state")
	}
}

func TestQueuePressureClockAndGuards(t *testing.T) {
	reports := 0
	b := pressureSender(func() { reports++ })
	h := b.guard.adaptive.queue
	now := monotime.Now()
	h.lastWait.Store(int64(now))
	window, rate, estimate := b.GetCongestionWindow(), b.pacingRate, b.bandwidthEstimate()
	h.update(b, now.Add(-1))
	if !b.pacer.assistUntil.IsZero() {
		t.Fatal("future signal")
	}
	h.update(b, now)
	h.update(b, now.Add(pressureLifetime-1))
	if b.pacer.assistUntil.IsZero() || reports != 1 || b.GetCongestionWindow() != window || b.pacingRate != rate || b.bandwidthEstimate() != estimate {
		t.Fatal("confirmation changed the window or bandwidth model", reports)
	}
	h.update(b, now.Add(pressureLifetime))
	if !b.pacer.assistUntil.IsZero() {
		t.Fatal("stale backlog")
	}
	for name, change := range map[string]func(*bbrSender){
		"loss":         func(b *bbrSender) { b.numLossEventsInRound = 1 },
		"recovering":   func(b *bbrSender) { b.recoveryState = bbrRecoveryStateGrowth },
		"cooldown":     func(b *bbrSender) { b.resumeSustainedAt = b.roundTripCount + 1 },
		"pause":        func(b *bbrSender) { b.exitingQuiescence = true },
		"no-datagrams": func(b *bbrSender) { b.observeDatagramRound() },
		"no-demand":    func(b *bbrSender) { b.datagramRole.Store(0) },
		"short":        func(b *bbrSender) { b.minRtt = 60 * time.Millisecond },
		"queue":        func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + 5*time.Millisecond}) },
		"default":      func(b *bbrSender) { b.profile = ProfileStandard },
		"review":       func(b *bbrSender) { b.guard.review.rate = 1 },
		"probe":        func(b *bbrSender) { b.mode = bbrModeProbeRtt },
		"drain":        func(b *bbrSender) { b.mode = bbrModeDrain },
		"no-acks":      func(b *bbrSender) { b.sampler.totalBytesAcked = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			b := pressureSender(nil)
			h := b.guard.adaptive.queue
			h.lastWait.Store(int64(now))
			h.update(b, now)
			change(b)
			h.update(b, now.Add(time.Millisecond))
			if !b.pacer.assistUntil.IsZero() {
				t.Fatal("should have stopped immediately")
			}
		})
	}
}

func TestQueuePressureStartupBound(t *testing.T) {
	for _, init := range []bool{true, false} {
		b := pressureSender(nil)
		b.MarkDatagramPath(init)
		b.mode = bbrModeStartup
		b.isAtFullBandwidth = false
		b.roundTripCount = 3
		b.congestionWindow = 3 * b.initialCongestionWindow
		b.pacingRate = 800000
		b.guard.adaptive.coldLimit = 100000
		b.guard.relayRate = 8000000
		h := b.guard.adaptive.queue
		now := monotime.Now()
		h.lastWait.Store(int64(now))
		b.pacer.lastSentTime = now
		window := b.congestionWindow
		b.sampler.totalBytesAcked = b.initialCongestionWindow/4 - 1
		h.update(b, now)
		if b.pacer.rampRate != 0 {
			t.Fatal("unconfirmed ramp")
		}
		b.sampler.totalBytesAcked++
		h.update(b, now)
		want := congestion.ByteCount(1536000)
		if init {
			want = 1024000
		}
		if rate, extra := b.pacer.rateAt(now.Add(time.Millisecond)); rate != want || extra ||
			b.congestionWindow != window || b.pacingRate != 800000 {
			t.Fatal("wrong clock or window", init, rate, window)
		}
		if rate, _ := b.pacer.rateAt(now.Add(4 * time.Millisecond)); rate != 100000 {
			t.Fatal("banked startup assist", rate)
		}
		b.pacer.lastSentTime = now.Add(pressureLifetime)
		if rate, _ := b.pacer.rateAt(b.pacer.lastSentTime); rate != 100000 {
			t.Fatal("expired startup assist", rate)
		}
		b.guard.relayRate = 300000
		h.update(b, now)
		if b.pacer.rampRate != 300000 {
			t.Fatal("ignored measured demand")
		}
		b.ObserveDatagramRate(1200000)
		h.update(b, now)
		expected := congestion.ByteCount(1200000)
		if init {
			expected = 300000 // Never accelerate the source on a later train.
		}
		if b.pacer.rampRate != expected || b.guard.relayRate != 300000 {
			t.Fatal("wrong role or changed initial demand", init, b.pacer.rampRate)
		}
		b.ObserveDatagramRate(100000000)
		h.update(b, now)
		if !init && b.pacer.rampRate != want {
			t.Fatal("oversized relay assist")
		}
		b.observeDatagramRound()
		h.update(b, now)
		if b.pacer.rampRate != 300000 {
			t.Fatal("kept previous round's demand")
		}
		for _, round := range []roundTripCount{2, 7} {
			b.roundTripCount = round
			h.update(b, now)
			if b.pacer.rampRate != 0 {
				t.Fatal("outside ramp", round)
			}
		}
		b.roundTripCount = 5
		b.resumeSustainedAt = 4
		h.update(b, now)
		if b.pacer.rampRate != 0 {
			t.Fatal("resumed startup after loss")
		}
	}
}

func TestQueueStreamStartupPacing(t *testing.T) {
	stream := func() *bbrSender {
		b := steadySender(nil)
		b.EnableAdaptiveFlow(nil, nil, nil)
		b.EnableQueuePacing(nil, nil)
		b.mode, b.isAtFullBandwidth, b.roundTripCount = bbrModeStartup, false, 3
		b.pacingRate = 160000000 // 20 MB/s requested, 5 MB/s delivered
		return b
	}
	b := stream()
	bdp := b.getTargetCongestionWindow(1)
	b.bytesInFlight = bdp + bdp/2
	if b.bandwidthForPacer() != 10000000 {
		t.Fatal("expected two flights per RTT")
	}
	b.bytesInFlight++
	if b.bandwidthForPacer() != 7500000 || b.coldPacing(3000000) != 3000000 {
		t.Fatal("did not respect the tighter ceiling")
	}
	b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + 6*time.Millisecond})
	if b.bandwidthForPacer() != 5000000 || b.pacingRate != 160000000 || b.congestionWindow != 1500000 {
		t.Fatal("overrode G's measured-queue cap or changed the model")
	}
	for name, change := range map[string]func(*bbrSender){
		"G":         func(b *bbrSender) { b.guard.adaptive.queue = nil },
		"early":     func(b *bbrSender) { b.roundTripCount = 2 },
		"idle":      func(b *bbrSender) { b.exitingQuiescence = true },
		"small-bdp": func(b *bbrSender) { b.initialCongestionWindow = bdp/4 + 1 },
		"near":      func(b *bbrSender) { b.minRtt = 80*time.Millisecond - 1 },
		"far":       func(b *bbrSender) { b.minRtt = 500*time.Millisecond + 1 },
		"steady":    func(b *bbrSender) { b.mode = bbrModeProbeBw },
		"datagrams": func(b *bbrSender) { b.MarkDatagramPath(true) },
		"relay":     func(b *bbrSender) { b.MarkDatagramPath(false) },
	} {
		t.Run(name, func(t *testing.T) {
			b := stream()
			change(b)
			if b.coldPacing(20000000) != 20000000 {
				t.Fatal("unexpected stream cap")
			}
		})
	}
}

func TestQueuePacingCapsOnlyFirstLoadedGap(t *testing.T) {
	newGap := func() *bbrSender {
		b := pressureSender(nil)
		b.mode = bbrModeStartup
		b.isAtFullBandwidth = false
		b.roundTripCount = 5
		b.congestionWindow = 3 * b.initialCongestionWindow
		b.guard.adaptive.coldLimit = 100000
		b.guard.relayRate = 8000000
		h := b.guard.adaptive.queue
		now := monotime.Now()
		h.lastWait.Store(int64(now))
		h.update(b, now)
		b.roundTripCount++
		b.observeDatagramRound()
		b.bytesInFlight = 900000
		b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + 9*time.Millisecond})
		h.update(b, now.Add(b.minRtt))
		return b
	}
	b := newGap()
	if b.coldPacing(11000000) != 5000000 || b.coldPacing(3000000) != 3000000 ||
		!b.pacer.assistUntil.IsZero() || b.pacer.rampRate != 0 {
		t.Fatal("gap should retain a ceiling only")
	}
	for name, change := range map[string]func(*bbrSender){
		"second-gap": func(b *bbrSender) { b.roundTripCount++ },
		"no-stalls":  func(b *bbrSender) { b.guard.adaptive.queue.seen = 0 },
		"no-sample":  func(b *bbrSender) { b.guard.adaptive.queue.trainRound = 0 },
		"empty":      func(b *bbrSender) { b.bytesInFlight = b.getTargetCongestionWindow(1.08) },
		"rtt":        func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + 5*time.Millisecond}) },
		"relay":      func(b *bbrSender) { b.MarkDatagramPath(false) },
		"steady":     func(b *bbrSender) { b.mode = bbrModeProbeBw },
		"active":     func(b *bbrSender) { b.datagramRounds = 1 },
		"idle": func(b *bbrSender) {
			b.exitingQuiescence = true
			b.guard.adaptive.queue.update(b, monotime.Now())
			b.exitingQuiescence = false
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := newGap()
			change(b)
			if b.coldPacing(11000000) != 11000000 {
				t.Fatal("stale limit")
			}
		})
	}
}

func TestRelayQueueGainIsTemporaryAndBounded(t *testing.T) {
	relay := func() *bbrSender {
		b := pressureSender(nil)
		b.MarkDatagramPath(false)
		b.mode, b.isAtFullBandwidth = bbrModeStartup, false
		b.roundTripCount, b.datagramRounds = 9, 3
		b.minRtt = 250 * time.Millisecond
		b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt})
		b.pacingRate = 160000000 // 20 MB/s requested, 5 MB/s delivered
		return b
	}
	synctest.Test(t, func(t *testing.T) {
		b := relay()
		b.ObserveDatagramBacklog()
		if got := b.bandwidthForPacer(); got != 6000000 {
			t.Fatal("send delay alone relaxed the reply ceiling", got)
		}
		b.ObservePendingReplies()
		if got := b.bandwidthForPacer(); got != 6600000 {
			t.Fatal("expected at most 80ms of extra delivery per RTT", got)
		}
		b.pacingRate = 24000000
		if got := b.bandwidthForPacer(); got != 3000000 {
			t.Fatal("overrode BBR pacing limit", got)
		}
		b.pacingRate = 160000000
		b.MarkDatagramPath(true)
		b.guard.adaptive.coldLimit = 0
		if got := b.bandwidthForPacer(); got != 6000000 {
			t.Fatal("relaxed the source ceiling", got)
		}
		b.MarkDatagramPath(false)
		time.Sleep(pressureLifetime)
		if got := b.bandwidthForPacer(); got != 6000000 {
			t.Fatal("kept the temporary ceiling after the signal expired", got)
		}
	})
	for name, change := range map[string]func(*bbrSender){
		"early":      func(b *bbrSender) { b.datagramRounds = 1 },
		"near":       func(b *bbrSender) { b.minRtt = 79 * time.Millisecond },
		"far":        func(b *bbrSender) { b.minRtt = 501 * time.Millisecond },
		"queue":      func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + 4*time.Millisecond + 1}) },
		"flight":     func(b *bbrSender) { b.bytesInFlight = b.getTargetCongestionWindow(1.35) + 1 },
		"loss":       func(b *bbrSender) { b.numLossEventsInRound = 1 },
		"recovering": func(b *bbrSender) { b.recoveryState = bbrRecoveryStateGrowth },
		"after-loss": func(b *bbrSender) { b.resumeSustainedAt = 1 },
		"idle":       func(b *bbrSender) { b.exitingQuiescence = true },
		"review":     func(b *bbrSender) { b.guard.review.rate = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			b := relay()
			h := b.guard.adaptive.queue
			now := monotime.Now()
			h.lastQueued.Store(int64(now))
			if h.relayGain(b, 1.2, now.Add(-1)) != 1.2 || h.relayGain(b, 1.2, now.Add(pressureLifetime-1)) != 1.32 {
				t.Fatal("unexpected signal lifetime")
			}
			change(b)
			if h.relayGain(b, 1.2, now) != 1.2 {
				t.Fatal("missed relay guard")
			}
		})
	}
}

func TestQueuePressureWriters(t *testing.T) {
	b := pressureSender(nil)
	h := b.guard.adaptive.queue
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				b.ObserveDatagramBacklog()
				b.ObservePendingReplies()
			}
		}()
	}
	for range 2000 {
		h.update(b, monotime.Now())
		h.relayGain(b, 1.2, monotime.Now())
	}
	wg.Wait()
	if h.lastWait.Load() == 0 || h.lastQueued.Load() == 0 {
		t.Fatal("missing signal")
	}
}

func TestQueuePressurePacerPreservesRateAndClearsIdleCredit(t *testing.T) {
	now := monotime.Now()
	rate := congestion.ByteCount(10000000)
	p := NewPacer(func() congestion.ByteCount { return rate })
	p.SetMaxDatagramSize(1200)
	p.smoothDatagrams = true
	p.lastSentTime = now
	p.budgetAtLastSent = 0
	p.assistUntil = now.Add(pressureLifetime)
	if p.Budget(now.Add(time.Millisecond)) != 10000 || p.Budget(now.Add(2*time.Millisecond)) != 17500 ||
		p.Budget(now.Add(4*time.Millisecond)) != 12500 {
		t.Fatal("unexpected refill or idle accumulation")
	}
	rate = 14000000
	if p.Budget(now.Add(2*time.Millisecond)) != 16*1200 {
		t.Fatal("unbounded burst")
	}
	rate = 30000000
	if p.Budget(now.Add(2*time.Millisecond)) != 37500 {
		t.Fatal("reduced existing high-rate bound")
	}
	p.assistUntil = 0
	rate = 10000000
	if p.Budget(now.Add(2*time.Millisecond)) != 12500 {
		t.Fatal("non-H sender changed")
	}
}

func TestQueueRecoveryCycles(t *testing.T) {
	reports := 0
	b := adaptiveDownload()
	b.EnableQueuePacing(nil, func() { reports++ })
	gain := func(offset int) float64 {
		b.cycleCurrentOffset = offset
		return b.cycleGain()
	}
	if gain(1) != 0.875 || gain(0) != 1.0625 || gain(1) != 0.9375 || gain(1) != 0.875 || reports != 1 {
		t.Fatal("must pair a single up and down step", reports)
	}
	if gain(0) != 1.0625 {
		t.Fatal("no second recovery probe")
	}
	b.bytesLostInRound = b.bytesInFlight/50 + 1
	if gain(1) != 0.875 || gain(0) != 1.125 {
		t.Fatal("heavy loss")
	}
	b.bytesLostInRound = 0
	b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + b.minRtt/10 + 1})
	if gain(0) != 1.125 {
		t.Fatal("queued path")
	}
	b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt})
	b.MarkDatagramPath(true)
	if gain(0) != 1.25 {
		t.Fatal("mixed connection without an active train")
	}
	b.datagramRounds = 3
	if gain(0) != 1.0625 || gain(1) != 0.9375 {
		t.Fatal("active UDP recovery")
	}
	b.recoveryState = bbrRecoveryStateNotInRecovery
	b.resumeSustainedAt = b.roundTripCount
	if gain(0) != 1.25 || gain(1) != 0.75 {
		t.Fatal("normal cycle did not return")
	}
}

func TestQueueGradedProbe(t *testing.T) {
	prev := congestion.ByteCount(800000)
	for lost := congestion.ByteCount(0); lost <= 20000; lost += 100 {
		got := gradedProbeLimit(1000000, 1000000, lost)
		if got > prev || got < 500000 || got != 800000-15*lost {
			t.Fatal("unbounded probe", lost, got)
		}
		prev = got
	}
	if gradedProbeLimit(1000000, 0, 0) != 0 || gradedProbeLimit(1000000, 1000000, 20001) != 0 {
		t.Fatal("unqualified loss")
	}
	b := adaptiveDownload()
	b.EnableQueuePacing(nil, nil)
	b.numLossEventsInRound = defaultStartupFullLossCount
	b.bytesLostInRound = 7500
	b.recoveryWindow = 290000
	b.beginProbeWindow()
	if b.probeWindow != 302250 {
		t.Fatal("expected 65% of pre-drain budget", b.probeWindow)
	}
	now := monotime.Now()
	b.maybeEnterOrExitProbeRtt(now, false, true)
	if b.GetCongestionWindow() != 290000 {
		t.Fatal("bypassed recovery window")
	}
	b.recoveryWindow = 410000
	b.bytesInFlight = 300000
	b.bytesLostInRound = 15000
	b.maybeEnterOrExitProbeRtt(now.Add(1), false, false)
	if b.GetCongestionWindow() != 232500 {
		t.Fatal("wrong 2% budget", b.GetCongestionWindow())
	}
	b.bytesLostInRound = 0
	b.maybeEnterOrExitProbeRtt(now.Add(2), false, false)
	if b.GetCongestionWindow() != 232500 {
		t.Fatal("probe budget grew after loss")
	}
	b.bytesLostInRound = 15001
	b.maybeEnterOrExitProbeRtt(now.Add(3), false, false)
	if b.GetCongestionWindow() != b.minCongestionWindow {
		t.Fatal("ignored heavy loss")
	}
}

// Exercise QUIC's actual sending/ACK order. The RTT probe check clears
// the base controller's quiescence flag before the pacing hook runs.
func TestQueuePacingClearsFlightBeforeFirstAck(t *testing.T) {
	b := pressureSender(nil)
	h := b.guard.adaptive.queue
	now := monotime.Now()
	h.lastWait.Store(int64(now))
	h.lastQueued.Store(int64(now))
	h.update(b, now)
	h.trainRound, h.paired = b.roundTripCount, true
	if b.pacer.assistUntil.IsZero() {
		t.Fatal("fixture has no pressure")
	}
	b.OnPacketSent(now.Add(time.Millisecond), 0, 1, 1200, true)
	if !b.pacer.assistUntil.IsZero() || b.pacer.rampRate != 0 || h.trainRound != 0 ||
		h.seen != 0 || h.paired || h.lastWait.Load() != 0 || h.lastQueued.Load() != 0 {
		t.Error("an empty flight retained send pressure or gain pairing")
	}
	// A fresh report can arrive as the first ACK is being processed.
	ack := now.Add(151 * time.Millisecond)
	h.lastWait.Store(int64(ack - 1))
	b.ObserveDatagramRate(6000000)
	b.OnCongestionEventEx(1200, ack, []congestion.AckedPacketInfo{{PacketNumber: 1, BytesAcked: 1200}}, nil)
	if !b.pacer.assistUntil.IsZero() || b.pacer.rampRate != 0 || h.seen != 0 {
		t.Fatal("first ACK after idle should re-establish feedback before assistance")
	}
	b.OnPacketSent(ack.Add(time.Millisecond), 1200, 2, 1200, true)
	ack = ack.Add(151 * time.Millisecond)
	b.ObserveDatagramRate(6000000)
	h.lastWait.Store(int64(ack - 1))
	b.OnCongestionEventEx(2400, ack, []congestion.AckedPacketInfo{{PacketNumber: 2, BytesAcked: 1200}}, nil)
	if b.pacer.assistUntil.IsZero() || h.seen == 0 {
		t.Fatal("qualified nonempty flight was not allowed to resume")
	}
}

func TestQueueHeavyLossSpansFeedbackRounds(t *testing.T) {
	b := adaptiveDownload()
	b.EnableQueuePacing(nil, nil)
	h := b.guard.adaptive.queue
	// Advance real feedback rounds with a known amount already accounted
	// by the sampler. The final ACK adds 1200 to the delivered total.
	now := monotime.Now()
	pn := congestion.PacketNumber(0)
	finish := func(delivered, lost congestion.ByteCount) {
		t.Helper()
		pn++
		b.OnPacketSent(now, 750000, pn, 1200, true)
		b.sampler.totalBytesAcked += delivered - 1200
		b.bytesLostInRound = lost
		now = now.Add(150 * time.Millisecond)
		b.OnCongestionEventEx(751200, now, []congestion.AckedPacketInfo{{PacketNumber: pn, BytesAcked: 1200}}, nil)
		if b.bytesLostInRound != 0 {
			t.Fatal("round did not close")
		}
	}
	finish(1200, 0)
	finish(980000, 20000)
	if h.heavy {
		t.Fatal("2% of the completed flight is still eligible")
	}
	finish(980000, 20001)
	if !h.heavy {
		t.Fatal("loss was forgotten at the round boundary")
	}
	// Hold the last reliable decision across a tiny, app-limited sample.
	finish(1200, 0)
	if !h.heavy {
		t.Fatal("incomplete sample cleared a heavy round")
	}
	// Isolate the gain and probe decisions from the synthetic samples.
	probe := adaptiveDownload()
	probe.EnableQueuePacing(nil, nil)
	probe.guard.adaptive.queue = h
	probe.cycleCurrentOffset = 0
	if probe.cycleGain() != 1.125 {
		t.Fatal("relaxed gain immediately after heavy loss")
	}
	probe.numLossEventsInRound = defaultStartupFullLossCount
	probe.bytesLostInRound = 7500
	probe.beginProbeWindow()
	if probe.probeWindow != 232500 {
		t.Fatal("probe exceeded G allowance", probe.probeWindow)
	}
	finish(980000, 0)
	if h.heavy || probe.cycleGain() != 1.0625 {
		t.Fatal("clean round failed to restore light recovery")
	}
	finish(980000, 30000)
	b.OnPacketSent(now, 0, pn+1, 1200, true)
	if h.heavy || h.lastAcked != 0 {
		t.Fatal("idle connection inherited a loss sample")
	}
}
