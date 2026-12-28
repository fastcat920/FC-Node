package congestion

import (
	"sync"
	"testing"
	"time"

	"github.com/metacubex/quic-go/monotime"
)

type launchRTT struct {
	pathRTT
	latest time.Duration
}

func (r launchRTT) LatestRTT() time.Duration { return r.latest }

func launchSender(now monotime.Time, report func()) *bbrSender {
	b := steadySender(nil)
	b.EnableAdaptiveFlow(nil, nil, nil)
	b.EnableDatagramLaunch(report)
	b.MarkDatagramPath(true)
	b.ObserveDatagramRate(6000000)
	b.observeDatagramRound()
	b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt})
	b.guard.adaptive.launch.first.Store(int64(now.Add(-b.minRtt)))
	b.guard.adaptive.launch.last.Store(int64(now))
	b.guard.adaptive.coldLimit, b.guard.relayRate = 512000, 6000000
	b.mode, b.isAtFullBandwidth, b.roundTripCount = bbrModeStartup, false, 3
	b.congestionWindow = b.initialCongestionWindow * 3 / 2
	b.bytesInFlight = b.initialCongestionWindow
	b.sampler.totalBytesAcked = b.initialCongestionWindow / 2
	b.sampler.lastAckedPacketAckTime = now
	return b
}

func TestLaunchReplyGapWithholdsOnlyExtraPacing(t *testing.T) {
	now := monotime.Now()
	b := launchSender(now, nil)
	j := b.guard.adaptive.launch
	b.ObserveDatagramGap()
	stamp := monotime.Time(j.gap.Load())
	if stamp.IsZero() {
		t.Fatal("missing return-path signal")
	}
	j.gap.Store(int64(now.Add(-b.minRtt + time.Nanosecond)))
	if got := j.pace(b, 512000, now); got != 512000 || j.seen != 0 || b.InRecovery() {
		t.Fatal("unexpected extra rate or recovery on reorder", got)
	}
	j.gap.Store(int64(now.Add(-b.minRtt)))
	if j.pace(b, 512000, now) <= 512000 {
		t.Fatal("stale hole held acceleration")
	}
	b.MarkDatagramPath(false)
	j.gap.Store(0)
	b.ObserveDatagramGap()
	if j.gap.Load() != 0 || j.pace(b, 512000, now) <= 512000 {
		t.Fatal("gap changed relay pacing")
	}
	b.MarkDatagramPath(true)
	j.first.Store(int64(now.Add(-launchSpan)))
	b.ObserveDatagramGap()
	if j.gap.Load() != 0 {
		t.Fatal("recorded a gap after launch")
	}
}

func TestLaunchOnlyUsesEarnedWindow(t *testing.T) {
	now := monotime.Now()
	n := 0
	b := launchSender(now, func() { n++ })
	j := b.guard.adaptive.launch
	window, credit, rate, bandwidth := b.GetCongestionWindow(), b.pacer.budgetAtLastSent, b.pacingRate, b.bandwidthEstimate()
	if got := j.pace(b, 512000, now); got != 1024000 {
		t.Fatal("grew faster than newly acknowledged bytes", got)
	}
	b.sampler.totalBytesAcked = b.initialCongestionWindow
	for range 3 {
		if got := j.pace(b, 512000, now); got != 1536000 {
			t.Fatal("no bounded ACK-clocked ramp", got)
		}
	}
	if n != 1 || b.CanSend(window) || b.GetCongestionWindow() != window || b.pacer.budgetAtLastSent != credit || b.pacingRate != rate || b.bandwidthEstimate() != bandwidth {
		t.Fatal("modified congestion control or reported more than once")
	}
	b.roundTripCount++
	b.sampler.totalBytesAcked = 2 * b.initialCongestionWindow
	b.congestionWindow = 7 * b.initialCongestionWindow
	if j.pace(b, 512000, now) != 2048000 || n != 2 {
		t.Fatal("unbounded growth")
	}
	b.MarkDatagramPath(false)
	b.guard.relayRate = 800000
	b.ObserveDatagramRate(1000000)
	j.last.Store(int64(now))
	if j.pace(b, 512000, now) != 1000000 || j.pace(b, 3000000, now) != 3000000 {
		t.Fatal("relay demand or existing rate ignored")
	}
}

func TestRelayLaunchCanRecheckOneUnsettledEstimate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*bbrSender)
	}{
		{"clear", nil},
		{"late", func(b *bbrSender) { b.roundTripCount = 3 }},
		{"loss", func(b *bbrSender) { b.numLossEventsInRound = 1 }},
		{"no fresh train", func(b *bbrSender) {
			b.guard.adaptive.launch.last.Store(int64(monotime.Now().Add(-pressureLifetime)))
		}},
		{"queue", func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{smooth: 190 * time.Millisecond}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := relayStartup()
			b.EnableAdaptiveFlow(nil, nil, nil)
			train := b.EnableDatagramLaunch(nil)
			b.ObserveDatagramRate(4000000)
			train()
			b.SetRTTStatsProvider(pathRTT{smooth: 175 * time.Millisecond})
			window, rate := b.initialCongestionWindow, b.pacingRate
			b.sizeDatagramFlight()
			if b.startupSized || b.initialCongestionWindow != window || b.pacingRate != rate || b.guard.relayLimit != 0 {
				t.Fatal("unsettled relay sample changed flight")
			}
			b.ObserveDatagramRate(4000000)
			train()
			b.SetRTTStatsProvider(pathRTT{smooth: 152 * time.Millisecond})
			if tc.change != nil {
				tc.change(b)
			}
			b.sizeDatagramFlight()
			if !b.startupSized {
				t.Fatal("retry did not end")
			}
			if tc.change == nil {
				window *= 2
				rate *= 2
			}
			if b.initialCongestionWindow != window || b.congestionWindow != window || b.pacingRate != rate {
				t.Fatalf("unexpected retry: flight=%d, rate=%d", b.initialCongestionWindow, b.pacingRate)
			}
		})
	}
	for _, initiator := range []bool{false, true} {
		b := relayStartup()
		b.EnableAdaptiveFlow(nil, nil, nil)
		if initiator {
			b.EnableDatagramLaunch(nil)
			b.MarkDatagramPath(true)
		}
		b.SetRTTStatsProvider(pathRTT{smooth: 175 * time.Millisecond})
		b.ObserveDatagramRate(4000000)
		b.sizeDatagramFlight()
		if !b.startupSized || b.guard.relayLimit != 0 {
			t.Fatal("unexpected retry for I or initiator")
		}
	}
}

func TestLaunchSafetyAndExpiry(t *testing.T) {
	now := monotime.Now()
	for name, change := range map[string]func(*bbrSender){
		"stream":         func(b *bbrSender) { b.datagramRounds = 0 },
		"before ACKs":    func(b *bbrSender) { b.sampler.totalBytesAcked = b.initialCongestionWindow/16 - 1 },
		"thin":           func(b *bbrSender) { b.bytesInFlight = b.initialCongestionWindow/2 - 1 },
		"no train":       func(b *bbrSender) { b.guard.adaptive.coldLimit = 0 },
		"idle":           func(b *bbrSender) { b.exitingQuiescence = true },
		"miss":           func(b *bbrSender) { b.numLossEventsInRound = 1 },
		"prior loss":     func(b *bbrSender) { b.resumeSustainedAt = 2 },
		"review":         func(b *bbrSender) { b.guard.review.rate = 1 },
		"recovery":       func(b *bbrSender) { b.recoveryState = bbrRecoveryStateConservation },
		"stream profile": func(b *bbrSender) { b.profile = ProfileStandard },
		"steady":         func(b *bbrSender) { b.mode = bbrModeProbeBw },
		"short":          func(b *bbrSender) { b.minRtt = 79 * time.Millisecond },
		"late":           func(b *bbrSender) { b.roundTripCount = 7 },
		"queue": func(b *bbrSender) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt + 7*time.Millisecond}, b.minRtt})
		},
		"raw spike": func(b *bbrSender) {
			b.SetRTTStatsProvider(launchRTT{pathRTT{smooth: b.minRtt}, b.minRtt + 13*time.Millisecond})
		},
		"old ACK":   func(b *bbrSender) { b.sampler.lastAckedPacketAckTime = now.Add(-pressureLifetime) },
		"old train": func(b *bbrSender) { b.guard.adaptive.launch.last.Store(int64(now.Add(-pressureLifetime))) },
		"future":    func(b *bbrSender) { b.guard.adaptive.launch.last.Store(int64(now.Add(time.Millisecond))) },
		"past two seconds": func(b *bbrSender) {
			j := b.guard.adaptive.launch
			j.first.Store(int64(now.Add(-launchSpan)))
			j.train(now)
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := launchSender(now, func() { t.Fatal("reported unsafe assist") })
			change(b)
			if b.guard.adaptive.launch.pace(b, 512000, now) != 512000 {
				t.Fatal("unsafe launch")
			}
		})
	}
}

func TestLaunchOptInAndPublication(t *testing.T) {
	b := steadySender(nil)
	b.EnableDatagramLaunch(nil)
	if b.guard.adaptive != nil {
		t.Fatal("enabled on F")
	}
	b.EnableAdaptiveFlow(nil, nil, nil)
	if b.guard.adaptive.launch != nil {
		t.Fatal("enabled on G/I")
	}
	b.EnableQueuePacing(nil, nil)
	b.EnableDatagramLaunch(nil)
	if b.guard.adaptive.launch != nil {
		t.Fatal("enabled on H")
	}
	b = launchSender(monotime.Now(), nil)
	train := b.EnableDatagramLaunch(nil)
	b.ObserveDatagramRate(4000000)
	if b.guard.adaptive.launch.first.Load() != 0 {
		t.Fatal("ordinary demand triggered the ramp without a paced relay")
	}
	train()
	if b.guard.adaptive.launch.first.Load() == 0 {
		t.Fatal("paired train not observed")
	}
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			for range 500 {
				b.ObserveDatagramRate(4000000)
				train()
			}
		})
	}
	for range 500 {
		b.observeDatagramRound()
		b.bandwidthForPacer()
	}
	wg.Wait()
}

func TestDatagramLossClockReadsInFlightOnly(t *testing.T) {
	now := monotime.Now()
	b := steadySender(nil)
	b.sampler.OnPacketSent(now, 8, 900, 0, true)
	if !b.DatagramSentTime(8).IsZero() {
		t.Fatal("stream only")
	}
	b.MarkDatagramPath(true)
	if b.DatagramSentTime(8) != now || !b.DatagramSentTime(9).IsZero() {
		t.Fatal("wrong send time")
	}
	b.sampler.RemoveObsoletePackets(9)
	if !b.DatagramSentTime(8).IsZero() {
		t.Fatal("retired entry retained")
	}
}
