package congestion

import (
	"testing"
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

type pathRTT struct {
	congestion.RTTStatsProvider
	smooth, deviation time.Duration
}

func (p pathRTT) SmoothedRTT() time.Duration   { return p.smooth }
func (p pathRTT) MinRTT() time.Duration        { return 150 * time.Millisecond }
func (p pathRTT) MeanDeviation() time.Duration { return p.deviation }

func TestDelayedRTTSelectionOnlyOnce(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		loss, late, eligible   bool
		wantCalls, wantPackets int
	}{
		{"clean", false, false, true, 1, 64},
		{"noisy", false, false, false, 1, 32},
		{"loss", true, false, true, 0, 32},
		{"late", false, true, true, 0, 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBbrSender(1200, 32, "")
			calls := 0
			b.AwaitLongPath(func(minimum, smooth, deviation time.Duration) bool {
				calls++
				if minimum != 150*time.Millisecond || smooth != 153*time.Millisecond || deviation <= 0 {
					t.Fatal("unexpected path measurement")
				}
				return tc.eligible
			})
			b.SetRTTStatsProvider(pathRTT{smooth: 100 * time.Millisecond})
			b.resolveFirstRTT(true, false)
			if calls != 0 || b.firstRTT == nil || b.initialCongestionWindow != 32*1200 {
				t.Fatal("placeholder RTT decided the profile")
			}
			b.SetRTTStatsProvider(pathRTT{smooth: 153 * time.Millisecond, deviation: time.Millisecond})
			if tc.late {
				b.roundTripCount = 2
			}
			sampler := b.sampler
			b.resolveFirstRTT(true, tc.loss)
			if b.firstRTT != nil || calls != tc.wantCalls || b.sampler != sampler ||
				int(b.initialCongestionWindow) != tc.wantPackets*1200 ||
				b.congestionWindow != b.initialCongestionWindow ||
				b.cwndToCalculateMinPacingRate != b.initialCongestionWindow ||
				(b.profile == ProfileSustained) != (tc.wantPackets == 64) {
				t.Fatal("incorrect delayed initial window or controller reset", b.initialCongestionWindow, calls)
			}
		})
	}
}

func sustainedSender() *bbrSender {
	b := NewBbrSender(1200, 64, ProfileSustained)
	b.minRtt = 150 * time.Millisecond
	b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt})
	b.maxBandwidth.Update(BandwidthFromDelta(750000, b.minRtt), 1)
	b.congestionWindow = 1500000
	b.isAtFullBandwidth = true
	b.mode = bbrModeProbeBw
	b.roundTripCount = 18
	return b
}

func TestSustainedProbeConditions(t *testing.T) {
	b := sustainedSender()
	got := b.sustainedProbeWindow()
	if got < 375000 || got > 500000 {
		t.Fatalf("probe window %d outside a moderate fraction of BDP", got)
	}
	b.congestionWindow = 100000
	if b.sustainedProbeWindow() != 50000 {
		t.Fatal("probe cannot expand a previous small window")
	}
	b.maxBandwidth.Update(BandwidthFromDelta(10000000, b.minRtt), 2)
	b.congestionWindow = 16000000
	if b.sustainedProbeWindow() != 2<<20 {
		t.Fatal("uncapped probe on high capacity path")
	}
	for label, change := range map[string]func(*bbrSender){
		"default":     func(b *bbrSender) { b.applyProfile("") },
		"standard":    func(b *bbrSender) { b.applyProfile(ProfileStandard) },
		"fast":        func(b *bbrSender) { b.minRtt = 79 * time.Millisecond; b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt}) },
		"startup":     func(b *bbrSender) { b.isAtFullBandwidth = false },
		"unknown":     func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{}) },
		"queue":       func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{smooth: 200 * time.Millisecond}) },
		"recovery":    func(b *bbrSender) { b.recoveryState = bbrRecoveryStateGrowth },
		"loss":        func(b *bbrSender) { b.numLossEventsInRound = 1 },
		"recent loss": func(b *bbrSender) { b.resumeSustainedAt = b.roundTripCount + 2 },
	} {
		t.Run(label, func(t *testing.T) {
			b := sustainedSender()
			change(b)
			if b.sustainedProbeWindow() != 0 {
				t.Fatal("unsafe enlarged probe window")
			}
		})
	}
}

func TestBulkProbeOnlyRelaxesOnAFullStablePath(t *testing.T) {
	b := sustainedSender()
	deep, steady := b.getTargetCongestionWindow(0.65), b.getTargetCongestionWindow(0.80)
	b.bytesInFlight = b.getTargetCongestionWindow(0.90) - 1
	if b.sustainedProbeWindow() != deep {
		t.Fatal("underfilled path retained a full flight")
	}
	b.bytesInFlight++
	b.SetRTTStatsProvider(pathRTT{smooth: 165 * time.Millisecond})
	if b.sustainedProbeWindow() != steady {
		t.Fatal("stable path unnecessarily drained")
	}
	b.SetRTTStatsProvider(pathRTT{smooth: 165*time.Millisecond + 1})
	if b.sustainedProbeWindow() != deep {
		t.Fatal("queue growth ignored")
	}
	b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt})
	b.congestionWindow = 300000
	if b.sustainedProbeWindow() != 150000 {
		t.Fatal("bulk probe exceeded half the current window")
	}
	b.congestionWindow = 1500000
	b.MarkDatagramPath(true)
	if b.sustainedProbeWindow() != deep {
		t.Fatal("bulk rule reused on a datagram connection")
	}
}

func TestSustainedDatagramProbeRequiresRecentDemand(t *testing.T) {
	b := sustainedSender()
	b.mode, b.isAtFullBandwidth = bbrModeStartup, false
	b.MarkDatagramPath(true)
	b.bytesInFlight = 550000
	b.sampler.totalBytesAcked = 8 * b.initialCongestionWindow
	for i := 0; i < 3; i++ {
		if b.sustainedProbeWindow() != 0 {
			t.Fatal("stale or incomplete datagram evidence affected the probe")
		}
		b.ObserveDatagramRate(4000000)
		b.observeDatagramRound()
	}
	if got := b.sustainedProbeWindow(); got != 495000 {
		t.Fatalf("expected 90%% of the current flight, got %d", got)
	}
	b.sampler.totalBytesAcked--
	if b.sustainedProbeWindow() != 0 {
		t.Fatal("not enough acknowledged data")
	}
	b.sampler.totalBytesAcked++
	b.numLossEventsInRound = 1
	if b.sustainedProbeWindow() != 0 {
		t.Fatal("did not yield on loss")
	}
	b.numLossEventsInRound = 0
	b.bytesInFlight = 4 * b.minCongestionWindow
	if b.sustainedProbeWindow() != 0 {
		t.Fatal("tiny current flight")
	}
	b.bytesInFlight = 550000
	b.observeDatagramRound()
	if b.datagramRounds != 0 || b.sustainedProbeWindow() != 0 {
		t.Fatal("inactive stream kept the UDP exception on a shared connection")
	}
}

func TestSustainedStartupRequiresQueueAndFlight(t *testing.T) {
	b := sustainedSender()
	b.mode, b.isAtFullBandwidth = bbrModeStartup, false
	b.bytesInFlight = 1000000
	if b.sustainedStartupQueue() {
		t.Fatal("stable RTT is not a queue")
	}
	b.SetRTTStatsProvider(pathRTT{smooth: 180 * time.Millisecond})
	if !b.sustainedStartupQueue() {
		t.Fatal("growing queue was ignored")
	}
	b.bytesInFlight = 750000
	if b.sustainedStartupQueue() {
		t.Fatal("inflation alone must not stop startup")
	}
	b.bytesInFlight = 1000000
	b.resumeSustainedAt = 10
	if b.sustainedStartupQueue() {
		t.Fatal("original loss-based exit has priority")
	}
	b.resumeSustainedAt = 0
	b.applyProfile("")
	if b.sustainedStartupQueue() {
		t.Fatal("changed ordinary startup")
	}
}

func TestDownloadControlTrafficCannotTriggerStartupDrain(t *testing.T) {
	b := NewBbrSender(1200, 64, ProfileSustained)
	b.minRtt = 240 * time.Millisecond
	b.roundTripCount = 8
	b.SetRTTStatsProvider(pathRTT{smooth: 339 * time.Millisecond})
	// A few KiB of window updates were enough to exceed the reverse
	// path's estimated BDP on a busy 80 Mbps download.
	b.maxBandwidth.Update(BandwidthFromDelta(2000, b.minRtt), 1)
	for _, flight := range []congestion.ByteCount{5393, b.initialCongestionWindow} {
		b.bytesInFlight = flight
		if b.bytesInFlight <= b.getTargetCongestionWindow(1.08) || b.sustainedStartupQueue() {
			t.Fatalf("reverse flight %d should not drain", flight)
		}
	}
	b.bytesInFlight++
	if !b.sustainedStartupQueue() {
		t.Fatal("ignored a genuine queue above the initial flight")
	}
}

func TestLargeFlightStartupNeedsSustainedInflation(t *testing.T) {
	b := sustainedSender()
	b.mode, b.isAtFullBandwidth = bbrModeStartup, false
	b.maxBandwidth.Update(BandwidthFromDelta(2000000, b.minRtt), 2)
	b.bytesInFlight = 2400000
	b.SetRTTStatsProvider(pathRTT{smooth: 170 * time.Millisecond})
	if b.sustainedStartupQueue() {
		t.Fatal("prematurely exited startup on a large path")
	}
	b.SetRTTStatsProvider(pathRTT{smooth: 190 * time.Millisecond})
	if !b.sustainedStartupQueue() {
		t.Fatal("large flight ignored a growing queue")
	}
}

func TestDatagramPathKeepsBaselineStartupAndGain(t *testing.T) {
	b := sustainedSender()
	b.mode, b.isAtFullBandwidth = bbrModeStartup, false
	b.bytesInFlight = 1000000
	b.SetRTTStatsProvider(pathRTT{smooth: 180 * time.Millisecond})
	if b.cycleGain() != 1.125 || !b.sustainedStartupQueue() {
		t.Fatal("expected bulk profile")
	}
	b.MarkDatagramPath(true)
	if b.cycleGain() != pacingGain[0] || b.sustainedStartupQueue() {
		t.Fatal("bulk heuristics used for bursty UDP")
	}
	b.cycleCurrentOffset = 1
	if b.cycleGain() != pacingGain[1] {
		t.Fatal("baseline cycle changed")
	}
}

func TestDatagramStartupBoundedOnce(t *testing.T) {
	for _, tc := range []struct {
		name          string
		profile       Profile
		round, resume roundTripCount
		smoothed      time.Duration
		rate          int64
		raise         bool
	}{
		{"high demand", ProfileSustained, 1, 0, 151 * time.Millisecond, 4000000, true},
		{"short flow", ProfileSustained, 1, 0, 151 * time.Millisecond, 0, false},
		{"low demand", ProfileSustained, 1, 0, 151 * time.Millisecond, 200000, false},
		{"ordinary profile", ProfileStandard, 1, 0, 151 * time.Millisecond, 4000000, false},
		{"queue", ProfileSustained, 1, 0, 180 * time.Millisecond, 4000000, false},
		{"late", ProfileSustained, 3, 0, 151 * time.Millisecond, 4000000, false},
		{"loss", ProfileSustained, 1, 5, 151 * time.Millisecond, 4000000, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBbrSender(1200, 64, tc.profile)
			b.SetRTTStatsProvider(pathRTT{smooth: tc.smoothed})
			b.roundTripCount, b.resumeSustainedAt = tc.round, tc.resume
			before := b.congestionWindow
			b.MarkDatagramPath(true)
			b.ObserveDatagramRate(tc.rate)
			b.sizeDatagramFlight()
			if b.congestionWindow != before {
				t.Fatal("idle connection grew")
			}
			b.bytesInFlight = before
			b.sizeDatagramFlight()
			if (b.congestionWindow > before) != tc.raise || b.congestionWindow > 2*before || b.congestionWindow < before {
				t.Fatal("unsafe flight size", b.congestionWindow)
			}
			if tc.raise && !b.startupSized {
				t.Fatal("startup can grow repeatedly")
			}
		})
	}
}

func TestSustainedDatagramStartupRateCeiling(t *testing.T) {
	b := sustainedSender()
	b.mode, b.isAtFullBandwidth = bbrModeStartup, false
	b.MarkDatagramPath(true)
	b.pacingRate = b.bandwidthEstimate() * 3
	normal := congestion.ByteCount(b.pacingRate / BytesPerSecond)
	if b.bandwidthForPacer() != normal {
		t.Fatal("sticky UDP marker is not evidence of demand")
	}
	b.ObserveDatagramRate(7000000)
	b.observeDatagramRound()
	if got := b.bandwidthForPacer(); got != normal*4/9 {
		t.Fatalf("150 ms should permit one third of a flight in excess, got %d", got)
	}
	b.minRtt = 300 * time.Millisecond
	if got := b.bandwidthForPacer(); got != normal*7/18 {
		t.Fatalf("300 ms should permit one sixth of a flight in excess, got %d", got)
	}
	b.minRtt = 150 * time.Millisecond
	b.initialCongestionWindow = 150000
	if got := b.bandwidthForPacer(); got != normal*7/12 {
		t.Fatalf("the fifth flight still needs room to grow, got %d", got)
	}
	b.pacingRate = b.bandwidthEstimate()
	if b.bandwidthForPacer() != normal/3 {
		t.Fatal("a ceiling must never accelerate packets")
	}
	b.pacingRate *= 3
	b.mode = bbrModeProbeBw
	if b.bandwidthForPacer() != normal {
		t.Fatal("cap leaked out of startup")
	}
	b.mode = bbrModeStartup
	b.initialCongestionWindow = 200000
	if b.bandwidthForPacer() != normal {
		t.Fatal("cap stalled the first flights")
	}
	b.initialCongestionWindow = 76800
	b.observeDatagramRound()
	if b.bandwidthForPacer() != normal {
		t.Fatal("inactive datagram stream constrained another flow")
	}
}

func TestSustainedUDPQueueOnlyStopsTheInitiatorGain(t *testing.T) {
	for _, initiator := range []bool{false, true} {
		b := sustainedSender()
		b.mode, b.isAtFullBandwidth = bbrModeStartup, false
		b.MarkDatagramPath(initiator)
		b.ObserveDatagramRate(7000000)
		b.observeDatagramRound()
		b.pacingRate = 3 * b.bandwidthEstimate()
		measured := congestion.ByteCount(b.bandwidthEstimate() / BytesPerSecond)
		b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + 12*time.Millisecond})
		before := b.bandwidthForPacer()
		if before <= measured {
			t.Fatal("stopped probing before the queue threshold")
		}
		b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + 13*time.Millisecond})
		want := before
		if initiator {
			want = measured
		}
		if got := b.bandwidthForPacer(); got != want {
			t.Fatalf("initiator=%t cap=%d want %d", initiator, got, want)
		}
		b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt})
		if b.bandwidthForPacer() != before {
			t.Fatal("queue drain did not release the cap")
		}
		b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + 40*time.Millisecond})
		b.observeDatagramRound()
		if got := b.bandwidthForPacer(); got != 3*measured {
			t.Fatal("idle UDP flow still capped a shared connection")
		}
	}
}

func TestSustainedPacedDatagramFlight(t *testing.T) {
	const rtt = 150 * time.Millisecond
	for _, flights := range []int{0, 1, 4} {
		b := NewBbrSender(1200, 64, ProfileSustained)
		b.SetRTTStatsProvider(pathRTT{smooth: rtt})
		initial := b.initialCongestionWindow
		base := BandwidthFromDelta(initial, rtt)
		b.pacingRate = Bandwidth(flights) * base
		b.MarkDatagramPath(true)
		b.ObserveDatagramRate(1 << 50)
		now := monotime.Now()
		b.OnPacketSent(now, initial/4, 1, 1200, true)
		if b.initialCongestionWindow != 2*initial || b.congestionWindow != 2*initial {
			t.Fatalf("unexpected startup budget %d", b.congestionWindow)
		}
		if flights == 0 && b.pacingRate != 0 || flights > 0 && b.pacingRate != max(2*base, Bandwidth(flights)*base) {
			t.Fatalf("unexpected pacing rate %d with %d flights", b.pacingRate, flights)
		}
		// A second application batch cannot compound the jump.
		b.ObserveDatagramRate(1 << 50)
		b.OnPacketSent(now.Add(time.Millisecond), initial, 2, 1200, true)
		if b.initialCongestionWindow != 2*initial || b.congestionWindow != 2*initial {
			t.Fatal("multiple startup expansions")
		}
	}
}

func TestSustainedProbePreservesScheduleAndAbortsOnLoss(t *testing.T) {
	now := monotime.Now()
	for _, abort := range []bool{false, true} {
		b := sustainedSender()
		b.minRttTimestamp = now
		if b.maybeUpdateMinRtt(now.Add(minRttExpiry), b.minRtt, 0) {
			t.Fatal("probe too early")
		}
		start := now.Add(minRttExpiry + time.Millisecond)
		floor := b.sustainedProbeWindow()
		if !b.maybeUpdateMinRtt(start, 190*time.Millisecond, 0) || b.probeWindow != floor {
			t.Fatal("inflated new sample affected probe budget")
		}
		b.bytesInFlight = floor - 1
		b.maybeEnterOrExitProbeRtt(start, true, true)
		if b.mode != bbrModeProbeRtt || b.exitProbeRttAt.IsZero() || b.GetCongestionWindow() != floor {
			t.Fatal("missing probe")
		}
		if abort {
			b.numLossEventsInRound = 1
			b.maybeEnterOrExitProbeRtt(start.Add(time.Millisecond), false, false)
			if !b.exitProbeRttAt.IsZero() || b.GetCongestionWindow() != b.minCongestionWindow {
				t.Fatal("failed to drain on loss")
			}
			b.bytesInFlight = 0
			b.maybeEnterOrExitProbeRtt(start.Add(2*time.Millisecond), false, false)
			if b.exitProbeRttAt.IsZero() {
				t.Fatal("drained probe timer did not restart")
			}
		}
		end := b.exitProbeRttAt
		b.maybeEnterOrExitProbeRtt(end.Add(-time.Millisecond), false, false)
		b.maybeEnterOrExitProbeRtt(end, false, false)
		if b.mode != bbrModeProbeRtt {
			t.Fatal("exited without measuring a round")
		}
		b.maybeEnterOrExitProbeRtt(end.Add(time.Millisecond), true, false)
		if b.mode != bbrModeProbeBw || b.probeWindow != 0 {
			t.Fatal("did not leave probe cleanly")
		}
	}
}
