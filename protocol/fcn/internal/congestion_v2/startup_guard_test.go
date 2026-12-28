package congestion

import (
	"testing"
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

func guardedSender() (*bbrSender, congestionEventSample) {
	b := sustainedSender()
	b.GuardStartup(nil)
	b.mode, b.isAtFullBandwidth = bbrModeStartup, false
	b.SetRTTStatsProvider(pathRTT{smooth: 185 * time.Millisecond})
	b.bytesInFlight = 1000000 // 1.33 BDP
	b.bandwidthAtLastRound = b.bandwidthEstimate()
	b.roundTripCount = 4
	s := congestionEventSample{sampleMaxBandwidth: b.bandwidthEstimate(), sampleRtt: 186 * time.Millisecond}
	s.lastPacketSendState.isValid = true
	return b, s
}

func TestGuardedStartupRequiresSeparatePlateauRounds(t *testing.T) {
	b, sample := guardedSender()
	var candidates, exits int
	b.GuardStartup(func(confirmed bool) {
		if confirmed {
			exits++
		} else {
			candidates++
		}
	})
	b.checkIfFullBandwidthReached(monotime.Now(), false, &sample)
	if b.guard.observe(b, true, false, &sample) || candidates != 1 || exits != 0 {
		t.Fatal("first pressure signal drained the flight")
	}
	for i := 0; i < 1000; i++ {
		b.sampler.totalBytesAcked += 1200
		if b.guard.observe(b, false, false, &sample) {
			t.Fatal("ACKs counted as distinct rounds")
		}
	}
	b.roundTripCount++
	b.checkIfFullBandwidthReached(monotime.Now(), false, &sample)
	if b.isAtFullBandwidth || !b.guard.observe(b, true, false, &sample) || candidates != 1 || exits != 1 {
		t.Fatal("confirmed queue did not exit one round before ordinary BBR")
	}
	b.roundTripCount++
	b.checkIfFullBandwidthReached(monotime.Now(), false, &sample)
	if !b.isAtFullBandwidth {
		t.Fatal("ordinary BBR plateau rule changed")
	}
}

func TestGuardedStartupRejectsUnreliableSignals(t *testing.T) {
	for name, alter := range map[string]func(*bbrSender, *congestionEventSample){
		"growth": func(b *bbrSender, _ *congestionEventSample) {
			b.maxBandwidth.Update(b.bandwidthEstimate()*11/10, b.roundTripCount)
		},
		"no growth baseline": func(b *bbrSender, _ *congestionEventSample) { b.bandwidthAtLastRound = 0 },
		"startup just began": func(b *bbrSender, _ *congestionEventSample) { b.roundTripCount = 2 },
		"short rtt":          func(b *bbrSender, _ *congestionEventSample) { b.minRtt = 70 * time.Millisecond },
		"small flight":       func(b *bbrSender, _ *congestionEventSample) { b.bytesInFlight = b.initialCongestionWindow },
		"low pressure":       func(b *bbrSender, _ *congestionEventSample) { b.bytesInFlight = b.getTargetCongestionWindow(1.20) },
		"smoothed rtt": func(b *bbrSender, _ *congestionEventSample) {
			b.SetRTTStatsProvider(pathRTT{smooth: 175 * time.Millisecond})
		},
		"raw rtt":               func(_ *bbrSender, s *congestionEventSample) { s.sampleRtt = 175 * time.Millisecond },
		"no rtt":                func(_ *bbrSender, s *congestionEventSample) { s.sampleRtt = infRTT },
		"no rate":               func(_ *bbrSender, s *congestionEventSample) { s.sampleMaxBandwidth = 0 },
		"invalid send state":    func(_ *bbrSender, s *congestionEventSample) { s.lastPacketSendState.isValid = false },
		"app limited":           func(_ *bbrSender, s *congestionEventSample) { s.lastPacketSendState.isAppLimited = true },
		"limited rate":          func(_ *bbrSender, s *congestionEventSample) { s.sampleIsAppLimited = true },
		"waiting for handshake": func(b *bbrSender, _ *congestionEventSample) { b.profile = ProfileStandard },
		"prior loss":            func(b *bbrSender, _ *congestionEventSample) { b.resumeSustainedAt = 1 },
		"loss":                  func(b *bbrSender, _ *congestionEventSample) { b.numLossEventsInRound++ },
		"recovery":              func(b *bbrSender, _ *congestionEventSample) { b.recoveryState = bbrRecoveryStateGrowth },
		"udp client":            func(b *bbrSender, _ *congestionEventSample) { b.MarkDatagramPath(true) },
		"udp node":              func(b *bbrSender, _ *congestionEventSample) { b.MarkDatagramPath(false) },
		"idle":                  func(b *bbrSender, _ *congestionEventSample) { b.exitingQuiescence = true },
	} {
		t.Run(name, func(t *testing.T) {
			b, sample := guardedSender()
			b.roundsWithoutBandwidthGain = 1
			alter(b, &sample)
			if b.guard.observe(b, true, false, &sample) || b.guard.candidate != 0 {
				t.Fatal("armed on invalid evidence")
			}
		})
	}
}

func TestGuardedStartupForgetsTransientQueue(t *testing.T) {
	for _, name := range []string{"dip", "app limited", "probe", "idle", "gap", "thin ACKs", "growth"} {
		t.Run(name, func(t *testing.T) {
			b, s := guardedSender()
			b.roundsWithoutBandwidthGain = 1
			b.guard.observe(b, true, false, &s)
			if b.guard.candidate == 0 {
				t.Fatal("missing first observation")
			}
			tmp := s
			switch name {
			case "dip":
				tmp.sampleRtt = b.minRtt
			case "app limited":
				tmp.sampleIsAppLimited = true
			case "idle":
				b.exitingQuiescence = true
			case "gap":
				b.roundTripCount++
			case "growth":
				b.maxBandwidth.Update(b.bandwidthEstimate()*115/100, b.roundTripCount)
			}
			b.guard.observe(b, false, name == "probe", &tmp)
			b.exitingQuiescence = false
			b.roundTripCount++
			b.roundsWithoutBandwidthGain++
			if name != "thin ACKs" {
				b.sampler.totalBytesAcked += 750000
			}
			if b.guard.observe(b, true, false, &s) || b.guard.candidate != 0 {
				t.Fatal("combined unrelated signals")
			}
		})
	}
}

// Drive the real send/ACK callback. D drains on this single inflated ACK,
// E and C must stay in STARTUP and retain the normal BBR growth state.
func TestGuardedStartupSpikeOnActualACK(t *testing.T) {
	now := monotime.Now()
	for _, profile := range []string{"C", "D", "E"} {
		b, _ := guardedSender()
		if profile != "E" {
			b.guard = nil
		}
		if profile == "C" {
			b.applyProfile(ProfileStandard)
		}
		b.minRttTimestamp = now
		b.enterStartupMode()
		b.currentRoundTripEnd = 999
		b.OnPacketSent(now, 1000000, 31, 1200, true)
		b.OnCongestionEventEx(1001200, now.Add(190*time.Millisecond), []congestion.AckedPacketInfo{{PacketNumber: 31, BytesAcked: 1200}}, nil)
		if (b.mode == bbrModeDrain) != (profile == "D") || b.isAtFullBandwidth != (profile == "D") {
			t.Fatalf("%s unexpected exit: mode=%d", profile, b.mode)
		}
	}
}

// Each ACK batch covers just over half a BDP. Drive the real packet round
// counter, sampler and drain transition, including the normal C exit.
func TestGuardedExitThroughQUICCallbacks(t *testing.T) {
	for _, profile := range []string{"C", "E", "F"} {
		b, _ := guardedSender()
		b.guard = nil
		var events []bool
		if profile == "C" {
			b.applyProfile(ProfileStandard)
		} else {
			b.GuardStartup(func(confirmed bool) { events = append(events, confirmed) })
			if profile == "F" {
				b.EnableSteadyFlow(func() { t.Fatal("steady probe in startup") })
			}
		}
		now := monotime.Now()
		b.minRttTimestamp = now
		b.enterStartupMode()
		b.currentRoundTripEnd = 1
		b.OnPacketSent(now, 0, 1, 1200, true)
		b.OnCongestionEventEx(1001200, now.Add(160*time.Millisecond), []congestion.AckedPacketInfo{{PacketNumber: 1, BytesAcked: 1200}}, nil)
		var next congestion.PacketNumber = 2
		for round := 1; round <= 3; round++ {
			now = now.Add(200 * time.Millisecond)
			inflight := congestion.ByteCount(1000000)
			acks := make([]congestion.AckedPacketInfo, 320)
			for i := range acks {
				b.OnPacketSent(now, inflight, next, 1200, true)
				acks[i] = congestion.AckedPacketInfo{PacketNumber: next, BytesAcked: 1200}
				next++
				inflight += 1200
			}
			b.OnCongestionEventEx(inflight, now.Add(186*time.Millisecond), acks, nil)
			wantDrain := round == 3 || (profile != "C" && round == 2)
			if (b.mode == bbrModeDrain) != wantDrain || b.isAtFullBandwidth != wantDrain {
				t.Fatalf("%s round %d mode %d events %v", profile, round, b.mode, events)
			}
			if wantDrain {
				break
			}
		}
		if profile != "C" && (len(events) != 2 || events[0] || !events[1]) {
			t.Fatal("expected a single candidate then a single confirmation", events)
		}
	}
}

func TestGuardedBulkUsesBaselineButUDPInheritsD(t *testing.T) {
	b := sustainedSender()
	b.GuardStartup(nil)
	if b.sustainedProbeWindow() != 0 {
		t.Fatal("D bulk probe active in E")
	}
	for i, g := range pacingGain {
		b.cycleCurrentOffset = i
		if b.cycleGain() != g {
			t.Fatalf("changed C's gain at %d", i)
		}
	}
	for _, initiator := range []bool{true, false} {
		d, e := sustainedSender(), sustainedSender()
		e.GuardStartup(nil)
		for _, c := range []*bbrSender{d, e} {
			c.MarkDatagramPath(initiator)
			c.mode, c.isAtFullBandwidth = bbrModeStartup, false
			c.pacingRate = 3 * c.bandwidthEstimate()
			c.sampler.totalBytesAcked = 8 * c.initialCongestionWindow
			c.bytesInFlight = 550000
			for i := 0; i < 3; i++ {
				c.ObserveDatagramRate(7000000)
				c.observeDatagramRound()
			}
		}
		if d.sustainedProbeWindow() == 0 || d.sustainedProbeWindow() != e.sustainedProbeWindow() || d.bandwidthForPacer() != e.bandwidthForPacer() {
			t.Fatal("datagram probing or pacing changed")
		}
		e.observeDatagramRound()
		e.isAtFullBandwidth = true
		if e.sustainedProbeWindow() != 0 {
			t.Fatal("inactive datagram traffic left D's bulk probe on a shared connection")
		}
	}
}

// Drive both policies with the same 8,000 packets/s demand and feedback
// clock. Stop at PROBE_BW, where BBR picks a random initial gain phase.
func TestGuardedDatagramStartupReplay(t *testing.T) {
	for _, initiator := range []bool{true, false} {
		for _, loss := range []bool{false, true} {
			d := NewBbrSender(1200, 64, ProfileSustained)
			e := NewBbrSender(1200, 64, ProfileSustained)
			e.GuardStartup(func(bool) { t.Fatal("stream guard fired on datagrams") })
			for _, b := range []*bbrSender{d, e} {
				b.SetRTTStatsProvider(pathRTT{smooth: 150 * time.Millisecond})
				b.MarkDatagramPath(initiator)
			}
			const size = 900
			const steps = 3 * 8000
			due := make([]congestion.PacketNumber, steps+1480)
			start := monotime.Now()
			var sent congestion.PacketNumber
			var flight congestion.ByteCount
			lost := 0
			highDelay := false
			for i := 0; i < steps; i++ {
				now := start.Add(time.Duration(i) * 125 * time.Microsecond)
				if pn := due[i]; pn != 0 {
					if !highDelay && i >= 3600+1480 {
						highDelay = true
						d.SetRTTStatsProvider(pathRTT{smooth: 185 * time.Millisecond})
						e.SetRTTStatsProvider(pathRTT{smooth: 185 * time.Millisecond})
					}
					var acks []congestion.AckedPacketInfo
					var losses []congestion.LostPacketInfo
					if loss && pn >= 280 && pn < 285 {
						lost++
						losses = []congestion.LostPacketInfo{{PacketNumber: pn, BytesLost: size}}
					} else {
						acks = []congestion.AckedPacketInfo{{PacketNumber: pn, BytesAcked: size}}
					}
					for _, b := range []*bbrSender{d, e} {
						b.OnCongestionEventEx(flight, now, acks, losses)
					}
					flight -= size
				}
				if d.mode != e.mode || e.guard.limited || d.GetCongestionWindow() != e.GetCongestionWindow() {
					t.Fatalf("UDP startup diverged at tick %d (initiator=%v loss=%v)", i, initiator, loss)
				}
				if d.mode == bbrModeProbeBw {
					break
				}
				if d.bandwidthForPacer() != e.bandwidthForPacer() ||
					d.TimeUntilSend(flight) != e.TimeUntilSend(flight) ||
					d.HasPacingBudget(now) != e.HasPacingBudget(now) {
					t.Fatalf("UDP pacing diverged at tick %d (initiator=%v loss=%v)", i, initiator, loss)
				}
				if !d.CanSend(flight) || !d.HasPacingBudget(now) {
					continue
				}
				sent++
				for _, b := range []*bbrSender{d, e} {
					b.ObserveDatagramRate(8000 * size)
					b.OnPacketSent(now, flight, sent, size, true)
				}
				flight += size
				delay := 1200 // 150 ms, rising to 185 ms after 450 ms of demand
				if i >= 3600 {
					delay = 1480
				}
				due[i+delay] = sent
			}
			if sent < 300 || (!loss && !highDelay) || (loss && lost != 5) || d.initialCongestionWindow != 128*1200 {
				t.Fatalf("incomplete replay (sent=%d lost=%d initial=%d)", sent, lost, d.initialCongestionWindow)
			}
		}
	}
}

func TestGuardedPacingIsReversible(t *testing.T) {
	b, s := guardedSender()
	b.pacingRate = 3 * b.bandwidthEstimate()
	ordinary := b.bandwidthForPacer()
	window, rate := b.congestionWindow, b.PacingRate()
	check := func(label string, newRound bool, delay time.Duration, limited bool) {
		t.Helper()
		if newRound {
			b.roundTripCount++
		}
		s.sampleRtt = b.minRtt + delay
		b.SetRTTStatsProvider(pathRTT{smooth: s.sampleRtt})
		if b.guard.observe(b, newRound, false, &s) {
			t.Fatal("exited during growth", label)
		}
		want := ordinary
		if limited {
			want = congestion.ByteCount(b.bandwidthEstimate() / BytesPerSecond)
		}
		if got := b.bandwidthForPacer(); got != want || b.congestionWindow != window || b.PacingRate() != rate {
			t.Fatalf("%s got %d want %d; BBR window and rate must stay intact", label, got, want)
		}
	}
	check("stable", true, time.Millisecond, false)
	check("new rise", false, 12*time.Millisecond, true)
	check("drained", false, time.Millisecond, false)
	check("same peak next round", true, 12*time.Millisecond, false)
	check("fresh rise", false, 18*time.Millisecond, true)
	check("same peak", true, 18*time.Millisecond, false)
	check("strong queue", false, 40*time.Millisecond, true)
	check("strong queue persists", true, 40*time.Millisecond, true)
	b.MarkDatagramPath(false)
	if b.bandwidthForPacer() != ordinary {
		t.Fatal("stream limit remained active after CONNECT-UDP")
	}
	check("datagram", true, 50*time.Millisecond, false)
}

func TestGuardedPacingResetsOnLossAndIdle(t *testing.T) {
	for _, reason := range []string{"loss", "idle", "expiry", "application", "invalid", "empty", "decline"} {
		t.Run(reason, func(t *testing.T) {
			b, s := guardedSender()
			b.roundsWithoutBandwidthGain = 1
			b.guard.observe(b, true, false, &s)
			if !b.guard.limited || b.guard.candidate == 0 {
				t.Fatal("expected pressure")
			}
			switch reason {
			case "loss":
				b.resumeSustainedAt = b.roundTripCount + 4
			case "idle":
				b.OnPacketSent(monotime.Now(), 0, 1, 1200, true)
			case "application":
				s.lastPacketSendState.isAppLimited = true
			case "invalid":
				s.lastPacketSendState.isValid = false
			case "empty":
				s.sampleRtt = infRTT
			case "decline":
				s.sampleRtt = b.minRtt
			}
			if b.guard.observe(b, false, reason == "expiry", &s) || b.guard.limited || b.guard.candidate != 0 {
				t.Fatal("kept stale evidence or temporary ceiling")
			}
		})
	}
}

func TestGuardedPacingActivationBounds(t *testing.T) {
	for _, tc := range []struct {
		name              string
		round             roundTripCount
		raw, smooth, peak time.Duration // excess over the 150 ms propagation delay
		smallPath         bool
		want              bool
	}{
		{"second round", 2, 40, 40, 0, false, false},
		{"third round", 3, 40, 40, 0, false, true},
		{"below two initial windows", 3, 40, 40, 0, true, false},
		{"smoothing trails drain", 4, 1, 40, 0, false, false},
		{"single raw spike", 4, 40, 1, 0, false, false},
		{"at tolerance", 4, 14, 14, 12, false, false},
		{"above tolerance", 4, 15, 15, 12, false, true},
		{"standing queue", 4, 26, 26, 100, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, s := guardedSender()
			b.roundTripCount = tc.round
			b.guard.previousPeak = b.minRtt + tc.peak*time.Millisecond
			s.sampleRtt = b.minRtt + tc.raw*time.Millisecond
			b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + tc.smooth*time.Millisecond})
			if tc.smallPath {
				b.initialCongestionWindow = b.getTargetCongestionWindow(1)/2 + 1
			}
			if b.guard.observe(b, false, false, &s) || b.guard.limited != tc.want {
				t.Fatalf("unexpected pressure decision: %+v", b.guard)
			}
			// A ceiling must never speed up an already slower sender.
			b.pacingRate = b.bandwidthEstimate() / 2
			if got := b.bandwidthForPacer(); got != congestion.ByteCount(b.pacingRate/BytesPerSecond) {
				t.Fatalf("guard increased a lower pacing rate to %d", got)
			}
		})
	}
}

func TestGuardedConfirmationRequiresHalfFlight(t *testing.T) {
	for _, short := range []congestion.ByteCount{0, 1} {
		b, s := guardedSender()
		b.roundsWithoutBandwidthGain = 1
		b.sampler.totalBytesAcked = 1 << 30 // old delivery cannot confirm this candidate
		b.guard.observe(b, true, false, &s)
		b.roundTripCount++
		b.roundsWithoutBandwidthGain++
		b.sampler.totalBytesAcked += b.getTargetCongestionWindow(0.5) - short
		if b.guard.observe(b, true, false, &s) != (short == 0) {
			t.Fatalf("wrong confirmation with %d bytes missing", short)
		}
	}
}

func TestGuardedDelayedQualification(t *testing.T) {
	for _, accept := range []bool{true, false} {
		b := NewBbrSender(1200, 32, "")
		b.GuardStartup(nil)
		b.AwaitLongPath(func(_, _, _ time.Duration) bool { return accept })
		b.SetRTTStatsProvider(pathRTT{smooth: 150 * time.Millisecond, deviation: time.Millisecond})
		b.resolveFirstRTT(true, false)
		if b.guard == nil || (b.profile == ProfileSustained) != accept || (b.initialCongestionWindow == 64*1200) != accept {
			t.Fatal("delayed selection lost the E guard or promoted an unqualified path")
		}
		if accept {
			b.MarkDatagramPath(true)
			b.bytesInFlight = b.initialCongestionWindow
			b.ObserveDatagramRate(4000000)
			b.sizeDatagramFlight()
			if b.initialCongestionWindow != 128*1200 {
				t.Fatal("D datagram startup not preserved")
			}
		}
	}
}
