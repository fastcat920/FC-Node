package congestion

import (
	"testing"
	"time"

	"github.com/metacubex/quic-go/monotime"
)

// An ACK from the previous 170 kB flight arrives with 310 kB in flight.
// The delivery estimate has not yet caught up with the second flight.
func reviewSender() (*bbrSender, congestionEventSample) {
	b := NewBbrSender(1200, 128, ProfileSustained)
	b.GuardStartup(nil)
	b.EnableSteadyFlow(nil)
	b.MarkDatagramPath(true)
	b.roundTripCount, b.datagramRounds = 5, 3
	b.minRtt = 150 * time.Millisecond
	b.SetRTTStatsProvider(pathRTT{smooth: 151 * time.Millisecond})
	b.congestionWindow, b.bytesInFlight = 320000, 310000
	b.bandwidthAtLastRound = 8_000_000
	b.pacingRate = 24_000_000
	b.maxBandwidth.Update(8_400_000, b.roundTripCount)
	b.numLossEventsInRound, b.bytesLostInRound = 8, 14000
	b.resumeSustainedAt = b.roundTripCount + 4
	s := congestionEventSample{sampleRtt: b.minRtt, sampleMaxBandwidth: b.bandwidthEstimate()}
	s.lastPacketSendState.isValid = true
	s.lastPacketSendState.bytesInFlight = 170000
	return b, s
}

func TestDatagramReviewCapsOneFlight(t *testing.T) {
	for _, initiator := range []bool{true, false} {
		b, s := reviewSender()
		b.MarkDatagramPath(initiator)
		now := monotime.Now()
		b.checkIfFullBandwidthReached(now, false, &s)
		r := &b.guard.review
		if b.isAtFullBandwidth || r.rate != 8_400_000 || r.window != 296000 ||
			r.deadline.Sub(now) != 225*time.Millisecond || b.numLossEventsInRound != 8 || b.resumeSustainedAt != 9 {
			t.Fatal("first burst did not start a bounded review", *r)
		}
		b.numLossEventsInRound, b.bytesLostInRound = 0, 0
		for _, rate := range []Bandwidth{8_400_000, 9_400_000, 16_800_000, 24_000_000} {
			b.maxBandwidth.Update(rate, b.roundTripCount)
			r.observe(b, now.Add(time.Millisecond), false, false)
			b.calculatePacingRate(0)
			b.calculateCongestionWindow(1200, 0)
			r.limit(b)
			if b.pacingRate != min(rate, 16_800_000) || b.congestionWindow != 296000 || b.isAtFullBandwidth {
				t.Fatal("pacing or flight exceeded the review budget", b.pacingRate, b.congestionWindow)
			}
		}
		b.pacingRate, b.congestionWindow = 100000, 90000
		r.limit(b)
		if b.pacingRate != 100000 || b.congestionWindow != 90000 {
			t.Fatal("raised a lower limit")
		}
		b.roundTripCount++
		r.observe(b, now.Add(b.minRtt), true, false)
		b.checkIfFullBandwidthReached(now.Add(b.minRtt), false, &s)
		if b.isAtFullBandwidth || r.rate != 0 || b.roundsWithoutBandwidthGain != 0 || b.bandwidthAtLastRound != 24_000_000 {
			t.Fatal("growth did not resume ordinary BBR")
		}
		// Repeat the exact qualifying state with the same guard. Only
		// the one-shot deadline should prevent another review.
		repeated, s := reviewSender()
		repeated.guard = b.guard
		repeated.checkIfFullBandwidthReached(now.Add(2*b.minRtt), false, &s)
		if !repeated.isAtFullBandwidth || r.rate != 0 {
			t.Fatal("review was renewed")
		}
	}
}

func TestDatagramReviewKeepsOrdinaryLossExits(t *testing.T) {
	for name, alter := range map[string]func(*bbrSender, *congestionEventSample){
		"legacy":   func(b *bbrSender, _ *congestionEventSample) { b.guard = nil },
		"E":        func(b *bbrSender, _ *congestionEventSample) { b.guard.steady = false },
		"standard": func(b *bbrSender, _ *congestionEventSample) { b.applyProfile(ProfileStandard) },
		"stream":   func(b *bbrSender, _ *congestionEventSample) { b.datagramRole.Store(0) },
		"sparse":   func(b *bbrSender, _ *congestionEventSample) { b.datagramRounds = 1 },
		"late":     func(b *bbrSender, _ *congestionEventSample) { b.roundTripCount = 9 },
		"short": func(b *bbrSender, _ *congestionEventSample) {
			b.minRtt = 70 * time.Millisecond
			b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt})
		},
		"expired":         func(*bbrSender, *congestionEventSample) {},
		"idle":            func(b *bbrSender, _ *congestionEventSample) { b.exitingQuiescence = true },
		"recovery":        func(b *bbrSender, _ *congestionEventSample) { b.recoveryState = bbrRecoveryStateConservation },
		"repeat":          func(b *bbrSender, _ *congestionEventSample) { b.roundsWithoutBandwidthGain = 1 },
		"exit by plateau": func(b *bbrSender, _ *congestionEventSample) { b.numStartupRtts = 1 },
		"small":           func(b *bbrSender, _ *congestionEventSample) { b.bytesInFlight = b.initialCongestionWindow },
		"too large":       func(b *bbrSender, _ *congestionEventSample) { b.bytesInFlight = 6*b.initialCongestionWindow + 1 },
		"similar flight":  func(_ *bbrSender, s *congestionEventSample) { s.lastPacketSendState.bytesInFlight = 280000 },
		"near BDP": func(b *bbrSender, s *congestionEventSample) {
			b.bytesInFlight = 230000
			s.lastPacketSendState.bytesInFlight = 148000
		},
		"event count": func(b *bbrSender, _ *congestionEventSample) { b.numLossEventsInRound = 16 },
		"lost bytes":  func(b *bbrSender, _ *congestionEventSample) { b.bytesLostInRound = b.bytesInFlight/16 + 1 },
		"smoothed delay": func(b *bbrSender, _ *congestionEventSample) {
			b.SetRTTStatsProvider(pathRTT{smooth: 155 * time.Millisecond})
		},
		"raw delay":    func(_ *bbrSender, s *congestionEventSample) { s.sampleRtt = 160 * time.Millisecond },
		"unknown RTT":  func(_ *bbrSender, s *congestionEventSample) { s.sampleRtt = infRTT },
		"empty sample": func(_ *bbrSender, s *congestionEventSample) { s.sampleMaxBandwidth = 0 },
		"limited":      func(_ *bbrSender, s *congestionEventSample) { s.sampleIsAppLimited = true },
	} {
		t.Run(name, func(t *testing.T) {
			b, s := reviewSender()
			alter(b, &s)
			b.checkIfFullBandwidthReached(monotime.Now(), name == "expired", &s)
			if !b.isAtFullBandwidth || (b.guard != nil && b.guard.review.rate != 0) {
				t.Fatal("missed normal loss exit")
			}
		})
	}
}

func TestDatagramReviewStopsUnderPressure(t *testing.T) {
	for name, alter := range map[string]func(*bbrSender){
		"plateau":  func(*bbrSender) {},
		"expired":  func(*bbrSender) {},
		"deadline": func(*bbrSender) {},
		"idle":     func(b *bbrSender) { b.exitingQuiescence = true },
		"sparse":   func(b *bbrSender) { b.datagramRounds = 0 },
		"queued":   func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{smooth: 160 * time.Millisecond}) },
		"events":   func(b *bbrSender) { b.numLossEventsInRound = 8 },
		"bytes":    func(b *bbrSender) { b.bytesLostInRound = b.guard.review.window/25 + 1 },
		"recovery": func(b *bbrSender) { b.recoveryState = bbrRecoveryStateConservation },
	} {
		t.Run(name, func(t *testing.T) {
			b, s := reviewSender()
			now := monotime.Now()
			b.checkIfFullBandwidthReached(now, false, &s)
			if b.guard.review.rate == 0 {
				t.Fatal("review not armed")
			}
			b.numLossEventsInRound, b.bytesLostInRound = 0, 0
			if name != "plateau" {
				b.maxBandwidth.Update(16_000_000, b.roundTripCount)
			}
			alter(b)
			now = now.Add(b.minRtt)
			if name == "deadline" {
				now = b.guard.review.deadline
			}
			b.guard.review.observe(b, now, name == "plateau", name == "expired")
			b.maybeExitStartupOrDrain(now)
			if b.guard.review.rate != 0 || !b.isAtFullBandwidth || b.mode == bbrModeStartup {
				t.Fatal("kept growing under pressure")
			}
		})
	}
}
