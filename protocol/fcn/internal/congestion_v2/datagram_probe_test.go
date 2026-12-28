package congestion

import (
	"testing"
	"time"

	"github.com/metacubex/quic-go/congestion"
)

func readyDatagrams(initiator bool) *bbrSender {
	b := steadySender(nil)
	b.MarkDatagramPath(initiator)
	b.datagramRounds = 3
	return b
}

func TestDatagramProbeWaitsOnlyForSmallLoss(t *testing.T) {
	for name, change := range map[string]func(*bbrSender){
		"same ack":   func(*bbrSender) {},
		"recovery":   func(b *bbrSender) { b.recoveryState = bbrRecoveryStateConservation },
		"round loss": func(b *bbrSender) { b.numLossEventsInRound = 1 },
		"cooldown":   func(b *bbrSender) { b.resumeSustainedAt = b.roundTripCount + 2 },
	} {
		t.Run(name, func(t *testing.T) {
			b := readyDatagrams(true)
			change(b)
			lost := congestion.ByteCount(0)
			if name == "same ack" {
				lost = 6000
			}
			stamp, rtt := b.minRttTimestamp, b.minRtt
			due := stamp.Add(minRttExpiry)
			for _, offset := range []time.Duration{0, 1, rtt, 5*rtt - time.Nanosecond} {
				if b.maybeUpdateMinRtt(due.Add(offset), rtt+time.Millisecond, lost) ||
					b.minRttTimestamp != stamp || b.minRtt != rtt || b.probeWindow != 0 {
					t.Fatalf("expired early or changed the baseline at %v", offset)
				}
			}
			at := due.Add(5 * rtt)
			if !b.maybeUpdateMinRtt(at, rtt+time.Millisecond, lost) || b.minRttTimestamp != at {
				t.Fatal("wait extended past original bound")
			}
			if lost != 0 {
				b.numLossEventsInRound++
				b.bytesLostInRound += lost
			}
			b.maybeEnterOrExitProbeRtt(at, false, true)
			if b.mode != bbrModeProbeRtt || b.GetCongestionWindow() != b.minCongestionWindow {
				t.Fatal("expected normal deep probe at deadline")
			}
		})
	}
}

func TestDatagramProbeTemporaryWaitEnds(t *testing.T) {
	b := readyDatagrams(false)
	b.resumeSustainedAt = b.roundTripCount + 1
	due := b.minRttTimestamp.Add(minRttExpiry + 1)
	if b.maybeUpdateMinRtt(due, b.minRtt, 0) {
		t.Fatal("lost cooldown")
	}
	b.roundTripCount++
	if !b.maybeUpdateMinRtt(due.Add(b.minRtt), b.minRtt, 0) || b.probeWindow <= b.minCongestionWindow {
		t.Fatal("didn't resume normal measurement")
	}
	b = readyDatagrams(true)
	due = b.minRttTimestamp.Add(minRttExpiry + 1)
	lower := b.minRtt - time.Millisecond
	if b.maybeUpdateMinRtt(due, lower, 1200) || b.minRttTimestamp != due || b.minRtt != lower {
		t.Fatal("ignored a genuine new minimum")
	}
	b = readyDatagrams(true)
	b.minRtt = 450 * time.Millisecond
	b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt})
	due = b.minRttTimestamp.Add(minRttExpiry + 1500*time.Millisecond)
	if b.maybeUpdateMinRtt(due.Add(-1), b.minRtt, 1200) || !b.maybeUpdateMinRtt(due, b.minRtt, 1200) {
		t.Fatal("wait longer than 1.5s")
	}
}

func TestDatagramProbeWaitBoundaries(t *testing.T) {
	for name, change := range map[string]func(*bbrSender){
		"D":              func(b *bbrSender) { b.guard = nil },
		"E":              func(b *bbrSender) { b.guard.steady = false },
		"unqualified":    func(b *bbrSender) { b.profile = ProfileStandard },
		"stream":         func(b *bbrSender) { b.datagramRole.Store(0) },
		"idle":           func(b *bbrSender) { b.datagramRounds = 2 },
		"young":          func(b *bbrSender) { b.roundTripCount = 7 },
		"few ACKs":       func(b *bbrSender) { b.sampler.totalBytesAcked-- },
		"short":          func(b *bbrSender) { b.minRtt = 79 * time.Millisecond; b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt}) },
		"quiescence":     func(b *bbrSender) { b.exitingQuiescence = true },
		"tiny":           func(b *bbrSender) { b.bytesInFlight = 4 * b.minCongestionWindow },
		"queued":         func(b *bbrSender) { b.bytesInFlight = b.getTargetCongestionWindow(1.25) + 1 },
		"inflation":      func(b *bbrSender) { b.SetRTTStatsProvider(pathRTT{smooth: b.minRtt + b.minRtt/8 + 1}) },
		"new heavy loss": func(b *bbrSender) { b.bytesLostInRound = b.bytesInFlight/100 - 1199 },
		"many events":    func(b *bbrSender) { b.numLossEventsInRound = defaultStartupFullLossCount - 1 },
	} {
		t.Run(name, func(t *testing.T) {
			b := readyDatagrams(false)
			change(b)
			if !b.maybeUpdateMinRtt(b.minRttTimestamp.Add(minRttExpiry+1), b.minRtt, 1200) {
				t.Fatal("unexpected wait")
			}
		})
	}
}

func TestDatagramProbeInterruptedByLoss(t *testing.T) {
	for _, full := range []bool{false, true} {
		b := readyDatagrams(false)
		stamp, floor := b.minRttTimestamp, b.minRtt
		if !full {
			b.mode, b.isAtFullBandwidth = bbrModeStartup, false
		}
		want := b.mode
		begin := stamp.Add(minRttExpiry + 1)
		if !b.maybeUpdateMinRtt(begin, floor+2*time.Millisecond, 0) || b.guard.probeStamp != stamp {
			t.Fatal("missing original floor")
		}
		b.maybeEnterOrExitProbeRtt(begin, false, true)
		b.bytesInFlight = b.probeWindow - 1
		b.maybeEnterOrExitProbeRtt(begin.Add(time.Millisecond), false, false)
		if b.mode != bbrModeProbeRtt || b.exitProbeRttAt.IsZero() {
			t.Fatal("no shallow probe")
		}
		b.numLossEventsInRound, b.bytesLostInRound = 1, 5000
		b.resumeSustainedAt = b.roundTripCount + 4
		if full {
			b.recoveryState = bbrRecoveryStateConservation
			b.recoveryWindow = 600000
		}
		b.maybeEnterOrExitProbeRtt(begin.Add(10*time.Millisecond), false, false)
		if b.mode != want || b.minRttTimestamp != stamp || b.minRtt != floor || b.probeWindow != 0 || !b.exitProbeRttAt.IsZero() || b.probeRttRoundPassed || !b.guard.probeStamp.IsZero() {
			t.Fatal("stale timer or baseline after interruption")
		}
		if full && (!b.InRecovery() || b.GetCongestionWindow() != 600000) {
			t.Fatal("skipped recovery")
		}
		b.numLossEventsInRound, b.bytesLostInRound = 0, 0
		b.recoveryState = bbrRecoveryStateNotInRecovery
		if b.maybeUpdateMinRtt(begin.Add(2*floor), floor, 0) {
			t.Fatal("ignored cooldown")
		}
		b.roundTripCount = b.resumeSustainedAt
		retry := begin.Add(4 * floor)
		if !b.maybeUpdateMinRtt(retry, floor, 0) {
			t.Fatal("retry missing")
		}
		b.maybeEnterOrExitProbeRtt(retry, true, true)
		b.numLossEventsInRound = 1
		b.maybeEnterOrExitProbeRtt(begin.Add(5*floor), false, false)
		if b.mode != bbrModeProbeRtt || b.GetCongestionWindow() != b.minCongestionWindow {
			t.Fatal("second interruption extended original deadline")
		}
		b.bytesInFlight = 0
		now := begin.Add(6 * floor)
		b.maybeEnterOrExitProbeRtt(now, true, false)
		b.maybeEnterOrExitProbeRtt(now.Add(probeRttTime), true, false)
		if b.mode != want || !b.guard.probeStamp.IsZero() || b.minRttTimestamp != now.Add(probeRttTime) {
			t.Fatal("didn't finish measurement")
		}
	}
}

func TestDatagramProbeNewFloorAndHeavyLoss(t *testing.T) {
	for _, heavy := range []bool{true, false} {
		b := readyDatagrams(true)
		at := b.minRttTimestamp.Add(minRttExpiry + 1)
		lower := b.minRtt - time.Millisecond
		b.maybeUpdateMinRtt(at, b.minRtt, 0)
		b.maybeEnterOrExitProbeRtt(at, false, true)
		b.maybeUpdateMinRtt(at.Add(time.Millisecond), lower, 0)
		b.numLossEventsInRound = 1
		if heavy {
			b.bytesLostInRound = b.bytesInFlight/100 + 1
		}
		b.maybeEnterOrExitProbeRtt(at.Add(2*time.Millisecond), false, false)
		if heavy {
			if b.mode != bbrModeProbeRtt || b.GetCongestionWindow() != b.minCongestionWindow {
				t.Fatal("ignored severe loss")
			}
		} else if b.mode != bbrModeProbeBw || b.minRtt != lower || b.minRttTimestamp != at.Add(time.Millisecond) {
			t.Fatal("lost new RTT floor")
		}
	}
}
