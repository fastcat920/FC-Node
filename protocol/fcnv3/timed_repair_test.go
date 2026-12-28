package fcnv3

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"
	"time"

	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

type testLossClock struct {
	testCC
	at monotime.Time
}

func (c *testLossClock) DatagramSentTime(congestion.PacketNumber) monotime.Time { return c.at }

type gapObserver struct {
	testCC
	gaps int
}

func (c *gapObserver) ObserveDatagramGap() { c.gaps++ }

func TestPacedReplyGapOnlyOnNewOriginal(t *testing.T) {
	_, wire := dualTestPackets(t)
	for _, enabled := range []bool{false, true} {
		f := dualTestFEC()
		c := new(gapObserver)
		f.cc = &meteredController{CongestionControlEx: c}
		if enabled {
			f.train = func() {}
		}
		for _, i := range []int{0, 1, 4, 4, 3, 2, 5, dualK, dualK + 1} {
			f.decode(wire[i])
		}
		want := 0
		if enabled {
			want = 1
		}
		if c.gaps != want {
			t.Fatalf("enabled=%t got %d gap reports, want %d", enabled, c.gaps, want)
		}
	}
}

func TestTimedRepairOptInAndLossCallback(t *testing.T) {
	c := &testLossClock{at: monotime.Now()}
	m := &meteredController{CongestionControlEx: c, clock: c}
	m.OnCongestionEvent(40, 0, 2000)
	if m.lostAt.Load() != 0 || c.calls != 1 {
		t.Fatal("ECN treated as loss")
	}
	m.OnCongestionEvent(41, 900, 2000)
	m.OnCongestionEvent(42, 900, 1100)
	if m.lostAt.Load() != int64(c.at) || m.pairs.Load() != 1 || m.lost.Load() != 2 || c.calls != 3 {
		t.Fatal("lost packet was not passed to controller")
	}
	c.at = 0
	m.OnCongestionEvent(43, 900, 900)
	if m.lostAt.Load() != 0 {
		t.Fatal("retired packet inherited an old hint")
	}
	for _, v := range []string{ExperimentJ, ExperimentK, ExperimentL} {
		if checkExperiment(v) != nil || !UsesAdaptiveFlow(v) || !UsesFastUDP(v) || !UsesTimedRepair(v) {
			t.Fatalf("misconfigured experiment %s", v)
		}
	}
	for _, v := range []string{"j", "k", "l", "M", "L ", "LL"} {
		if checkExperiment(v) == nil || UsesTimedRepair(v) {
			t.Fatalf("accepted unknown experiment %s", v)
		}
	}
}

func TestTimedRepairRecoversDelayedAndRepeatedBursts(t *testing.T) {
	// Keep the reported RTT at 150ms. Feedback delayed by a further
	// 90ms falls outside I's normal stable-path RTT search. The original
	// may also precede its QUIC transmission by a full datagram queue.
	for _, tc := range []struct {
		name                    string
		first, queued, split    int
		gap, feedback           time.Duration
		second, pressure, drain bool
	}{
		{name: "early", gap: time.Millisecond, feedback: 150 * time.Millisecond},
		{name: "still open", gap: time.Millisecond, first: trainPackets + 2, feedback: 8 * time.Millisecond},
		{name: "late", gap: time.Millisecond, feedback: 240 * time.Millisecond},
		{name: "queued", gap: time.Second / 8000, queued: 32, feedback: 240 * time.Millisecond},
		{name: "repeated", gap: time.Second / 4000, queued: 19, feedback: 210 * time.Millisecond, second: true},
		{name: "paced waits", gap: time.Second / 8000, queued: 32, feedback: 230 * time.Millisecond, second: true, pressure: true},
		{name: "brief drain", gap: time.Second / 4000, queued: 8, feedback: 240 * time.Millisecond, drain: true},
		// A loss batch ending at the first packet of the next set of
		// stripes, followed by two more reports within one pacing tick.
		{name: "split feedback", gap: 500 * time.Microsecond, first: 56, split: 4, feedback: 150 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Final packet of a 36-packet set. With 32 earlier submissions
			// in the queue the last loss can be reported two sets ahead.
			const run = 6
			startAt := tc.first
			if startAt == 0 {
				startAt = trainPackets - 2 + 2*dualK*3
			}
			s := quic.ConnectionStats{MinRTT: 150 * time.Millisecond, SmoothedRTT: 150 * time.Millisecond, MeanDeviation: time.Millisecond}
			f := historySender(&s)
			f.seq = ^uint32(6)
			f.timed = new(timedRepair)
			c := new(testLossClock)
			f.cc.clock = c
			f.cc.CongestionControlEx = c
			q := new(wireQueue)
			var number congestion.PacketNumber
			begin := time.Now()
			bursts := []int{startAt}
			if tc.second {
				bursts = append(bursts, startAt+118)
			}
			total := bursts[len(bursts)-1] + int(tc.feedback/tc.gap) + tc.queued + 256
			p := bytes.Repeat([]byte{0x2a}, 900)
			lost := map[int]bool{}
			for i := range total {
				now := begin.Add(time.Duration(i) * tc.gap)
				s.PacketsSent++
				s.SmoothedRTT = s.MinRTT
				for _, start := range bursts {
					if i >= start && i < start+run {
						lost[i] = true
					}
					offset := i - start - int(tc.feedback/tc.gap) - tc.queued
					lo, hi := 0, run
					if tc.split != 0 && offset == 1 {
						lo = tc.split
					} else if offset != 0 {
						continue
					} else if tc.split != 0 {
						hi = tc.split
					}
					if tc.drain {
						s.SmoothedRTT = 260 * time.Millisecond
					}
					for j := lo; j < hi; j++ {
						c.at = monotime.FromTime(begin.Add(time.Duration(start+j+tc.queued) * tc.gap))
						f.cc.OnCongestionEvent(number, 900, 12000)
						number++
					}
					if hi == run {
						number += 100
					}
					s.PacketsLost += uint64(hi - lo)
				}
				if tc.pressure {
					f.early.pauseUntil = now.Add(minPause)
				}
				binary.BigEndian.PutUint32(p, uint32(i))
				before := f.metrics.repairSent.Load()
				if err := f.sendAt(q, p, now); err != nil {
					t.Fatal(err)
				}
				if f.quality.drain > 0 && f.metrics.repairSent.Load() != before {
					t.Fatal("repaired into a full queue")
				}
			}
			m := f.metrics.snapshot()
			if m.TimedRecalls < uint64(len(bursts)) || m.TimedShards == 0 || m.TimedShards > 2*maxTimedGroups*m.TimedRecalls ||
				m.ExtraBytes*5 > uint64(total*(1+len(p))) {
				t.Fatal("bad repair budget", m)
			}
			in := new(wireQueue)
			originals := 0
			for _, wire := range q.packets {
				if wire[0] == 0 || wire[1]&15 < wire[1]>>4 {
					skip := lost[originals]
					originals++
					if skip {
						continue
					}
				}
				in.packets = append(in.packets, wire)
			}
			r := historySender(&s)
			seen := make(map[int]bool)
			for {
				payload, err := r.receive(t.Context(), in, nil)
				if err == io.EOF {
					break
				}
				if err != nil || len(payload) != len(p) || !bytes.Equal(payload[4:], p[4:]) {
					t.Fatal("invalid original", err)
				}
				id := int(binary.BigEndian.Uint32(payload))
				if id >= total || seen[id] {
					t.Fatal("bad or duplicate payload", id)
				}
				seen[id] = true
			}
			if originals != total || len(seen) != total || r.metrics.recovered.Load() != uint64(len(lost)) {
				t.Fatalf("received %d/%d, recovered %d/%d, sender %+v", len(seen), total, r.metrics.recovered.Load(), len(lost), m)
			}
		})
	}
}

func TestTimedRepairRequiresFreshEvidence(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name     string
		lost     uint64
		offset   time.Duration
		fallback bool
	}{
		{"isolated", 1, -150 * time.Millisecond, false},
		{"retired", 2, 0, true},
		{"future", 2, time.Millisecond, true},
		{"expired", 2, -maxRecallAge - 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := quic.ConnectionStats{MinRTT: 150 * time.Millisecond, SmoothedRTT: 150 * time.Millisecond}
			f := historySender(&s)
			f.timed = new(timedRepair)
			q := new(wireQueue)
			for i := range 280 {
				s.PacketsSent++
				if err := f.sendAt(q, make([]byte, 900), now.Add(time.Duration(i-280)*time.Millisecond)); err != nil {
					t.Fatal(err)
				}
			}
			s.PacketsSent += 16
			s.PacketsLost = tc.lost
			if tc.offset != 0 {
				f.cc.lostAt.Store(int64(monotime.FromTime(now.Add(tc.offset))))
			}
			f.observe(now)
			if f.timed.active || f.metrics.timedRecalls.Load() != 0 || !f.early.pending.empty() != tc.fallback {
				t.Fatal("wrong timestamp fallback")
			}
		})
	}
}

func TestTimedRepairBoundedDuringBurstTrain(t *testing.T) {
	const gap = time.Second / 8000
	const rtt = 240 * time.Millisecond
	now := time.Now()
	s := quic.ConnectionStats{MinRTT: rtt, SmoothedRTT: rtt, MeanDeviation: time.Millisecond}
	f := historySender(&s)
	f.timed = new(timedRepair)
	q := new(wireQueue)
	// Send through two complete history rotations. Repeated callbacks
	// may overlap, including the same send stamp in two loss samples.
	p := make([]byte, 900)
	stopped := false
	for i := range 8000 {
		s.PacketsSent++
		if i > int(rtt/gap) && i%17 == 0 {
			s.PacketsLost += 3
			f.cc.pairs.Add(2)
			if i%3 != 0 {
				f.cc.lostAt.Store(int64(monotime.FromTime(now.Add(-rtt))))
			}
		}
		stall := i%300 < 40
		if stall {
			f.early.pauseUntil = now.Add(2 * minPause)
		}
		before := f.metrics.repairSent.Load()
		if err := f.sendAt(q, p, now); err != nil {
			t.Fatal(err)
		}
		sent := f.metrics.repairSent.Load() - before
		if sent > 1 || (stall && sent != 0) {
			t.Fatalf("unexpected repairs at %d: %d", i, sent)
		}
		stopped = stopped || (stall && !f.early.priority.empty())
		now = now.Add(gap)
	}
	m := f.metrics.snapshot()
	if !stopped || m.TimedShards == 0 || m.TimedShards != m.RepairSent ||
		m.TimedShards > 2*maxTimedGroups*m.TimedRecalls || 5*m.ExtraBytes > 8000*uint64(len(p)+1) {
		t.Fatalf("repair budget: %+v", m)
	}
	seen := make(map[[fecHeader]byte]bool)
	for _, wire := range q.packets {
		if wire[0] == 0 {
			continue
		}
		key := [fecHeader]byte(wire)
		if seen[key] {
			t.Fatal("duplicate group and shard", key)
		}
		seen[key] = true
	}
	// No saved priority, timestamp or spare pacing opportunity crosses
	// an idle boundary. Counter rollback also clears a live hint.
	for _, idle := range []bool{true, false} {
		f.timed.last, f.timed.active, f.timed.spare = now.Add(-rtt), true, 5
		f.early.priority.set(1)
		f.early.pending.set(1)
		if idle {
			now = now.Add(fecMaxSpan + time.Millisecond)
		} else {
			s.PacketsSent = 0
		}
		if err := f.sendAt(q, p, now); err != nil {
			t.Fatal(err)
		}
		if !f.early.pending.empty() || !f.early.priority.empty() || *f.timed != (timedRepair{}) {
			t.Fatalf("stale state after reset, idle=%v", idle)
		}
	}
}
