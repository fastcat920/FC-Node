package fcnv3

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	http "github.com/metacubex/http"
	"github.com/metacubex/quic-go"
)

func TestRepairHistoryNeedsExactBilateralOffer(t *testing.T) {
	for _, peer := range []string{"", ExperimentA, ExperimentB, ExperimentC, ExperimentD, ExperimentE, ExperimentF, ExperimentG, ExperimentH, ExperimentI, ExperimentJ, ExperimentK, ExperimentL} {
		h := http.Header{}
		setRepairHeaders(h, peer, allowsDual(peer))
		for _, local := range []string{ExperimentD, ExperimentE, ExperimentF, ExperimentG, ExperimentH, ExperimentI, ExperimentJ, ExperimentK, ExperimentL} {
			profile, dual := repairProfile(local, h)
			want := ExperimentC
			if peer == ExperimentD || peer == ExperimentE || peer == ExperimentF || peer == ExperimentG || peer == ExperimentH || peer == ExperimentI || peer == ExperimentJ || peer == ExperimentK || peer == ExperimentL {
				want = local
			}
			if profile != want || dual != allowsDual(peer) {
				t.Fatalf("bad negotiation %q/%q: %q %v", local, peer, profile, dual)
			}
		}
		for _, local := range []string{"", ExperimentA, ExperimentB, ExperimentC} {
			negotiated, ok := repairProfile(local, h)
			if negotiated != local || ok != (allowsDual(local) && allowsDual(peer)) {
				t.Fatal("changed legacy negotiation")
			}
		}
	}
	for _, local := range []string{ExperimentD, ExperimentE, ExperimentF, ExperimentG, ExperimentH, ExperimentI, ExperimentJ, ExperimentK, ExperimentL} {
		for _, values := range [][]string{nil, {historyOffer, historyOffer}, {"unknown"}, {"v32-64"}, {"v32-128"}, {historyOffer + ", other"}} {
			h := http.Header{}
			setRepairHeaders(h, ExperimentD, true)
			h[http.CanonicalHeaderKey(historyHeader)] = values
			if p, dual := repairProfile(local, h); p != ExperimentC || !dual {
				t.Fatal("ambiguous history header")
			}
		}
		for _, missing := range []string{v31Header, dualHeader} {
			h := http.Header{}
			setRepairHeaders(h, ExperimentD, true)
			h.Del(missing)
			if p, dual := repairProfile(local, h); p != ExperimentC || dual {
				t.Fatal("history without dual negotiation")
			}
		}
	}
}

func historySender(s *quic.ConnectionStats) *datagramFEC {
	f := &datagramFEC{
		metrics: new(fecCounters), stats: func() quic.ConnectionStats { return *s },
		quality: &qualityWindow{early: true}, early: new(earlyRepair), dual: true, cc: new(meteredController)}
	f.observe(time.Unix(123, 0))
	return f
}

func TestHistoryCleanAndSparse(t *testing.T) {
	for _, tc := range []struct {
		name    string
		n, size int
		period  time.Duration
		active  bool
	}{
		{"short", trainPackets - 1, 900, time.Millisecond, false},
		{"small", 512, 96, time.Millisecond, false},
		{"infrequent", 512, 900, 20 * time.Millisecond, false},
		{"sustained", 2048, 900, time.Millisecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := quic.ConnectionStats{MinRTT: 30 * time.Millisecond, SmoothedRTT: 31 * time.Millisecond}
			f := historySender(&s)
			q := new(wireQueue)
			for i := range tc.n {
				s.PacketsSent++
				if err := f.sendAt(q, bytes.Repeat([]byte{byte(i)}, tc.size), time.Unix(123, 0).Add(tc.period*time.Duration(i))); err != nil {
					t.Fatal(err)
				}
				if len(q.packets) != i+1 || (q.packets[i][0] == dualContext) != (tc.active && i+1 >= trainPackets) {
					t.Fatalf("unsolicited repair or wrong framing at %d", i)
				}
			}
			stats := f.metrics.snapshot()
			if stats.RepairSent != 0 || stats.ExtraBytes != stats.Protected*(fecHeader-1) || (stats.Protected != 0) != tc.active {
				t.Fatal(stats)
			}
			if !tc.active && f.early.saved != nil {
				t.Fatal("short, small or sparse traffic allocated history")
			}
			if tc.active {
				if f.early.saved == nil {
					t.Fatal("missing history")
				}
				seen := map[*fecGroup]bool{}
				for _, s := range f.early.saved {
					if s.group == nil {
						continue
					}
					if seen[s.group] {
						t.Fatal("aliased history slot")
					}
					seen[s.group] = true
				}
				if len(seen) < 32 || len(seen) > 64 {
					t.Fatalf("expected limited retention for 1,000 packets/s, got %d groups", len(seen))
				}
				for _, b := range f.tx {
					if b != nil && seen[b] {
						t.Fatal("live transmit group aliases history")
					}
				}
			}
		})
	}
}

func TestHistoryRepairsFirstBurstAcrossWrap(t *testing.T) {
	for _, n := range []int{2, 3, 5, 6} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			const first = 70
			s := quic.ConnectionStats{MinRTT: 60 * time.Millisecond, SmoothedRTT: 60 * time.Millisecond}
			f := historySender(&s)
			f.seq = ^uint32(1)
			q := new(wireQueue)
			payloads := make([][]byte, 175)
			for i := range payloads {
				if i == first+60 {
					s.PacketsLost = uint64(n)
					f.cc.pairs.Store(uint64(n - 1))
				}
				s.PacketsSent++
				payloads[i] = bytes.Repeat([]byte{byte(i)}, 900+i%12)
				if err := f.sendAt(q, payloads[i], time.Unix(123, 0).Add(time.Duration(i)*time.Millisecond)); err != nil {
					t.Fatal(err)
				}
				if i == first+60 && f.metrics.deferredSent.Load() != 1 {
					t.Fatal("did not start on the first confirmed feedback")
				}
			}
			var input [][]byte
			source, total := 0, 0
			for _, w := range q.packets {
				total += len(w)
				if w[0] == 0 || int(w[1]&15) < int(w[1]>>4) {
					i := source
					source++
					if i >= first && i < first+n {
						continue
					}
				}
				input = append(input, w)
			}
			rx := checkDelivery(t, payloads, input, len(payloads))
			if rx.metrics.recovered.Load() != uint64(n) || source != len(payloads) || f.metrics.deferredSent.Load() == 0 {
				t.Fatal("did not recover first burst")
			}
			base := 0
			for _, p := range payloads {
				base += 1 + len(p)
			}
			if (total-base)*5 > base || uint64(total-base) != f.metrics.extraBytes.Load() {
				t.Fatal("wrong wire budget")
			}
		})
	}
}

func TestHistoryEarlyBoundaryAndDrain(t *testing.T) {
	now := time.Unix(123, 0)
	w := qualityWindow{early: true}
	var loss lossWindow
	s := quic.ConnectionStats{MinRTT: 100 * time.Millisecond, SmoothedRTT: 100 * time.Millisecond}
	w.observe(&loss, now, s, 0)
	s.PacketsSent, s.PacketsLost = 16, 1
	w.observe(&loss, now, s, 0)
	if loss.group != 0 {
		t.Fatal("isolated loss activated repair")
	}
	s.PacketsSent, s.PacketsLost = 17, 2
	w.observe(&loss, now, s, 1)
	if loss.group == 0 || loss.burst == 0 {
		t.Fatal("split pair was delayed")
	}
	s.SmoothedRTT = 160 * time.Millisecond
	s.PacketsSent += 16
	w.observe(&loss, now, s, 1)
	if loss.group != 0 || w.drain == 0 {
		t.Fatal("failed to yield to congestion")
	}
	w.observe(&loss, now.Add(6*time.Second), s, 1)
	if !w.early || loss.group != 0 {
		t.Fatal("bad idle reset")
	}
}

func TestHistoryFirstFeedbackAtEveryLanePosition(t *testing.T) {
	const width = 3 * dualK
	const rtt = 60 * time.Millisecond
	for offset := range width {
		s := quic.ConnectionStats{MinRTT: rtt, SmoothedRTT: rtt}
		f := historySender(&s)
		q := new(wireQueue)
		feedback := trainPackets + 3*width - 1 + offset
		for i := 0; i <= feedback; i++ {
			if i == feedback {
				s.PacketsLost = 3
				f.cc.pairs.Store(2)
			}
			s.PacketsSent++
			if err := f.sendAt(q, make([]byte, 900), time.Unix(123, 0).Add(time.Duration(i)*time.Millisecond)); err != nil {
				t.Fatal(err)
			}
		}
		if f.metrics.deferredSent.Load() != 1 || len(q.packets) != feedback+2 {
			t.Fatalf("offset %d: wanted one deferred shard immediately, got %+v", offset, f.metrics.snapshot())
		}
	}
}

func TestHistoryHighRateBurst(t *testing.T) {
	for _, tc := range []struct {
		rate, delay int
	}{{4000, 150}, {4000, 240}, {8000, 150}, {8000, 240}, {8000, 300}} {
		t.Run(fmt.Sprintf("%dpps-%dms", tc.rate, tc.delay), func(t *testing.T) {
			verifyHistoryHighRateBurst(t, time.Second/time.Duration(tc.rate), time.Duration(tc.delay)*time.Millisecond)
		})
	}
}

func verifyHistoryHighRateBurst(t *testing.T, gap, rtt time.Duration) {
	const first, burst = 911, 6
	const count = 3900
	s := quic.ConnectionStats{MinRTT: rtt, SmoothedRTT: rtt, MeanDeviation: time.Millisecond}
	f := historySender(&s)
	f.seq = ^uint32(95)
	q := new(wireQueue)
	p := make([]byte, 900)
	for i := range count {
		if i == first+int(rtt/gap) {
			s.PacketsLost = burst
			f.cc.pairs.Store(burst - 1)
		}
		s.PacketsSent++
		binary.BigEndian.PutUint32(p, uint32(i))
		if err := f.sendAt(q, p, time.Unix(123, 0).Add(time.Duration(i)*gap)); err != nil {
			t.Fatal(err)
		}
	}
	rx := historySender(&s)
	filtered := new(wireQueue)
	var late [][]byte
	for _, w := range q.packets {
		if w[0] == dualContext && int(w[1]&15) < int(w[1]>>4) {
			i := binary.BigEndian.Uint32(w[fecHeader:])
			if i >= first && i < first+burst {
				late = append(late, w)
				continue
			}
		}
		filtered.packets = append(filtered.packets, w)
	}
	if len(late) != burst {
		t.Fatal("test did not drop the intended group")
	}
	// Redeliver every missing original after repair. Even if the sums
	// have been recycled, the application must see each payload once.
	filtered.packets = append(filtered.packets, late...)
	seen := make(map[uint32]bool)
	for {
		data, err := rx.receive(t.Context(), filtered, nil)
		if err == io.EOF {
			break
		}
		if err != nil || len(data) != len(p) {
			t.Fatalf("read error %v, size %d", err, len(data))
		}
		id := binary.BigEndian.Uint32(data)
		if id >= count || seen[id] || !bytes.Equal(data[4:], p[4:]) {
			t.Fatalf("invalid or duplicate datagram %d", id)
		}
		seen[id] = true
	}
	if len(seen) != count || rx.metrics.recovered.Load() != burst || rx.metrics.invalid.Load() != 0 {
		t.Fatalf("incomplete first-burst repair: %d %+v", len(seen), rx.metrics.snapshot())
	}
	for _, open := range rx.rx.history.open {
		if open != nil && open.mask&(1<<open.k-1) == 1<<open.k-1 {
			t.Fatal("retained completed receive group")
		}
	}
}

func TestHistoryExpiredAndOutOfWindow(t *testing.T) {
	now := time.Unix(123, 0)
	e := &earlyRepair{warm: true, last: now}
	b := &fecGroup{start: now.Add(-time.Millisecond)}
	b.reset(4, dualK, true)
	e.remember(b, now)
	e.recall(now.Add(30*time.Millisecond), 30*time.Millisecond, 4+historyWindow)
	if e.pending.empty() {
		t.Fatal("oldest valid group skipped")
	}
	e.recall(now.Add(30*time.Millisecond), 30*time.Millisecond, 5+historyWindow)
	if !e.pending.empty() {
		t.Fatal("repaired evicted group")
	}
	e.recall(now.Add(maxRecallAge+1), maxRecallAge, 5)
	if !e.pending.empty() {
		t.Fatal("late repair")
	}
	e.recall(now.Add(30*time.Millisecond), 30*time.Millisecond, 5)
	e.sample(now.Add(time.Second), 900, false)
	if e.warm || !e.pending.empty() || e.saved != nil {
		t.Fatal("idle history retained")
	}
}

func TestHistoryPrioritizesLikelyLossAcrossWords(t *testing.T) {
	f := historySender(&quic.ConnectionStats{})
	e := f.early
	e.warm, e.stable = true, true
	const rtt = 200 * time.Millisecond
	at := time.Unix(123, 0)
	for _, tc := range []struct {
		id    uint32
		delta time.Duration
	}{{63, -32}, {64, -10}, {129, 8}, {255, 32}} {
		end := at.Add(tc.delta * time.Millisecond)
		b := &fecGroup{start: end.Add(-time.Millisecond), sourceBytes: 901 * dualK}
		b.reset(tc.id, dualK, true)
		for i := range dualK {
			b.add(make([]byte, 900), 900, i)
		}
		e.remember(b, end)
	}
	f.seq = 256
	now := at.Add(rtt)
	e.recall(now, rtt, f.seq)
	q := new(wireQueue)
	for i, want := range []uint32{64, 64, 129, 129, 63, 63, 255, 255} {
		e.flush(f, q, now)
		if len(q.packets) != i+1 || binary.BigEndian.Uint32(q.packets[i][2:6]) != want {
			t.Fatalf("repair %d, want one shard of group %d", i, want)
		}
	}
	if !e.pending.empty() || !e.priority.empty() {
		t.Fatal("spent groups remained scheduled")
	}
}

func TestHistorySlotReuseCannotResendExpiredParity(t *testing.T) {
	now := time.Unix(123, 0)
	e := new(earlyRepair)
	b := &fecGroup{start: now}
	b.reset(255, dualK, true)
	e.remember(b, now)
	e.recall(now.Add(time.Millisecond), time.Millisecond, 256)
	if !e.pending.has(255) || !e.priority.has(255) {
		t.Fatal("last slot was not scheduled")
	}
	next := &fecGroup{}
	next.reset(271, dualK, true)
	if e.remember(next, now.Add(maxRecallAge+1)) != b || b.k != 0 {
		t.Fatal("expired buffer not available for reuse")
	}
	if !e.priority.empty() || !e.pending.empty() || e.saved[255].group != nil || e.saved[15].group != next {
		t.Fatal("stale slot still refers to recycled buffer")
	}
}

func TestHistoryQueueYieldsOnlyOptionalRepairs(t *testing.T) {
	now := time.Unix(123, 0)
	s := quic.ConnectionStats{MinRTT: 150 * time.Millisecond, SmoothedRTT: 163 * time.Millisecond}
	f := historySender(&s)
	q := new(wireQueue)
	b := &fecGroup{}
	b.reset(1, dualK, true)
	for i := range dualK {
		b.add(make([]byte, 900), 900, i)
		b.sourceBytes += 901
	}
	if f.emit(q, b, 0, 2) || len(q.packets) != 0 || f.metrics.repairSkipped.Load() != 2 {
		t.Fatal("repair consumed the remaining capacity")
	}
	if err := f.sendAt(q, make([]byte, 900), now); err != nil || len(q.packets) != 1 {
		t.Fatal("queue pressure blocked an original", err)
	}
	s.SmoothedRTT = 162 * time.Millisecond
	f.observe(now.Add(time.Millisecond))
	if f.early.yieldRepair {
		t.Fatal("queue did not release the repair budget")
	}
	s.SmoothedRTT = 163 * time.Millisecond
	s.PacketsSent, s.PacketsLost = 2, 2
	f.cc.pairs.Store(1)
	f.observe(now.Add(2 * time.Millisecond))
	if f.quality.interleave == 0 || !f.emit(q, b, 0, 2) || len(q.packets) != 3 {
		t.Fatal("moderate queue suppressed a confirmed burst")
	}
}

func TestHistoryMixedBudgetAndRejectedShard(t *testing.T) {
	for _, reject := range []bool{true, false} {
		b := &fecGroup{}
		b.reset(1, dualK, true)
		for i := range dualK {
			p := make([]byte, 530+i%2*370)
			b.add(p, uint16(len(p)), i)
			b.sourceBytes += 1 + len(p)
		}
		f := historySender(&quic.ConnectionStats{})
		f.seq = 2
		now := time.Unix(123, 0)
		b.start = now.Add(-time.Millisecond)
		e := f.early
		e.remember(b, now)
		e.recall(now.Add(10*time.Millisecond), 10*time.Millisecond, f.seq)
		q := new(wireQueue)
		if reject {
			q.errAt = 1
		}
		for range 3 {
			e.flush(f, q, now.Add(10*time.Millisecond))
		}
		if !e.pending.empty() || f.metrics.repairSkipped.Load() != 1 || (len(q.packets) == 0) != reject || len(q.packets) > 1 {
			t.Fatal("retried optional failure or exceeded mixed budget")
		}
		if !reject && binary.BigEndian.Uint32(q.packets[0][2:6]) != 1 {
			t.Fatal("wrong deferred group")
		}
	}
}

func TestHistorySerializesConcurrentSend(t *testing.T) {
	f := historySender(&quic.ConnectionStats{})
	q := new(wireQueue)
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Go(func() {
			for range 80 {
				if err := f.send(q, bytes.Repeat([]byte{byte(worker)}, 900)); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if len(q.packets) != 640 {
		t.Fatal("lost clean originals")
	}
	q.errAt = len(q.packets) + 1
	if err := f.send(q, make([]byte, 900)); err != io.ErrShortWrite {
		t.Fatal("original error suppressed", err)
	}
}

func TestHistoryFirstFeedbackCanEndShortPauseOnly(t *testing.T) {
	now := time.Unix(123, 0)
	for _, tc := range []struct{ warm, stable bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		e := earlyRepair{warm: tc.warm, stable: tc.stable}
		if !e.backpressure(now, 1500*time.Microsecond) {
			t.Fatal("short pacing wait ignored", tc)
		}
		e.recall(now, 150*time.Millisecond, 1)
		if eligible := !now.Before(e.pauseUntil); eligible != (tc.warm && tc.stable) {
			t.Fatal("wrong cooldown after loss feedback", tc)
		}
		e.backpressure(now, 30*time.Millisecond)
		e.recall(now, 150*time.Millisecond, 2)
		if e.pauseUntil != now.Add(80*time.Millisecond) {
			t.Fatal("long cooldown released under sustained pressure", tc)
		}
	}
}

func TestHistoryBackpressureSkipsOnlyRepairsAndResumes(t *testing.T) {
	s := quic.ConnectionStats{MinRTT: 100 * time.Millisecond, SmoothedRTT: 100 * time.Millisecond}
	f := historySender(&s)
	q := new(wireQueue)
	start := time.Unix(123, 0)
	f.early.last = start
	f.early.warm = true
	f.quality.interleave = 10
	f.loss.group, f.loss.burst = 6, 10
	if f.early.backpressure(start, 50*time.Microsecond) || !f.early.backpressure(start, 30*time.Millisecond) {
		t.Fatal("invalid backpressure threshold")
	}
	if f.early.backpressure(start, 2*time.Millisecond) || f.early.pauseUntil != start.Add(80*time.Millisecond) {
		t.Fatal("unbounded or shortened cooldown")
	}
	for i := range 2 * 3 * dualK {
		when := start.Add(time.Duration(i) * time.Millisecond)
		if i >= 3*dualK {
			when = when.Add(48 * time.Millisecond)
		}
		if err := f.sendAt(q, bytes.Repeat([]byte{byte(i)}, 900), when); err != nil {
			t.Fatal(err)
		}
		if i < 3*dualK && len(q.packets) != i+1 {
			t.Fatal("original blocked or parity emitted while congested")
		}
	}
	stats := f.metrics.snapshot()
	if stats.RepairSent != 6 || stats.RepairSkipped != 6 || int(stats.Protected) != 6*dualK {
		t.Fatal(stats)
	}
}
