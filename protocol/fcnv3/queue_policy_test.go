package fcnv3

import (
	"context"
	"encoding/binary"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	http "github.com/metacubex/http"
	"github.com/metacubex/quic-go"
)

func TestQueueRoleAndFallback(t *testing.T) {
	for _, tc := range []struct {
		client, server, offer string
		clientTrain           bool
	}{
		{"L", "L", queueOffer, true}, {"L", "K", relayPacingOffer, true}, {"K", "L", relayPacingOffer, true},
		{"J", "L", relayPacingOffer, true}, {"L", "J", relayPacingOffer, true},
		{"L", "I", "", false}, {"I", "L", relayPacingOffer, false}, {"L", "C", "", false}, {"C", "L", "", false},
	} {
		t.Run(tc.client+tc.server, func(t *testing.T) {
			clientTrains, relayTrains := 0, 0
			path := func(profile string, mark *int) pathMeter {
				var p pathMeter
				if UsesTimedRepair(profile) {
					p.train = func() { *mark++ }
				}
				if profile == ExperimentK {
					p.ramp = func() { t.Fatal("K pacing leaked into a mixed connection") }
				}
				return p
			}
			client, server := path(tc.client, &clientTrains), path(tc.server, &relayTrains)
			req, res := http.Header{}, http.Header{}
			setRepairHeaders(req, tc.client, allowsDual(tc.client))
			client.offerRamp(tc.client, req)
			profile, dual := repairProfile(tc.server, req)
			setRepairHeaders(res, profile, dual)
			tx, rx := &datagramFEC{metrics: &fecCounters{}}, &datagramFEC{metrics: &fecCounters{}}
			server.negotiateTrain(profile, req, res, true, rx)
			local, _ := repairProfile(tc.client, res)
			client.negotiateTrain(local, req, res, false, tx)
			if rx.train != nil {
				rx.train()
			}
			if tx.train != nil {
				tx.train()
			}
			if res.Get(relayPacingHeader) != tc.offer || (clientTrains == 1) != tc.clientTrain || (relayTrains == 1) != (tc.offer != "") {
				t.Fatal("unexpected fallback", res, clientTrains, relayTrains)
			}
			both := tc.offer == queueOffer
			if tx.handoff != both || (tx.backlog != nil) != both || tx.prioritizeReplies || rx.handoff || rx.backlog != nil || rx.prioritizeReplies != both {
				t.Fatal("crossed queue directions")
			}
			for _, f := range []*datagramFEC{tx, rx} {
				s := f.metrics.snapshot()
				if (s.QueueNegotiated == 1) != both || s.RampNegotiated != 0 || f.queued != nil || f.drain != nil {
					t.Fatal("incorrect negotiated policy", s)
				}
			}
		})
	}
}

func TestQueueRejectsUnpairedOrAmbiguous(t *testing.T) {
	p := pathMeter{train: func() {}}
	for _, values := range [][]string{nil, {""}, {"queue-v2"}, {queueOffer, queueOffer}, {queueOffer, rampOffer}, {queueOffer + ", " + queueOffer}} {
		for _, badRequest := range []bool{false, true} {
			req, res := http.Header{}, http.Header{}
			req.Set(relayPacingHeader, queueOffer)
			res.Set(relayPacingHeader, queueOffer)
			if badRequest {
				req[relayPacingHeader] = values
			} else {
				res[relayPacingHeader] = values
			}
			f := &datagramFEC{metrics: &fecCounters{}}
			p.negotiateTrain(ExperimentL, req, res, false, f)
			if f.handoff || f.train != nil || f.backlog != nil || f.metrics.queueNegotiated.Load() != 0 {
				t.Fatal("accepted", values)
			}
			if badRequest {
				p.negotiateTrain(ExperimentL, req, res, true, f)
				if f.prioritizeReplies || res.Get(relayPacingHeader) != relayPacingOffer {
					t.Fatal("did not fall back to J", values)
				}
			}
		}
	}
	request := http.Header{}
	var idle pathMeter
	idle.offerRamp(ExperimentL, request)
	if len(request) != 0 {
		t.Fatal("advertised without an active controller")
	}
}

func TestQueueHandoffLease(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, capable := range []bool{true, false} {
		f := &datagramFEC{metrics: &fecCounters{}, train: func() {}, bufferBursts: true, handoff: true}
		life, stop := context.WithCancel(ctx)
		slots := make(chan struct{}, 1)
		src := new(handoffSource)
		var receiver datagramReceiver = src
		if !capable {
			receiver = &src.reservableSource
		}
		fillTrain(f.replyBurstReader(life, receiver), slots)
		s := f.metrics.snapshot()
		if (s.ReceiveHandoffs == 1) != capable || s.BurstReservations != 1 || src.refs.Load() != 1 || (src.paced.Load() == 1) != capable {
			stop()
			t.Fatal("wrong lease", s)
		}
		stop()
		waitForBurstSlot(t, slots)
		if src.refs.Load() != 0 || src.paced.Load() != 0 {
			t.Fatal("leaked handoff")
		}
	}
}

func TestQueueAgedRepliesYieldToOriginals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := historySender(&quic.ConnectionStats{MinRTT: 240 * time.Millisecond, SmoothedRTT: 240 * time.Millisecond})
		f.timed = new(timedRepair)
		f.prioritizeReplies = true
		send := adaptiveSender(func([]byte) error { return nil })
		offer := func(wait time.Duration) {
			t.Helper()
			if err := f.sendQueued(send, make([]byte, 900), wait); err != nil {
				t.Fatal(err)
			}
		}
		for range 5 * trainPackets {
			offer(0)
		}
		f.timed.mark(f, 0)
		for range 2*trainPackets - 1 {
			offer(replyMaxAge / 4)
		}
		if f.metrics.repairSent.Load() != 0 || f.metrics.replyDeferrals.Load() != 2*trainPackets-1 {
			t.Fatal("wrong queue priority")
		}
		offer(replyMaxAge / 4)
		if f.metrics.repairSent.Load() != 1 || f.replyPhase != 0 {
			t.Fatal("repair starved")
		}
		offer(replyMaxAge/4 - time.Nanosecond)
		if f.metrics.repairSent.Load() != 2 || f.replyAged || f.replyPhase != 0 {
			t.Fatal("fresh queue still limited")
		}
	})
}

func TestQueueExactHintsAndSharedStreamIsolation(t *testing.T) {
	stats := &quic.ConnectionStats{MinRTT: 240 * time.Millisecond, SmoothedRTT: 240 * time.Millisecond, LatestRTT: 240 * time.Millisecond}
	p := pathMeter{losses: new(groupLossLog)}
	recorder := &lossReporter{log: p.losses}
	now := time.Unix(873, 0)
	makeSender := func(stream quic.StreamID) *datagramFEC {
		f := historySender(stats)
		f.timed = new(timedRepair)
		f.handoff = true
		p.followGroups(f, stream)
		for i := 0; i < 120; i++ {
			if err := f.sendAt(adaptiveSender(func([]byte) error { return nil }), make([]byte, 900), now); err != nil {
				t.Fatal(err)
			}
		}
		return f
	}
	first, other := makeSender(4), makeSender(8)
	q := new(wireQueue)
	send := func(f *datagramFEC) {
		t.Helper()
		now = now.Add(125 * time.Microsecond)
		if err := f.sendAt(q, make([]byte, 900), now); err != nil {
			t.Fatal(err)
		}
	}
	recorder.OnFCNGroupLoss(1, dualK<<4|1, 0)
	recorder.OnFCNGroupLoss(1, dualK<<4|1, 0)
	recorder.OnFCNGroupLoss(1, dualK<<4|dualK, 1)
	recorder.OnFCNGroupLoss(1, dualK<<4|dualK+1, 2)
	recorder.OnFCNGroupLoss(1, 6<<4|2, 1)
	recorder.OnFCNGroupLoss(1, dualK<<4|5, first.seq+1)
	send(other)
	send(first)
	send(first)
	if other.metrics.repairSent.Load() != 0 || first.metrics.repairSent.Load() != 1 || first.metrics.groupHints.Load() != 1 ||
		first.metrics.repairDeferrals.Load() != 1 || len(q.packets) != 4 || q.packets[2][1]&15 != dualK ||
		binary.BigEndian.Uint32(q.packets[2][2:6]) != 0 {
		t.Fatal("wrong original loss, group or stream", first.metrics.snapshot())
	}
	recorder.OnFCNGroupLoss(1, dualK<<4|2, 0)
	send(first)
	send(first)
	if first.metrics.repairSent.Load() != 2 || len(q.packets) != 7 || q.packets[5][1]&15 != dualK+1 {
		t.Fatal("late Q was not issued once")
	}
	recorder.OnFCNGroupLoss(1, dualK<<4|3, 0)
	send(first)
	if first.metrics.repairSent.Load() != 2 {
		t.Fatal("exceeded two-shard budget")
	}
	for i := 0; i <= len(p.losses.items); i++ {
		recorder.OnFCNGroupLoss(2, dualK<<4, 1)
	}
	send(first)
	if first.groups.exact || first.metrics.hintOverruns.Load() != 1 {
		t.Fatal("incomplete journal did not fall back to J")
	}
	send(first)
	if !first.groups.exact {
		t.Fatal("no recovery after overflow")
	}
	now = now.Add(fecMaxSpan + time.Millisecond)
	send(first)
	if first.groups.exact || first.groups.members != nil {
		t.Fatal("idle flow retained loss hints")
	}
}

func TestQueueConcurrentLossJournal(t *testing.T) {
	l := new(groupLossLog)
	r := lossReporter{log: l}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(stream uint64) {
			defer wg.Done()
			f := &datagramFEC{early: new(earlyRepair), timed: new(timedRepair), metrics: new(fecCounters), seq: 2}
			c := lossCursor{log: l, stream: stream, dense: true}
			for range 1000 {
				r.OnFCNGroupLoss(stream, dualK<<4|byte(stream), 1)
				c.collect(f, time.Now())
				if c.members != nil && c.members[1].mask != 1<<stream {
					t.Error("other stream entered cursor")
					return
				}
			}
		}(uint64(i))
	}
	wg.Wait()
	if l.total.Load() != 4000 {
		t.Fatal("dropped journal entries")
	}
}

// An ACK can come back before a lane closes. A second application stream
// may already have advanced the shared journal when we finish that lane.
func TestQueueOpenGroupWrapAndExpiry(t *testing.T) {
	now := time.Unix(125, 0)
	log := new(groupLossLog)
	report := lossReporter{log: log}
	c := &lossCursor{log: log, stream: 7, dense: true}
	f := &datagramFEC{seq: 1, metrics: &fecCounters{}, early: &earlyRepair{}, timed: &timedRepair{}, quality: &qualityWindow{}, groups: c}
	id := ^uint32(0)
	for _, group := range []uint32{id, f.seq, f.seq - historyWindow - 1} {
		report.OnFCNGroupLoss(7, dualK<<4|4, group)
	}
	if !c.collect(f, now) || c.wanted(id) != 1 || f.metrics.groupHints.Load() != 1 || !f.early.pending.empty() {
		t.Fatal("incomplete group was lost, aliased or sent early")
	}

	closeGroup := func(id uint32, when time.Time) {
		b := &fecGroup{start: when, sourceBytes: dualK * 901}
		b.reset(id, dualK, true)
		b.width = 900
		f.early.remember(b, when)
		f.timed.closed(f, b)
	}
	closeGroup(id, now)
	if !f.early.priority.has(id % historyWindow) {
		t.Fatal("open group hint was not preserved")
	}
	q := new(wireQueue)
	f.flushDeferred(q, now)
	if len(q.packets) != 1 || binary.BigEndian.Uint32(q.packets[0][2:6]) != id || !f.early.pending.empty() {
		t.Fatal("wrong repair after rollover")
	}
	report.OnFCNGroupLoss(7, dualK<<4|5, id)
	late := now.Add(maxRecallAge + time.Millisecond)
	c.collect(f, late)
	f.flushDeferred(q, late)
	if len(q.packets) != 1 || !f.early.pending.empty() {
		t.Fatal("an expired repair was sent")
	}
	next := id + historyWindow
	f.seq = next + 1
	closeGroup(next, late)
	report.OnFCNGroupLoss(7, dualK<<4|1, id)
	c.collect(f, late)
	if c.wanted(next) != 0 || !f.early.pending.empty() {
		t.Fatal("slot reused an old generation")
	}
}

func TestQueueReporterPreservesLossCallbacks(t *testing.T) {
	cc := &testLossClock{at: 12345}
	report := lossReporter{meteredController: &meteredController{CongestionControlEx: cc, clock: cc}, log: new(groupLossLog)}
	report.OnFCNGroupLoss(0, dualK<<4, 1)
	if cc.calls != 0 || report.lost.Load() != 0 {
		t.Fatal("local hint changed the congestion controller")
	}
	report.OnCongestionEvent(30, 900, 8100)
	report.OnCongestionEvent(31, 900, 7200)
	if report.lostAt.Load() != 12345 || report.pairs.Load() != 1 || report.lost.Load() != 2 || cc.calls != 2 {
		t.Fatal("loss decision was not delivered exactly once")
	}
}

func TestQueueCountsOnlySuccessfulDeliveries(t *testing.T) {
	originals, data := dualTestPackets(t)
	f := dualTestFEC()
	f.backlog = new(submitPressure)
	// Include an unknown context, one repeated frame, two missing
	// originals and both repair shards. Some data returns via rx.pending.
	q := &wireQueue{packets: [][]byte{append([]byte{9}, make([]byte, 300)...), data[0]}}
	q.packets = append(q.packets, data[:dualK-2]...)
	q.packets = append(q.packets, data[dualK:]...)
	var want uint64
	for _, p := range originals {
		want += uint64(len(p) + fecHeader)
	}
	for range originals {
		if _, err := f.receive(t.Context(), q, nil); err != nil {
			t.Fatal(err)
		}
	}
	if f.metrics.recovered.Load() != 2 || f.backlog.returned.Load() != want {
		t.Fatal("wrong feedback from duplicate or recovered packets", f.metrics.snapshot(), f.backlog.returned.Load(), want)
	}
	q.packets = [][]byte{{0, 9}, make([]byte, MaxUDPPayload+2), make([]byte, 301)}
	for range 2 {
		if _, err := f.receive(t.Context(), q, nil); err != nil {
			t.Fatal(err)
		}
	}
	if f.backlog.returned.Load() != want+300+fecHeader {
		t.Fatal("unrelated short or invalid data entered feedback")
	}
}
