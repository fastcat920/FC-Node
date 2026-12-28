package fcnv3

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	http "github.com/metacubex/http"
	"github.com/metacubex/quic-go"
)

type rampObserver struct {
	testCC
	drains int
}

func (c *rampObserver) ObserveDatagramDrain() { c.drains++ }
func (c *rampObserver) ObserveQueuedReplies() {}

type handoffSource struct {
	reservableSource
	paced atomic.Int32
}

func (s *handoffSource) ReservePacedDatagramBurst() func() {
	release := s.ReserveDatagramBurst()
	if release == nil {
		return nil
	}
	s.paced.Add(1)
	return func() { s.paced.Add(-1); release() }
}

func TestRampReceiveHandoffScope(t *testing.T) {
	for _, active := range []bool{false, true} {
		for _, receiver := range []bool{false, true} {
			func() {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				f := datagramFEC{bufferBursts: true, metrics: &fecCounters{}, train: func() {}}
				if active {
					f.drain = func() {}
				}
				src := new(handoffSource)
				slots := make(chan struct{}, 1)
				r := f.burstReader(ctx, src)
				if receiver {
					r = f.replyBurstReader(ctx, src)
				}
				fillTrain(r, slots)
				if (src.paced.Load() == 1) != (active && receiver) || src.refs.Load() != 1 || len(slots) != 1 {
					t.Fatal("wrong handoff or more than one reservation", active, receiver)
				}
				cancel()
				waitForBurstSlot(t, slots)
				if src.paced.Load() != 0 || src.refs.Load() != 0 {
					t.Fatal("leaked reservation")
				}
			}()
		}
	}
}

func TestRampNegotiationAndFallback(t *testing.T) {
	for _, tc := range []struct {
		client, server                 string
		clientK, serverK               bool
		wantClient, wantServer, header string
	}{
		{ExperimentK, ExperimentK, true, true, "K", "K", rampOffer},
		{ExperimentK, ExperimentJ, true, false, "J", "J", relayPacingOffer},
		{ExperimentJ, ExperimentK, false, true, "J", "J", relayPacingOffer},
		{ExperimentK, ExperimentK, false, true, "J", "J", relayPacingOffer},
		{ExperimentK, ExperimentK, true, false, "J", "J", relayPacingOffer},
		{ExperimentJ, ExperimentJ, false, false, "J", "J", relayPacingOffer},
		{ExperimentK, ExperimentI, true, false, "", "", ""},
		{ExperimentI, ExperimentK, false, true, "", "J", relayPacingOffer},
		{ExperimentC, ExperimentK, false, true, "", "", ""},
		{ExperimentK, ExperimentB, true, false, "", "", ""},
	} {
		t.Run(tc.client+tc.server, func(t *testing.T) {
			var clientMark, serverMark string
			path := func(v string, k bool, out *string) pathMeter {
				p := pathMeter{cc: &meteredController{CongestionControlEx: new(rampObserver)}}
				if v == ExperimentJ || v == ExperimentK {
					p.train = func() { *out = "J" }
				}
				if k {
					p.ramp = func() { *out = "K" }
				}
				return p
			}
			c, s := path(tc.client, tc.clientK, &clientMark), path(tc.server, tc.serverK, &serverMark)
			request, response := http.Header{}, http.Header{}
			setRepairHeaders(request, tc.client, allowsDual(tc.client))
			c.offerRamp(tc.client, request)
			sp, dual := repairProfile(tc.server, request)
			setRepairHeaders(response, sp, dual)
			var client, server fecCounters
			tx, rx := &datagramFEC{metrics: &client}, &datagramFEC{metrics: &server}
			s.negotiateTrain(sp, request, response, true, rx)
			if rx.train != nil {
				rx.train()
			}
			cp, _ := repairProfile(tc.client, response)
			c.negotiateTrain(cp, request, response, false, tx)
			if tx.train != nil {
				tx.train()
			}
			if rx.drain != nil || tx.queued != nil || (rx.queued != nil) != (tc.wantServer == "K") || (tx.drain != nil) != (tc.wantClient == "K") {
				t.Fatal("wrong drain direction or fallback")
			}
			if clientMark != tc.wantClient || serverMark != tc.wantServer || response.Get(relayPacingHeader) != tc.header {
				t.Fatalf("trains %q/%q response %q", clientMark, serverMark, response.Get(relayPacingHeader))
			}
			for _, m := range []*fecCounters{&client, &server} {
				if got := m.snapshot().RampNegotiated; got > 1 || (got == 1) != (tc.header == rampOffer) {
					t.Fatal("bad negotiation count", got)
				}
			}
		})
	}
}

func TestRampRejectsMissingAmbiguousAndUnsolicitedOffers(t *testing.T) {
	var m fecCounters
	p := pathMeter{train: func() {}, ramp: func() { t.Fatal("bad header enabled K") }}
	for _, values := range [][]string{nil, {""}, {"ACK-v2"}, {rampOffer, rampOffer}, {rampOffer, relayPacingOffer}, {rampOffer + ", ack-v1"}, {"unknown"}} {
		h := http.Header{}
		for _, v := range values {
			h.Add(relayPacingHeader, v)
		}
		valid := http.Header{}
		p.offerRamp(ExperimentK, valid)
		f := &datagramFEC{metrics: &m}
		p.negotiateTrain(ExperimentK, valid, h, false, f)
		if f.train != nil || f.drain != nil {
			t.Fatal("ambiguous response enabled a train", values)
		}
		p.negotiateTrain(ExperimentK, h, valid, false, f)
		if f.train != nil || f.drain != nil {
			t.Fatal("unsolicited response enabled a train", values)
		}
		response := http.Header{}
		p.negotiateTrain(ExperimentK, h, response, true, f)
		if f.train == nil || f.drain != nil || response.Get(relayPacingHeader) != relayPacingOffer {
			t.Fatal("J fallback missing", values)
		}
		if m.snapshot().RampNegotiated != 0 {
			t.Fatal("invalid offer recorded")
		}
	}
	h := http.Header{}
	(pathMeter{}).offerRamp(ExperimentK, h)
	p.offerRamp(ExperimentJ, h)
	if len(h) != 0 {
		t.Fatal("unexpected opt-in")
	}
}

func TestRampDrainDoesNotManufactureDeliveryOrRepair(t *testing.T) {
	stats := quic.ConnectionStats{MinRTT: 120 * time.Millisecond, SmoothedRTT: 150 * time.Millisecond, MeanDeviation: time.Millisecond}
	f := historySender(&stats)
	c := new(rampObserver)
	f.cc.CongestionControlEx = c
	p := pathMeter{cc: f.cc, train: func() { t.Fatal("J fallback") }, ramp: func() { t.Fatal("drain counted as demand") }}
	h := http.Header{}
	p.offerRamp(ExperimentK, h)
	p.negotiateTrain(ExperimentK, h, h, false, f)
	f.timed = new(timedRepair)
	now := time.Now()
	f.observe(now)
	f.quality.drain = 3
	originals := 0
	send := adaptiveSender(func(data []byte) error {
		if len(data) != 901 || data[0] != 0 {
			t.Fatal("extra parity or wrong encoding")
		}
		originals++
		return nil
	})
	sendOne := func() {
		now = now.Add(time.Millisecond / 8)
		if err := f.sendAt(send, make([]byte, 900), now); err != nil {
			t.Fatal(err)
		}
	}
	for range trainPackets*2 + 9 {
		sendOne()
		if c.drains != originals/trainPackets || f.early.warm || f.early.count != 0 {
			t.Fatal("wrong drain cadence or renewed live train", originals, c.drains)
		}
	}
	if originals != trainPackets*2+9 || f.metrics.repairSent.Load() != 0 {
		t.Fatal("wrong number of originals")
	}
	f.quality.drain = 0
	sendOne()
	if f.drainPackets != 0 {
		t.Fatal("normal data did not clear partial drain")
	}
}

func TestRampQueuedOriginalsKeepRepairBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := historySender(&quic.ConnectionStats{MinRTT: 150 * time.Millisecond, SmoothedRTT: 150 * time.Millisecond})
		f.queued = func() {}
		f.timed = new(timedRepair)
		originals, repairs := 0, 0
		send := adaptiveSender(func(data []byte) error {
			if data[0] == dualContext && int(data[1]&15) >= int(data[1]>>4) {
				repairs++
			} else {
				originals++
			}
			return nil
		})
		offer := func(wait time.Duration) {
			t.Helper()
			if err := f.sendQueued(send, make([]byte, 900), wait); err != nil {
				t.Fatal(err)
			}
		}
		for range 5 * trainPackets {
			offer(0)
		}
		originals = 0
		// Use the first two completed stripes. The last three sequence
		// numbers may still belong to open lanes.
		if f.early.saved == nil || f.early.saved[0].group == nil || f.early.saved[1].group == nil {
			t.Fatal("missing clean groups")
		}
		const slot = 0
		f.timed.mark(f, slot)
		for range 2*trainPackets - 1 {
			offer(replyMaxAge / 4)
		}
		if repairs != 0 || originals != 2*trainPackets-1 || !f.early.pending.has(slot) {
			t.Fatal("queued replies lost priority or discarded saved repair", originals, repairs)
		}
		offer(replyMaxAge / 4)
		if repairs != 1 || originals != 2*trainPackets || f.replyPhase != 0 {
			t.Fatal("missing bounded opportunity", originals, repairs, f.replyPhase)
		}
		offer(replyMaxAge - 1)
		if repairs != 1 {
			t.Fatal("unexpected second repair")
		}
		offer(replyMaxAge/4 - 1)
		if repairs != 2 || !f.early.pending.empty() || f.replyPhase != 0 || f.replyAged {
			t.Fatal("fresh queue did not restore normal repairs", repairs, f.replyPhase)
		}
		f.queued = nil
		f.timed.mark(f, 1)
		offer(replyMaxAge / 2)
		if repairs != 3 || f.replyAged {
			t.Fatal("unnegotiated throttle", repairs)
		}
	})
}

func TestRampQueueAgeFollowsWriteOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := adaptiveFixture(nil)
		defer r.cancel()
		var ages []time.Duration
		gate := make(chan struct{})
		r.write = func(data []byte) error {
			ages = append(ages, r.queueWait)
			if data[0] == 0 {
				<-gate
			}
			return nil
		}
		submit := func(id byte) {
			t.Helper()
			if err := r.submit([]byte{id}); err != nil {
				t.Fatal(err)
			}
		}
		r.start()
		submit(0)
		synctest.Wait()
		submit(1)
		time.Sleep(replyMaxAge / 2)
		close(gate)
		synctest.Wait()
		time.Sleep(2 * replyQuiet)
		r.group.Wait()
		if len(r.slots) != 0 {
			t.Fatal("relay did not retire")
		}
		submit(2)
		if len(ages) != 3 || ages[0] != 0 || ages[1] != replyMaxAge/2 || ages[2] != 0 {
			t.Fatalf("wrong age across worker handoff: %v", ages)
		}
	})
}

func TestRampRelayReportsAgedDemandAfterUnlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Force a wrap. No writer is draining the pump during this test.
		p := &replyPump{head: adaptiveDepth - 2, wake: make(chan struct{}, 1)}
		r := &adaptiveRelay{ctx: t.Context(), metrics: &fecCounters{}, pump: p}
		reports := 0
		r.reportQueued = func() {
			if !r.mu.TryLock() {
				t.Fatal("queue signal sent under relay lock")
			}
			r.mu.Unlock()
			reports++
		}
		submit := func(want int) {
			t.Helper()
			if err := r.submit([]byte{1}); err != nil || reports != want {
				t.Fatalf("reports=%d, want %d, size=%d, err=%v", reports, want, p.size, err)
			}
		}
		submit(0)
		time.Sleep(burstSpan)
		for range trainPackets - 2 {
			submit(0) // old, but too few
		}
		submit(1)
		time.Sleep(burstSpan/2 - time.Nanosecond)
		submit(1)
		time.Sleep(time.Nanosecond)
		submit(2)
		time.Sleep(replyMaxAge)
		submit(2)
		if p.size != 1 || r.metrics.replyExpired.Load() != trainPackets+2 || r.metrics.replyEvicted.Load() != 0 {
			t.Fatal("expired entries kept the queue active")
		}
		for range trainPackets {
			submit(2) // deep but brand new
		}
		time.Sleep(burstSpan - time.Nanosecond)
		submit(2)
		time.Sleep(time.Nanosecond)
		submit(3)
	})
}
