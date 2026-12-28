package fcnv3

import (
	"encoding/binary"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestIReplyTrainBoundaries(t *testing.T) {
	for _, span := range []time.Duration{replySpan, replySpan + 1, -1} {
		var train replyTrain
		start := time.Unix(100, 0)
		for i := range replySample - 1 {
			if train.observe(fecMinSize-1, start) || train.observe(MaxUDPPayload+1, start) ||
				train.observe(fecMinSize, start.Add(time.Duration(i))) {
				t.Fatal("short, invalid or incomplete train admitted")
			}
		}
		if train.observe(MaxUDPPayload, start.Add(span)) != (span == replySpan) || train.count != 0 {
			t.Fatal("train boundary", span)
		}
	}
}

func submitReplies(t *testing.T, r *adaptiveRelay, first, n int) {
	t.Helper()
	var pkt [fecMinSize]byte
	for i := range n {
		binary.BigEndian.PutUint32(pkt[:], uint32(first+i))
		if err := r.submit(pkt[:]); err != nil {
			t.Fatal(err)
		}
	}
}

func TestIDenseReadAheadHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, enabled := range []bool{false, true} {
			received := 0
			r := adaptiveFixture(func(data []byte) error {
				if int(binary.BigEndian.Uint32(data)) != received {
					t.Error("duplicate or reordered reply", received)
				}
				received++
				return nil
			})
			if enabled {
				r.denseSlots = make(chan struct{}, 1)
			}
			submitReplies(t, r, 0, replySample-1)
			if len(r.slots) != 0 {
				t.Fatal("premature admission")
			}
			time.Sleep(replySpan)
			submitReplies(t, r, replySample-1, 1)
			if (len(r.slots) == 1) != enabled || len(r.slots) != len(r.denseSlots) {
				t.Fatal("wrong relay admission", enabled)
			}
			// No long send yet. Keep the same lease across multiple
			// quiet checks while the active train rarely has >1 queued.
			for i := range 16 * replySample {
				time.Sleep(300 * time.Microsecond)
				submitReplies(t, r, replySample+i, 1)
				synctest.Wait()
			}
			time.Sleep(replyQuiet + replyQuiet/3)
			synctest.Wait()
			submitReplies(t, r, 17*replySample, 1)
			r.cancel()
			r.group.Wait()
			got := r.metrics.snapshot()
			var want uint64
			if enabled {
				want = 1
			}
			if received != 17*replySample+1 || len(r.slots)+len(r.denseSlots) != 0 ||
				got.DenseReplyQueues != want || got.ReplyQueues != want || got.ReplyReleased != want ||
				got.ReplyExpired+got.ReplyEvicted != 0 {
				t.Fatal("incorrect handoff or cleanup", received, got)
			}
		}
	})
}

func TestIDenseSlotsDoNotStarvePressure(t *testing.T) {
	if cap(denseReplySlots) == 0 || cap(denseReplySlots) > cap(replySlots)/2 {
		t.Fatal("no capacity reserved for actual pressure")
	}
	synctest.Test(t, func(t *testing.T) {
		r := adaptiveFixture(func([]byte) error { return nil })
		r.denseSlots = make(chan struct{}, 1)
		r.slots <- struct{}{}
		submitReplies(t, r, 0, replySample)
		if len(r.denseSlots) != 0 || r.pump != nil {
			t.Fatal("early permit leaked while shared queue full")
		}
		<-r.slots
		r.denseSlots <- struct{}{}
		submitReplies(t, r, 0, replySample)
		if len(r.slots) != 0 || r.pump != nil {
			t.Fatal("took a reserved slot")
		}
		r.write = func([]byte) error {
			time.Sleep(replyStall)
			return nil
		}
		submitReplies(t, r, 0, 12)
		synctest.Wait()
		if len(r.slots) != 1 || r.metrics.denseReplyQueues.Load() != 0 {
			t.Fatal("G pressure signal lost priority")
		}
		r.cancel()
		r.group.Wait()
		if len(r.slots) != 0 || len(r.denseSlots) != 1 {
			t.Fatal("wrong ownership on release")
		}
	})
}

func TestIDenseRelayFirstStallAndShutdown(t *testing.T) {
	for _, mode := range []string{"burst", "expiry", "error", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				calls := 0
				r := adaptiveFixture(func([]byte) error {
					calls++
					if calls == replySample+1 {
						<-release
						if mode == "error" {
							return errors.New("test failure")
						}
					}
					return nil
				})
				r.denseSlots = make(chan struct{}, 1)
				submitReplies(t, r, 0, replySample+1)
				synctest.Wait()
				if calls != replySample+1 || len(r.denseSlots) != 1 {
					t.Fatal("first stall did not reach worker")
				}
				submitReplies(t, r, calls, 500)
				if mode == "cancel" {
					r.cancel()
				}
				if mode == "expiry" {
					time.Sleep(replyMaxAge)
				} else {
					time.Sleep(64 * time.Millisecond)
				}
				close(release)
				synctest.Wait()
				if mode == "error" && r.ctx.Err() == nil {
					t.Fatal("send failure did not cancel relay")
				}
				r.cancel()
				r.group.Wait()
				got := r.metrics.snapshot()
				if got.DenseReplyQueues != 1 || got.ReplyReleased != 1 || len(r.slots)+len(r.denseSlots) != 0 ||
					(mode == "expiry" && got.ReplyExpired != 500) || (mode == "burst" && calls != replySample+501) ||
					(mode != "burst" && calls != replySample+1) {
					t.Fatalf("incorrect delivery or cleanup %d %+v", calls, got)
				}
			})
		})
	}
}

// More associations than slots. Proactive relays must leave room for
// pressure and a refused association may retry after an owner exits.
func TestIDenseLeaseContention(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := make(chan struct{}, cap(replySlots))
		pre := make(chan struct{}, cap(denseReplySlots))
		relays := make([]*adaptiveRelay, cap(all)+1)
		for i := range relays {
			r := adaptiveFixture(func([]byte) error { return nil })
			defer r.cancel()
			r.slots, r.denseSlots = all, pre
			relays[i] = r
			submitReplies(t, r, 0, replySample)
			if (r.metrics.denseReplyQueues.Load() == 1) != (i < cap(pre)) {
				t.Fatal("unexpected prefetch", i)
			}
		}
		if len(all) != cap(pre) || len(pre) != cap(pre) {
			t.Fatal("eager relays used reserved slots")
		}
		for _, r := range relays[cap(pre):] {
			r.start()
		}
		last := relays[len(relays)-1]
		if len(all) != cap(all) || last.metrics.replyQueues.Load() != 0 {
			t.Fatal("overbooked relay")
		}
		relays[0].cancel()
		relays[0].group.Wait()
		submitReplies(t, last, replySample, replySample)
		if len(all) != cap(all) || len(pre) != cap(pre) || last.metrics.denseReplyQueues.Load() != 1 {
			t.Fatal("freed lease unavailable")
		}
		for _, r := range relays {
			r.cancel()
			r.group.Wait()
			if s := r.metrics.snapshot(); s.ReplyQueues != 1 || s.ReplyReleased != 1 {
				t.Fatal("unbalanced releases", s)
			}
		}
		if len(all)+len(pre) != 0 {
			t.Fatal("leaked relay permits")
		}
	})
}
