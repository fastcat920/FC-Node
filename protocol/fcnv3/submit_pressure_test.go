package fcnv3

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/metacubex/quic-go"
)

func TestQueueAdmissionNeedsBidirectionalPressure(t *testing.T) {
	for _, test := range []struct {
		name              string
		rtt, rise         time.Duration
		mb                int
		block, warm, want bool
	}{
		{"stable", 240, 0, 7, true, true, false},
		{"one direction", 240, 20, 0, true, true, false},
		{"small returns", 240, 5, 2, true, true, false},
		{"unblocked", 240, 5, 7, false, true, false},
		{"sparse", 240, 5, 7, true, false, false},
		{"short", 80, 8, 7, true, true, false},
		{"past cutoff", 501, 20, 7, true, true, false},
		{"queued", 240, 4, 7, true, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := new(submitPressure)
			m := new(fecCounters)
			now := time.Unix(17, 0)
			s := quic.ConnectionStats{MinRTT: test.rtt * time.Millisecond, SmoothedRTT: (test.rtt + test.rise) * time.Millisecond, LatestRTT: test.rtt * time.Millisecond}
			p.observe(now, s)
			const size = 900
			for i := 1; i <= 9600; i++ {
				now = now.Add(125 * time.Microsecond)
				p.returned.Add(uint64(test.mb * 125))
				p.observe(now, s)
				d := time.Duration(0)
				if test.block && i%8 == 0 {
					d = replyStall
				}
				p.submitted(now, d, test.warm, size, m)
				if i < 5760 && p.rate > 0 {
					t.Fatal("active before three rounds")
				}
			}
			if (p.rate > 0) != test.want {
				t.Fatal("unexpected guard", p.rate)
			}
			if test.want && (m.submitPressure.Load() == 0 || p.rate != 7000000) {
				t.Fatal("missed load", p.rate)
			}
			if d := p.delay(now.Add(2*pressureSample), size); d != 0 {
				t.Fatal("stale budget delayed resumed sender", d)
			}
			p.observe(now.Add(2*pressureSample), s)
			if p.rate != 0 || !p.blocked.IsZero() {
				t.Fatal("stale pressure retained")
			}
		})
	}
}

func TestQueueAdmissionBoundedAndIndependentOfQUICWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		p := &submitPressure{senderPressure: senderPressure{
			first: now.Add(-time.Second), sample: now, until: now.Add(time.Second), budget: now, rate: 2000000,
		}}
		m := new(fecCounters)
		for range 400 {
			before := time.Now()
			after := p.admit(before, 1000, m)
			if d := after.Sub(before); d < 0 || d > pressureTick {
				t.Fatal("unbounded admission", d)
			}
			p.submitted(after, 0, true, 1000, m)
		}
		spent := time.Since(now)
		if spent == 0 || spent > pressureWindow/2 || m.submitYieldUS.Load() != uint64(spent.Microseconds()) ||
			m.submitYields.Load() == 0 || m.submitPressure.Load() != 0 || !p.blocked.IsZero() {
			t.Fatal("budget or feedback loop", spent, m.snapshot())
		}
		if p.delay(p.until, 1000) != 0 {
			t.Fatal("expired guard")
		}
	})
}

func TestQueueSingleStallDoesNotArm(t *testing.T) {
	now := time.Unix(42, 0)
	p := new(submitPressure)
	p.first = now
	m := new(fecCounters)
	p.submitted(now, time.Second, true, 900, m)
	p.submitted(now.Add(3*burstSpan), replyStall, true, 900, m)
	if !p.blocked.IsZero() || m.submitPressure.Load() != 0 {
		t.Fatal("isolated stalls triggered admission")
	}
	p.submitted(now.Add(4*burstSpan), replyStall, true, 900, m)
	if p.blocked.IsZero() || m.submitPressure.Load() != 1 {
		t.Fatal("missed repeated waits")
	}
	p.submitted(now.Add(4*burstSpan), replyStall, false, 900, m)
	if !p.blocked.IsZero() || !p.lastWait.IsZero() {
		t.Fatal("cold train retained wait")
	}
}

func TestQueueAllowsOneFundedBurstAfterShortGap(t *testing.T) {
	base := time.Unix(50, 0)
	for _, gap := range []time.Duration{burstSpan, 3 * burstSpan} {
		// Capacity supports 64 datagrams per 8ms. A gap must not
		// artificially spread a single batch or release multiple batches.
		p := &submitPressure{senderPressure: senderPressure{sample: base, budget: base, until: base.Add(time.Second), rate: 8000 * 906}}
		for i := 0; i < 64; i++ {
			if d := p.delay(base.Add(gap), 906); d != 0 {
				t.Fatalf("unexpected wait at packet %d: %v", i, d)
			}
		}
		if d := p.delay(base.Add(gap), 906); d <= 0 || d > pressureTick {
			t.Fatal("uncapped burst", d)
		}
	}
}
