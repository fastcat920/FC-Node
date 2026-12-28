package fcnv3

import (
	"sync"
	"testing"
	"time"

	http "github.com/metacubex/http"
	"github.com/metacubex/quic-go"
)

type queueController struct {
	testCC
	guarded, steady, adaptive bool
	backlog, recovery         func()
	launch                    func()
}

func (c *queueController) GuardStartup(func(bool))           { c.guarded = true }
func (c *queueController) EnableSteadyFlow(func())           { c.steady = c.guarded }
func (c *queueController) EnableAdaptiveFlow(_, _, _ func()) { c.adaptive = c.steady }
func (c *queueController) EnableDatagramLaunch(report func()) func() {
	c.launch = report
	return func() {}
}
func (c *queueController) EnableQueuePacing(backlog, recovery func()) {
	if c.adaptive {
		c.backlog, c.recovery = backlog, recovery
	}
}

func TestQueuePolicyOptInAndStats(t *testing.T) {
	for _, v := range []string{ExperimentE, ExperimentF, ExperimentG, ExperimentH, ExperimentI, ExperimentJ, ExperimentK, ExperimentL} {
		cc, m := &queueController{}, new(fecCounters)
		train := configureSender(cc, v, m)
		if !cc.guarded || cc.steady != (v != ExperimentE) || cc.adaptive != (v == ExperimentG || v == ExperimentH || v == ExperimentI || v == ExperimentJ || v == ExperimentK || v == ExperimentL) ||
			(cc.backlog != nil) != (v == ExperimentH) || (cc.recovery != nil) != (v == ExperimentH) {
			t.Fatal("controller policy mismatch", v)
		}
		if (cc.launch != nil) != (v == ExperimentJ || v == ExperimentK || v == ExperimentL) || (train != nil) != (v == ExperimentJ || v == ExperimentK || v == ExperimentL) {
			t.Fatal("launch opt-in mismatch", v)
		}
		if cc.launch != nil {
			cc.launch()
			if s := m.snapshot(); s.LaunchRounds != 1 || s.RecoveryCycles != 0 {
				t.Fatal(s)
			}
		}
		if v == ExperimentH {
			cc.backlog()
			cc.recovery()
			if s := m.snapshot(); s.BacklogRounds != 1 || s.RecoveryCycles != 1 {
				t.Fatal(s)
			}
		}
	}
	// Optional controller methods are not a wire requirement.
	configureSender(&testCC{}, ExperimentH, new(fecCounters))
}

func TestLaunchNeedsRelaySupport(t *testing.T) {
	calls := 0
	p := pathMeter{train: func() { calls++ }}
	h := make(http.Header)
	setRepairHeaders(h, ExperimentI, true)
	profile, dual := repairProfile(ExperimentJ, h)
	if profile != ExperimentJ || !dual || p.relayTrain(profile, h, false) != nil {
		t.Fatal("I peer must retain repair history without fast launch")
	}
	if p.relayTrain(ExperimentI, h, true) != nil || (pathMeter{}).relayTrain(ExperimentJ, h, true) != nil ||
		len(h.Values(relayPacingHeader)) != 0 {
		t.Fatal("unconfigured relay advertised pacing")
	}
	relay := p.relayTrain(ExperimentJ, h, true)
	client := p.relayTrain(ExperimentJ, h, false)
	if relay == nil || client == nil || p.relayTrain(ExperimentC, h, false) != nil ||
		(pathMeter{}).relayTrain(ExperimentJ, h, false) != nil {
		t.Fatal("invalid pacing negotiation")
	}
	relay()
	client()
	if calls != 2 {
		t.Fatal("wrong train callback")
	}
	h.Add(relayPacingHeader, relayPacingOffer)
	if p.relayTrain(ExperimentJ, h, false) != nil {
		t.Fatal("ambiguous pacing header accepted")
	}
	h.Set(relayPacingHeader, "unknown")
	if p.relayTrain(ExperimentJ, h, false) != nil {
		t.Fatal("unknown pacing header accepted")
	}
}

func TestSendPressureNeedsTwoWarmWaits(t *testing.T) {
	n := 0
	p := sendPressure{notify: func() { n++ }}
	m := new(fecCounters)
	now := time.Now()
	p.observe(now, sendStall, false, m)
	p.observe(now, sendStall-time.Nanosecond, true, m)
	p.observe(now, sendStall, true, m)
	now = now.Add(2*burstSpan + 1)
	p.observe(now, sendStall, true, m)
	if n != 0 {
		t.Fatal("idle or isolated wait")
	}
	now = now.Add(2 * burstSpan)
	p.observe(now, sendStall, true, m)
	p.observe(now, time.Microsecond, false, m)
	p.observe(now, sendStall, true, m)
	s := m.snapshot()
	if n != 1 || s.SendStalls != 4 || s.SendStallUS != uint64(4*sendStall.Microseconds()) {
		t.Fatal("train boundary or stall counts", n, s)
	}
}

func TestSendPressureUsesAssociationLock(t *testing.T) {
	f := historySender(&quic.ConnectionStats{})
	f.pressure = &sendPressure{notify: func() {}}
	w := new(wireQueue)
	var done sync.WaitGroup
	for range 4 {
		done.Add(1)
		go func() {
			defer done.Done()
			for range 128 {
				if err := f.send(w, make([]byte, 900)); err != nil {
					t.Error(err)
					return
				}
				_ = f.metrics.snapshot()
			}
		}()
	}
	done.Wait()
	if len(w.packets) != 512 {
		t.Fatal("unexpected queueing, loss or repair on clean association", len(w.packets))
	}
}
