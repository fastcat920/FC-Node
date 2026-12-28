package fcnv3

import (
	"errors"
	"time"

	http "github.com/metacubex/http"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/congestion"
)

// All experiments imply v3.1. A changes only the sender's local policy.
// B adds an optional second parity shard. C additionally tunes BBR after
// the authenticated handshake, without changing transport parameters.
// D reuses the B/C wire format with a bounded repair history and an
// alternative long-path congestion controller. E keeps D's UDP path but
// guards the startup exit on C's bulk controller. F keeps E's startup
// decision and smooths sustained transfers. G adds a pressure-driven relay
// and adaptive pacing. H uses local send waits and gentler recovery.
// I keeps G's controller and admits a bounded relay on F's sustained
// reply sample as well as G's pressure signal. J adds an ACK-clocked
// datagram ramp and targeted repair on I. K negotiates a bounded ramp
// with a matching relay. L separates receive and reply scheduling from
// K's controller, retaining J's launch on both sides. No implicit opt-in.
const (
	ExperimentA       = "A"
	ExperimentB       = "B"
	ExperimentC       = "C"
	ExperimentD       = "D"
	ExperimentE       = "E"
	ExperimentF       = "F"
	ExperimentG       = "G"
	ExperimentH       = "H"
	ExperimentI       = "I"
	ExperimentJ       = "J"
	ExperimentK       = "K"
	ExperimentL       = "L"
	ExperimentP       = "P"
	ExperimentQ       = "Q"
	dualHeader        = "Fcn-Repair"
	dualOffer         = "v32-pq2"
	historyHeader     = "Fcn-Repair-History"
	historyOffer      = "v32-256"
	relayPacingHeader = "Fcn-Reply-Pacing"
	relayPacingOffer  = "ack-v1"
	rampOffer         = "ack-v2"
	queueOffer        = "queue-v1"
)

func checkExperiment(v string) error {
	switch v {
	case "", ExperimentA, ExperimentB, ExperimentC, ExperimentD, ExperimentE, ExperimentF, ExperimentG, ExperimentH, ExperimentI, ExperimentJ, ExperimentK, ExperimentL, ExperimentP, ExperimentQ:
		return nil
	default:
		return errors.New("FCN v3.2 experiment must be A through L, P or empty")
	}
}

func useExperiment(enabled *bool, v string, normal, long ControllerFactory) error {
	if err := checkExperiment(v); err != nil {
		return err
	}
	if usesLongPath(v) && (normal == nil || long == nil) {
		return errors.New("FCN v3.2 C through L and P require both normal and long-RTT controllers")
	}
	if v != "" {
		*enabled = true
	}
	return nil
}

// UsesGuardedStartup selects the reversible pacing cap and two-round exit.
func UsesGuardedStartup(v string) bool { return v == ExperimentE || UsesSteadyFlow(v) }

// UsesAdaptiveFlow enables G's relay, datagram ramp and stream probe limits.
func UsesAdaptiveFlow(v string) bool {
	return v == ExperimentG || v == ExperimentH || v == ExperimentI || UsesTimedRepair(v)
}

// UsesTimedRepair selects J's loss clock independently of pacing negotiation.
func UsesTimedRepair(v string) bool {
	return v == ExperimentJ || v == ExperimentK || v == ExperimentL || v == ExperimentP || v == ExperimentQ
}

// UsesSteadyFlow selects F's burst buffers and sustained flow controller.
func UsesSteadyFlow(v string) bool { return v == ExperimentF || UsesAdaptiveFlow(v) }

// UsesFastUDP selects D's fast sender. Deferred repair still requires the
// peer's exact history offer; the congestion controller is always local.
func UsesFastUDP(v string) bool  { return v == ExperimentD || UsesGuardedStartup(v) }
func usesLongPath(v string) bool { return v == ExperimentC || UsesFastUDP(v) }
func allowsDual(v string) bool   { return v == ExperimentB || usesLongPath(v) }

func supportsDual(h http.Header) bool {
	values := h.Values(dualHeader)
	return supportsV31(h) && len(values) == 1 && values[0] == dualOffer
}

// Don't prepare or send deferred shards to a B/C receiver. Its 16-slot
// replay window can be exhausted before the first ACK returns on a busy path.
func repairProfile(local string, h http.Header) (string, bool) {
	dual := allowsDual(local) && supportsDual(h)
	if UsesFastUDP(local) {
		values := h.Values(historyHeader)
		if !dual || len(values) != 1 || values[0] != historyOffer {
			return ExperimentC, dual
		}
	}
	return local, dual
}

func setRepairHeaders(h http.Header, profile string, dual bool) {
	h.Set(v31Header, v31Offer)
	if dual {
		h.Set(dualHeader, dualOffer)
		if UsesFastUDP(profile) {
			h.Set(historyHeader, historyOffer)
		}
	}
}

func (a *UDPAssociation) DualRepair() bool { return a.fec != nil && a.fec.dual }

// An I relay understands repair history but may expire queued replies
// if a faster client launches into it. Only advertise a configured J
// sender. Missing, ambiguous or unknown values retain I's launch rate
// independently of the sender's local repair policy.
func (p pathMeter) relayTrain(profile string, response http.Header, relay bool) func() {
	if !UsesTimedRepair(profile) || p.train == nil {
		return nil
	}
	if relay {
		response.Set(relayPacingHeader, relayPacingOffer)
	} else if values := response.Values(relayPacingHeader); len(values) != 1 || values[0] != relayPacingOffer {
		return nil
	}
	return p.train
}

// K and L use the existing CONNECT-UDP exchange. A J request has no pacing
// header, and a J receiver ignores the offer and replies with ack-v1.
// Never infer support from the local profile or repair history alone.
func (p pathMeter) offerRamp(profile string, h http.Header) {
	if profile == ExperimentK && p.train != nil && p.ramp != nil {
		h.Set(relayPacingHeader, rampOffer)
	} else if (profile == ExperimentL || profile == ExperimentP || profile == ExperimentQ) && p.train != nil {
		h.Set(relayPacingHeader, queueOffer)
	}
}

func (p pathMeter) negotiateTrain(profile string, request, response http.Header, relay bool, f *datagramFEC) {
	if (profile == ExperimentL || profile == ExperimentP || profile == ExperimentQ) && p.train != nil && offersPacing(request, queueOffer) &&
		(relay || offersPacing(response, queueOffer)) {
		// No K controller callbacks. The queue policy is per association,
		// even on a connection shared by several CONNECT-UDP streams.
		f.train = p.train
		if relay {
			response.Set(relayPacingHeader, queueOffer)
			f.prioritizeReplies = true
			f.batchRelay = profile == ExperimentP
			f.drainRelay = profile == ExperimentQ
		} else {
			f.handoff = true
			f.backlog = new(submitPressure)
		}
		f.metrics.queueNegotiated.Add(1)
		return
	}
	if profile == ExperimentK && p.train != nil && p.ramp != nil && offersPacing(request, rampOffer) &&
		(relay || offersPacing(response, rampOffer)) {
		if relay {
			response.Set(relayPacingHeader, rampOffer)
			if p.cc != nil {
				if sink, ok := p.cc.CongestionControlEx.(interface{ ObserveQueuedReplies() }); ok {
					f.queued = sink.ObserveQueuedReplies
				}
			}
		} else if p.cc != nil {
			// Only a mutually negotiated initiator may retain the rate
			// guard while repairs are suspended. Leave the reply path free.
			if sink, ok := p.cc.CongestionControlEx.(interface{ ObserveDatagramDrain() }); ok {
				f.drain = sink.ObserveDatagramDrain
			}
		}
		f.metrics.rampNegotiated.Add(1)
		f.train = p.ramp
		return
	}
	f.train = p.relayTrain(profile, response, relay)
}

func offersPacing(h http.Header, offer string) bool {
	values := h.Values(relayPacingHeader)
	return len(values) == 1 && values[0] == offer
}

// Select the larger startup window only with an actual RTT sample.
func longPath(s quic.ConnectionStats) bool {
	// quic-go rounds smoothed samples to microseconds, while MinRTT is
	// unrounded. Its 100ms placeholder has zero deviation before any ACK.
	return s.MeanDeviation > 0 && s.MinRTT >= 80*time.Millisecond &&
		s.SmoothedRTT >= 80*time.Millisecond &&
		s.SmoothedRTT <= s.MinRTT+s.MinRTT/4 && s.PacketsLost == 0
}

// The handshake may complete before the first ACK gives the client an RTT
// sample. Fast UDP profiles can defer the decision on the original controller. A
// measured short, noisy or lossy handshake is a final decision.
type initialRTTObserver interface {
	AwaitLongPath(func(minimum, smoothed, deviation time.Duration) bool)
}

func selectMeter(q *quic.Conn, enabled bool, v string, normal, long ControllerFactory, m *fecCounters) pathMeter {
	path := pathMeter{conn: q}
	if !enabled || normal == nil {
		return path
	}
	var measured, pending bool
	if usesLongPath(v) {
		s := q.ConnectionStats()
		if longPath(s) {
			measured = true
			normal = long
			m.longPaths.Add(1)
		} else {
			pending = UsesFastUDP(v) && s.MeanDeviation == 0 && s.PacketsLost == 0
		}
	}
	cc := normal(q)
	if v == ExperimentP {
		if transport, ok := any(q).(interface{ EnableFCNP() }); ok {
			transport.EnableFCNP()
		}
	}
	if UsesGuardedStartup(v) && (measured || pending) {
		path.train = configureSender(cc, v, m)
		if ramp, ok := cc.(interface {
			EnableDatagramRamp(func(), func(), func()) func()
		}); ok && v == ExperimentK && path.train != nil {
			path.ramp = ramp.EnableDatagramRamp(func() { m.rampAccelerations.Add(1) }, func() { m.rampLimits.Add(1) }, func() { m.rampAssists.Add(1) })
		}
	}
	if observer, ok := cc.(initialRTTObserver); pending && ok {
		observer.AwaitLongPath(func(minimum, smooth, deviation time.Duration) bool {
			if !longPath(quic.ConnectionStats{MinRTT: minimum, SmoothedRTT: smooth, MeanDeviation: deviation}) {
				return false
			}
			m.longPaths.Add(1)
			return true
		})
	}
	path.cc = &meteredController{CongestionControlEx: cc}
	if UsesTimedRepair(v) {
		path.cc.clock, _ = cc.(lossClock)
	}
	if _, ok := any(q).(interface{ ReportsDatagramLossHeaders() }); ok && (v == ExperimentL || v == ExperimentP || v == ExperimentQ) && path.train != nil && path.cc.clock != nil {
		path.losses = new(groupLossLog)
		q.SetCongestionControl(&lossReporter{path.cc, path.losses})
	} else {
		q.SetCongestionControl(path.cc)
	}
	return path
}

// Each observation is at least 16 QUIC packets, except for a confirmed
// adjacent loss. Samples are local to this association and sending direction.
// ACK-only packets can be counted in Sent, so the ratio is a path signal,
// not an estimate of application delivery.
type pathSample struct{ sent, lost, pairs uint64 }

type qualityWindow struct {
	early                bool
	lastData             time.Time
	gap                  time.Duration
	prev                 pathSample
	last                 time.Time
	ring                 [12]pathSample
	cursor               int
	clean, drain, rising int
	interleave, wide     int
	severe, shortGroup   bool
}

func (w *qualityWindow) observe(out *lossWindow, now time.Time, s quic.ConnectionStats, pairs uint64) {
	cur := pathSample{s.PacketsSent, s.PacketsLost, pairs}
	if w.last.IsZero() || now.Sub(w.last) > 5*time.Second || cur.sent < w.prev.sent || cur.lost < w.prev.lost || cur.pairs < w.prev.pairs {
		*w = qualityWindow{early: w.early, prev: cur, last: now}
		*out = lossWindow{}
		return
	}
	w.last = now
	d := pathSample{cur.sent - w.prev.sent, cur.lost - w.prev.lost, cur.pairs - w.prev.pairs}
	// An adjacent pair may straddle a sampling boundary. Fast UDP profiles also accept
	// two losses reported together without waiting for 16 more submissions.
	confirmed := d.pairs > 0 && d.lost >= 2
	if w.early {
		confirmed = d.pairs > 0 || d.lost >= 2
	}
	if d.sent < 16 && !confirmed {
		return
	}
	w.prev = cur
	// Don't classify a high but stable propagation delay as a queue.
	if s.MinRTT > 0 && s.SmoothedRTT > s.MinRTT+max(8*time.Millisecond, s.MinRTT/4) {
		w.rising++
		if w.rising >= 2 || s.SmoothedRTT > s.MinRTT+max(20*time.Millisecond, s.MinRTT/2) {
			w.drain = 5
		}
	} else {
		w.rising = 0
	}
	if w.drain > 0 {
		w.drain--
		w.ring = [12]pathSample{}
		w.clean, w.interleave, w.wide, w.severe, w.shortGroup = 0, 0, 0, false, false
		*out = lossWindow{}
		return
	}
	w.ring[w.cursor] = d
	w.cursor = (w.cursor + 1) % len(w.ring)
	var recent, history pathSample
	for i := 0; i < len(w.ring); i++ {
		p := w.ring[(w.cursor+len(w.ring)-1-i)%len(w.ring)]
		history.sent += p.sent
		history.lost += p.lost
		history.pairs += p.pairs
		if i == 3 {
			recent = history
		}
	}
	if d.lost == 0 && !(w.early && d.pairs > 0) {
		w.clean++
	} else {
		w.clean = 0
	}
	// Hold a confirmed burst long enough to finish interleaved groups.
	// A single pair amid many unrelated losses is weak evidence of a burst.
	hold, taper, stop := 12, 6, 10
	if w.early {
		// Allow several interleaved groups to complete before tapering.
		hold, taper, stop = 18, 8, 13
	}
	if d.pairs > 0 && (history.lost <= 3 || history.pairs*3 >= history.lost) {
		w.interleave = hold
	} else if w.interleave > 0 {
		w.interleave--
	}
	// A run of at least four losses can overwhelm two stripes.
	if d.pairs >= 3 && w.interleave > 0 {
		w.wide = hold
	} else if w.wide > 0 {
		w.wide--
	}
	out.burst = w.interleave
	// On sustained high loss, tighten the group only if its size and
	// the observed payload permit two repairs within the same byte budget.
	w.shortGroup = history.lost >= 6 && history.lost*100 >= history.sent*5
	switch {
	case w.clean >= stop:
		out.group, out.burst, w.interleave, w.wide, w.severe = 0, 0, 0, 0, false
	case w.clean >= taper:
		if out.group != 0 {
			out.group = 12
		}
		w.severe = false
	case w.interleave > 0 || (recent.lost >= 3 && recent.lost*100 >= recent.sent*4) ||
		(history.lost >= 4 && history.lost*100 >= history.sent*3):
		out.group = 6
		w.severe = true
	case (recent.lost >= 2 && recent.lost*100 >= recent.sent*2) ||
		(history.lost >= 3 && history.lost*100 >= history.sent*2):
		out.group = 8
		w.severe = false
	case recent.lost >= 2 || (history.lost >= 2 && history.lost*100 >= history.sent):
		out.group = 12
		w.severe = false
	}
}

// Set the local policy before QUIC owns the sender. Each newer policy
// requires the previous one. A controller awaiting its first measurement
// keeps the standard profile until the path qualifies.
func configureSender(cc congestion.CongestionControlEx, experiment string, m *fecCounters) func() {
	guard, ok := cc.(interface{ GuardStartup(func(bool)) })
	if !ok {
		return nil
	}
	guard.GuardStartup(func(confirmed bool) {
		if confirmed {
			m.queueExits.Add(1)
		} else {
			m.queueCandidates.Add(1)
		}
	})
	steady, ok := cc.(interface{ EnableSteadyFlow(func()) })
	if !ok || !UsesSteadyFlow(experiment) {
		return nil
	}
	steady.EnableSteadyFlow(func() { m.steadyProbes.Add(1) })
	adaptive, ok := cc.(interface {
		EnableAdaptiveFlow(cold, deferred, recovery func())
	})
	if !ok || !UsesAdaptiveFlow(experiment) {
		return nil
	}
	adaptive.EnableAdaptiveFlow(
		func() { m.coldStarts.Add(1) },
		func() { m.probeDeferrals.Add(1) },
		func() { m.recoveryProbes.Add(1) },
	)
	if paced, ok := cc.(interface{ EnableQueuePacing(func(), func()) }); ok && experiment == ExperimentH {
		paced.EnableQueuePacing(func() { m.backlogRounds.Add(1) }, func() { m.recoveryCycles.Add(1) })
	}
	if launch, ok := cc.(interface{ EnableDatagramLaunch(func()) func() }); ok && UsesTimedRepair(experiment) {
		return launch.EnableDatagramLaunch(func() { m.launchRounds.Add(1) })
	}
	return nil
}
