package fcnv3

import (
	"sync/atomic"
	"time"

	http "github.com/metacubex/http"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

// This is an opt-in extension of CONNECT-UDP, not a new ALPN. Nothing is
// encoded in a nonzero context until the peer has echoed this exact offer.
const (
	v31Header = "Fcn-Datagram"
	v31Offer  = "v31-xor1"
)

func supportsV31(h http.Header) bool {
	v := h.Values(v31Header)
	return len(v) == 1 && v[0] == v31Offer
}

func useV31Initial(q *quic.Config) {
	// Keep the library's upward DPLPMTUD when supported by the socket.
	// Starting at 1280 can black-hole the very first packet on a narrow link.
	q.InitialPacketSize = 1200
}

// FECStats are cumulative per Client or Server. ExtraBytes includes the
// extended headers and repair datagrams, excluding HTTP/3, QUIC, IP and UDP.
type FECStats struct {
	GroupHints, HintOverruns, SubmitYields, SubmitYieldUS                             uint64
	QueueNegotiated, ReceiveHandoffs, ReplyDeferrals, SubmitPressure, RepairDeferrals uint64
	RampNegotiated, RampAccelerations, RampLimits, RampAssists                        uint64
	LaunchRounds, TimedRecalls, TimedShards                                           uint64
	DenseReplyQueues                                                                  uint64
	SendStalls, SendStallUS, BacklogRounds, RecoveryCycles                            uint64
	ReplyReleased, ReplyExpired, ReplyEvicted, ReplyMaxWaitUS                         uint64
	ColdStarts, ProbeDeferrals, RecoveryProbes                                        uint64
	ReplyQueues, ReplyWaits                                                           uint64
	BurstReservations, BurstReaders, BurstWaits                                       uint64
	SteadyProbes                                                                      uint64
	QueueCandidates, QueueExits                                                       uint64
	HistoryNegotiated, DeferredSent, PressureStops                                    uint64
	DualNegotiated, DualGroups, SecondSent, TwoRecovered, LongPaths                   uint64
	Negotiated, Legacy, Protected, RepairSent, RepairSkipped                          uint64
	ExtraBytes, Recovered, Duplicates, Invalid, Interleaved                           uint64
}

type fecCounters struct {
	groupHints, hintOverruns, submitYields, submitYieldUS                             atomic.Uint64
	queueNegotiated, receiveHandoffs, replyDeferrals, submitPressure, repairDeferrals atomic.Uint64
	rampNegotiated, rampAccelerations, rampLimits, rampAssists                        atomic.Uint64
	launchRounds, timedRecalls, timedShards                                           atomic.Uint64
	denseReplyQueues                                                                  atomic.Uint64
	sendStalls, sendStallUS, backlogRounds, recoveryCycles                            atomic.Uint64
	replyReleased, replyExpired, replyEvicted, replyMaxWaitUS                         atomic.Uint64
	coldStarts, probeDeferrals, recoveryProbes                                        atomic.Uint64
	replyQueues, replyWaits                                                           atomic.Uint64
	burstReservations, burstReaders, burstWaits                                       atomic.Uint64
	steadyProbes                                                                      atomic.Uint64
	queueCandidates, queueExits                                                       atomic.Uint64
	historyNegotiated, deferredSent, pressureStops                                    atomic.Uint64
	dualNegotiated, dualGroups, secondSent, twoRecovered, longPaths                   atomic.Uint64
	negotiated, legacy, protected, repairSent, repairSkipped                          atomic.Uint64
	extraBytes, recovered, duplicates, invalid, interleaved                           atomic.Uint64
}

func (m *fecCounters) snapshot() FECStats {
	return FECStats{
		GroupHints: m.groupHints.Load(), HintOverruns: m.hintOverruns.Load(), SubmitYields: m.submitYields.Load(), SubmitYieldUS: m.submitYieldUS.Load(),
		QueueNegotiated: m.queueNegotiated.Load(), ReceiveHandoffs: m.receiveHandoffs.Load(),
		ReplyDeferrals: m.replyDeferrals.Load(), SubmitPressure: m.submitPressure.Load(), RepairDeferrals: m.repairDeferrals.Load(),
		RampNegotiated: m.rampNegotiated.Load(), RampAccelerations: m.rampAccelerations.Load(),
		RampLimits: m.rampLimits.Load(), RampAssists: m.rampAssists.Load(),
		LaunchRounds: m.launchRounds.Load(), TimedRecalls: m.timedRecalls.Load(), TimedShards: m.timedShards.Load(),
		DenseReplyQueues: m.denseReplyQueues.Load(),
		SendStalls:       m.sendStalls.Load(), SendStallUS: m.sendStallUS.Load(),
		BacklogRounds: m.backlogRounds.Load(), RecoveryCycles: m.recoveryCycles.Load(),
		ReplyReleased: m.replyReleased.Load(), ReplyExpired: m.replyExpired.Load(), ReplyEvicted: m.replyEvicted.Load(), ReplyMaxWaitUS: m.replyMaxWaitUS.Load(),
		ColdStarts: m.coldStarts.Load(), ProbeDeferrals: m.probeDeferrals.Load(), RecoveryProbes: m.recoveryProbes.Load(),
		ReplyQueues: m.replyQueues.Load(), ReplyWaits: m.replyWaits.Load(),
		BurstReservations: m.burstReservations.Load(), BurstReaders: m.burstReaders.Load(), BurstWaits: m.burstWaits.Load(),
		SteadyProbes:    m.steadyProbes.Load(),
		QueueCandidates: m.queueCandidates.Load(), QueueExits: m.queueExits.Load(),
		HistoryNegotiated: m.historyNegotiated.Load(), DeferredSent: m.deferredSent.Load(), PressureStops: m.pressureStops.Load(),
		DualNegotiated: m.dualNegotiated.Load(), DualGroups: m.dualGroups.Load(), SecondSent: m.secondSent.Load(),
		TwoRecovered: m.twoRecovered.Load(), LongPaths: m.longPaths.Load(),
		Negotiated: m.negotiated.Load(), Legacy: m.legacy.Load(), Protected: m.protected.Load(),
		RepairSent: m.repairSent.Load(), RepairSkipped: m.repairSkipped.Load(),
		ExtraBytes: m.extraBytes.Load(), Recovered: m.recovered.Load(),
		Duplicates: m.duplicates.Load(), Invalid: m.invalid.Load(), Interleaved: m.interleaved.Load(),
	}
}

func (c *Client) FECStats() FECStats { return c.fec.snapshot() }
func (s *Server) FECStats() FECStats { return s.fec.snapshot() }

// V31 reports the negotiated wire format, regardless of current loss.
func (a *UDPAssociation) V31() bool { return a.fec != nil }

// Sample the local sending direction. QUIC loss counters can go backwards
// after spurious loss. A new window is needed before changing mode again.
type lossWindow struct {
	lastSent, lastLost, lastPairs        uint64
	last                                 time.Time
	group, quiet, burst, marginal, drain int
}

func (w *lossWindow) observe(now time.Time, s quic.ConnectionStats, pairs uint64) {
	if w.last.IsZero() || now.Sub(w.last) > 5*time.Second || s.PacketsSent < w.lastSent {
		*w = lossWindow{lastSent: s.PacketsSent, lastLost: s.PacketsLost, lastPairs: pairs, last: now}
		return
	}
	w.last = now
	n := s.PacketsSent - w.lastSent
	if n < 64 {
		return
	}
	lost := s.PacketsLost - min(s.PacketsLost, w.lastLost)
	w.lastSent, w.lastLost = s.PacketsSent, s.PacketsLost
	// An inflated RTT can indicate an overloaded queue. Avoid adding
	// redundancy while that queue is congested.
	if s.MinRTT > 0 && s.SmoothedRTT > s.MinRTT+max(s.MinRTT/4, 8*time.Millisecond) {
		w.drain = 3
	}
	// Remain quiet through two additional windows so a full bottleneck
	// does not alternate between recovery and a new burst of repairs.
	if w.drain > 0 {
		w.drain--
		w.group, w.quiet, w.burst, w.marginal, w.lastPairs = 0, 0, 0, 0, pairs
		return
	}
	if pairs-min(w.lastPairs, pairs) >= 2 {
		w.burst = 3
	} else if w.burst > 0 {
		w.burst--
	}
	w.lastPairs = pairs
	if lost > 0 && lost*100 >= n {
		w.marginal++
	} else {
		w.marginal = 0
	}
	switch {
	case lost >= 2 && lost*100 >= n*4:
		w.group, w.quiet = 6, 0
	case w.marginal >= 2 || (lost >= 2 && lost*100 >= n):
		w.group, w.quiet = 10, 0
	case lost == 0 || lost*200 < n:
		w.quiet++
		if w.quiet >= 2 {
			w.group = 0
		}
	default:
		// One isolated loss (e.g. an MTU probe) cannot enable repair.
		w.quiet = 0
	}
}

// ControllerFactory creates a fresh extended congestion controller per QUIC
// connection. The v3.1 meter observes loss without replacing the controller's
// own feedback or enabling full per-packet trace recording.
type ControllerFactory func(*quic.Conn) congestion.CongestionControlEx

type lossClock interface {
	DatagramSentTime(congestion.PacketNumber) monotime.Time
}

type meteredController struct {
	congestion.CongestionControlEx
	clock           lossClock
	lostAt          atomic.Int64
	lost            atomic.Uint64
	lostBytes       atomic.Uint64
	nextLost, pairs atomic.Uint64
}

func (m *meteredController) OnCongestionEvent(number congestion.PacketNumber, lost, prior congestion.ByteCount) {
	// Zero byte events (ECN) are not loss. The per-packet callback excludes
	// MTU probes. Do not count the batched OnCongestionEventEx a second time.
	if lost > 0 {
		if m.clock != nil {
			m.lostAt.Store(int64(m.clock.DatagramSentTime(number)))
		}
		// Passing through the extended callback unchanged keeps BBR intact.
		if expected := m.nextLost.Swap(uint64(number) + 1); expected != 0 && expected == uint64(number) {
			m.pairs.Add(1)
		}
		m.lost.Add(1)
		m.lostBytes.Add(uint64(lost))
	}
	m.CongestionControlEx.OnCongestionEvent(number, lost, prior)
}

type pathMeter struct {
	conn   *quic.Conn
	cc     *meteredController
	losses *groupLossLog
	train  func()
	ramp   func()
}

// The controller runs on QUIC's goroutine. Signal the type of load once,
// without swapping it or resetting its estimates on a live connection.
func (m pathMeter) markDatagramPath(initiator bool) {
	if m.cc != nil {
		if marker, ok := m.cc.CongestionControlEx.(interface{ MarkDatagramPath(bool) }); ok {
			marker.MarkDatagramPath(initiator)
		}
	}
}

func (m pathMeter) stats() quic.ConnectionStats {
	s := m.conn.ConnectionStats()
	if m.cc != nil {
		// This QUIC library updates the built-in loss counts only for CUBIC.
		s.PacketsLost = m.cc.lost.Load()
		s.BytesLost = m.cc.lostBytes.Load()
	}
	return s
}
