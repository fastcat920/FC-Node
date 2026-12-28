package fcnv3

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	http "github.com/metacubex/http"
	"github.com/metacubex/quic-go"
	"github.com/metacubex/quic-go/congestion"
)

func TestV31Negotiation(t *testing.T) {
	for _, clientOn := range []bool{false, true} {
		for _, serverOn := range []bool{false, true} {
			t.Run(fmt.Sprintf("client-%v/server-%v", clientOn, serverOn), func(t *testing.T) {
				tcp, _ := startTestEcho(t)
				udp, _ := startUDPTestEcho(t)
				s, cfg := startTestServer(t, tcp, func(s *ServerConfig) {
					s.EnableV31 = serverOn
					s.UDPTargets = []string{udp}
				})
				cfg.EnableUDP, cfg.EnableV31 = true, clientOn
				c := newTestClient(t, cfg)
				for _, p := range []struct {
					q       *quic.Config
					enabled bool
				}{{s.quicOptions(), serverOn}, {c.quicOptions(), clientOn}} {
					if p.q.DisablePathMTUDiscovery || (p.q.InitialPacketSize == 1200) != p.enabled || p.q.Allow0RTT {
						t.Fatal("unexpected initial path profile")
					}
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				a := dialTestUDP(t, ctx, c, udp)
				if a.V31() != (clientOn && serverOn) {
					t.Fatal("unexpected negotiation")
				}
				for _, n := range []int{0, 1, 47, 48, MaxUDPPayload} {
					checkUDPEcho(t, ctx, a, bytes.Repeat([]byte{0x19}, n))
				}
				if !errors.Is(a.SendDatagram(make([]byte, MaxUDPPayload+1)), ErrUDPPayloadTooLarge) {
					t.Fatal("oversize should be rejected")
				}
				if a.V31() {
					// Exercise maximum-sized protected frames on a real HTTP/3 stream.
					a.fec.loss.group = 6
					for i := 0; i < 6; i++ {
						checkUDPEcho(t, ctx, a, bytes.Repeat([]byte{byte(i)}, MaxUDPPayload))
					}
					if c.FECStats().RepairSent != 1 || s.FECStats().Negotiated != 1 {
						t.Fatalf("client=%+v server=%+v", c.FECStats(), s.FECStats())
					}
				} else if c.FECStats().Protected != 0 || (clientOn && c.FECStats().Legacy != 1) {
					t.Fatal("legacy association received a protected datagram")
				}
				checkEchoAndHalfClose(t, dialTestStream(t, ctx, c, tcp), []byte("tcp unchanged"))
				bad := cfg
				bad.Secret = wrongSecret
				if _, err := newTestClient(t, bad).DialUDP(ctx, udp); !errors.Is(err, ErrRejected) {
					t.Fatalf("invalid credentials accepted or unexpected failure: %v", err)
				}
			})
		}
	}
	h := http.Header{}
	for _, v := range [][]string{nil, {"unknown"}, {v31Offer, v31Offer}, {v31Offer + ", other"}} {
		h[http.CanonicalHeaderKey(v31Header)] = v
		if supportsV31(h) {
			t.Fatal("accepted ambiguous or unknown offer")
		}
	}
}

func TestV31LossHysteresis(t *testing.T) {
	var w lossWindow
	now := time.Now()
	for _, step := range []struct {
		sent, lost uint64
		want       int
	}{
		{0, 0, 0}, {63, 4, 0}, {64, 4, 6}, {128, 6, 10}, {192, 5, 10}, {256, 5, 0},
		{320, 6, 0}, {384, 14, 6},
	} {
		w.observe(now, quic.ConnectionStats{PacketsSent: step.sent, PacketsLost: step.lost}, 0)
		if w.group != step.want {
			t.Fatalf("%+v: group %d", step, w.group)
		}
	}
	w.observe(now.Add(6*time.Second), quic.ConnectionStats{PacketsSent: 512, PacketsLost: 40}, 0)
	if w.group != 0 {
		t.Fatal("protection survived stale sample")
	}
}

type wireQueue struct {
	packets [][]byte
	errAt   int
}

func (q *wireQueue) SendDatagram(p []byte) error {
	if q.errAt == len(q.packets)+1 {
		return io.ErrShortWrite
	}
	q.packets = append(q.packets, bytes.Clone(p))
	return nil
}
func (q *wireQueue) ReceiveDatagram(context.Context) ([]byte, error) {
	if len(q.packets) == 0 {
		return nil, io.EOF
	}
	p := q.packets[0]
	q.packets = q.packets[1:]
	return p, nil
}
func testRepair(k int) *datagramFEC {
	stats := func() quic.ConnectionStats { return quic.ConnectionStats{} }
	f := &datagramFEC{stats: stats, metrics: &fecCounters{}}
	f.observe(time.Now())
	f.loss.group = k
	return f
}

func TestV31RepairReorderingAndDuplicates(t *testing.T) {
	for _, k := range []int{6, 10} {
		f := testRepair(k)
		q := &wireQueue{}
		expected := make([][]byte, k)
		for i := range k {
			expected[i] = bytes.Repeat([]byte{byte(i)}, MaxUDPPayload-i)
			if err := f.send(q, expected[i]); err != nil {
				t.Fatal(err)
			}
		}
		if len(q.packets) != k+1 {
			t.Fatal("no repair sent")
		}
		for missing := range k {
			for _, rev := range []bool{true, false} {
				input := &wireQueue{}
				for i, p := range q.packets {
					if missing != i {
						input.packets = append(input.packets, p, p)
					}
				}
				if rev {
					slices.Reverse(input.packets)
				}
				input.packets = append(input.packets, q.packets[missing])
				r := testRepair(0)
				seen := make(map[byte]bool)
				for {
					got, err := r.receive(t.Context(), input, nil)
					if err == io.EOF {
						break
					}
					if err != nil || len(got) == 0 || int(got[0]) >= k || seen[got[0]] || !bytes.Equal(got, expected[got[0]]) {
						t.Fatalf("bad datagram: length=%d err=%v", len(got), err)
					}
					seen[got[0]] = true
				}
				if len(seen) != k || r.metrics.recovered.Load() != 1 {
					t.Fatalf("repair failed: %d %v %+v", missing, rev, r.metrics.snapshot())
				}
			}
		}
		r := testRepair(0)
		for _, p := range q.packets[2:] {
			r.decode(p)
		}
		if r.metrics.recovered.Load() != 0 {
			t.Fatal("attempted to reconstruct two missing packets")
		}
	}
}

func TestV31WindowAndMalformedFrames(t *testing.T) {
	f := testRepair(0)
	p := make([]byte, fecHeader+64)
	p[0], p[1] = fecContext, 6<<4
	for _, id := range []uint32{0xfffffffe, 0xffffffff, 0, 2, 1, 32, 31} {
		binary.BigEndian.PutUint32(p[2:], id)
		if f.decode(p) == nil || f.decode(p) != nil {
			t.Fatal("sequence or duplicate handling", id)
		}
	}
	binary.BigEndian.PutUint32(p[2:], 16)
	if f.decode(p) != nil {
		t.Fatal("stale datagram outside bounded window")
	}
	for _, bad := range [][]byte{nil, {1, 0x66}, {1, 0xff, 0, 0, 0, 0}, make([]byte, MaxUDPPayload+fecHeader+3), {1, 0x67, 0, 0, 0, 0}} {
		if f.decode(bad) != nil {
			t.Fatal("malformed frame accepted")
		}
	}
	q := &wireQueue{}
	tx := testRepair(6)
	for i := 0; i < 6; i++ {
		_ = tx.send(q, make([]byte, 512))
	}
	binary.BigEndian.PutUint16(q.packets[6][fecHeader:], 0xffff)
	r := testRepair(0)
	for _, p := range q.packets[1:] {
		r.decode(p)
	}
	if r.metrics.recovered.Load() != 0 || r.metrics.invalid.Load() != 1 {
		t.Fatal("invalid length was accepted")
	}
}

func TestV31BudgetAndRepairFailure(t *testing.T) {
	for _, n := range []int{0, 1, 47, 48, 80, 128, 220, 300, 512, MaxUDPPayload} {
		f := testRepair(6)
		q := &wireQueue{}
		for i := range 6 {
			if err := f.send(q, make([]byte, n)); err != nil {
				t.Fatal(err)
			}
			var total int
			for _, p := range q.packets {
				total += len(p)
			}
			base := (i + 1) * (n + 1)
			if 5*(total-base) > base || int(f.metrics.extraBytes.Load()) != total-base {
				t.Fatalf("budget exceeded: %d/%d", total, base)
			}
		}
	}
	f := testRepair(6)
	q := &wireQueue{errAt: 7}
	for range 6 {
		if err := f.send(q, make([]byte, 512)); err != nil {
			t.Fatal(err)
		}
	}
	if f.metrics.repairSkipped.Load() != 1 {
		t.Fatal("failed repair propagated or uncounted")
	}
	q.errAt = 0
	for i := range 6 {
		if err := f.send(q, make([]byte, 1100-i*190)); err != nil {
			t.Fatal(err)
		}
	}
	if f.metrics.repairSkipped.Load() != 2 {
		t.Fatal("uneven group exceeded budget")
	}
}

func TestV31ConcurrentSend(t *testing.T) {
	f := testRepair(6)
	q := &wireQueue{}
	var wg sync.WaitGroup
	for i := range 60 {
		wg.Go(func() {
			if err := f.send(q, bytes.Repeat([]byte{byte(i)}, 512)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(q.packets) != 70 {
		t.Fatal("concurrent group corruption")
	}
}

type testCC struct {
	congestion.CongestionControlEx
	calls int
}

func (c *testCC) OnCongestionEvent(_ congestion.PacketNumber, _, _ congestion.ByteCount) { c.calls++ }

func TestV31ControllerCountsOnlyLoss(t *testing.T) {
	cc := &testCC{}
	m := &meteredController{CongestionControlEx: cc}
	m.OnCongestionEvent(1, 0, 9000)
	m.OnCongestionEvent(2, 1210, 9000)
	if m.lost.Load() != 1 || m.lostBytes.Load() != 1210 || cc.calls != 2 {
		t.Fatal("loss meter affected controller behavior")
	}
}

func TestV31BurstAndCongestion(t *testing.T) {
	f := testRepair(6)
	f.loss.burst = 3
	q := &wireQueue{}
	for i := range 18 {
		if err := f.send(q, bytes.Repeat([]byte{byte(i)}, 650)); err != nil {
			t.Fatal(err)
		}
	}
	if len(q.packets) != 21 || f.metrics.interleaved.Load() != 18 {
		t.Fatal("expected three interleaved groups")
	}
	q.packets = append(q.packets[:4], q.packets[7:]...)
	r := testRepair(0)
	seen := map[byte]bool{}
	for {
		p, err := r.receive(t.Context(), q, nil)
		if err == io.EOF {
			break
		}
		if err != nil || len(p) != 650 || seen[p[0]] || !bytes.Equal(p, bytes.Repeat([]byte{p[0]}, 650)) {
			t.Fatal("bad burst repair", err)
		}
		seen[p[0]] = true
	}
	if len(seen) != 18 || r.metrics.recovered.Load() != 3 {
		t.Fatal("did not repair three-packet burst")
	}
	now := time.Now()
	var w lossWindow
	w.observe(now, quic.ConnectionStats{}, 0)
	w.observe(now, quic.ConnectionStats{PacketsSent: 64, PacketsLost: 4}, 2)
	if w.burst != 3 || w.group == 0 {
		t.Fatal("did not detect adjacent losses")
	}
	w.observe(now, quic.ConnectionStats{PacketsSent: 128, PacketsLost: 8, MinRTT: 30 * time.Millisecond, SmoothedRTT: 95 * time.Millisecond}, 4)
	if w.group != 0 || w.burst != 0 {
		t.Fatal("redundancy must stop on queue inflation")
	}
	for i := 1; i <= 3; i++ {
		w.observe(now, quic.ConnectionStats{PacketsSent: uint64(128 + 64*i), PacketsLost: uint64(8 + 4*i)}, 4)
		if (i <= 2) != (w.group == 0) {
			t.Fatal("unexpected queue recovery window", i, w)
		}
	}
}

func TestV31BudgetEveryPayloadSize(t *testing.T) {
	for n := fecMinSize; n <= MaxUDPPayload; n++ {
		k := groupSize(6, n)
		if k < 6 || k > 12 || 5*(fecRepairHeader+n+(fecHeader-1)*k) > (n+1)*k {
			t.Fatalf("size %d: bad group %d", n, k)
		}
	}
}
