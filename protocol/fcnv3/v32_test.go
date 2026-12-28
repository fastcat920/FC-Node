package fcnv3

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	http "github.com/metacubex/http"
	"github.com/metacubex/quic-go"
)

func TestV32Negotiation(t *testing.T) {
	type version struct {
		on  bool
		exp string
	}
	versions := []version{{false, ""}, {true, ""}, {false, ExperimentA}, {false, ExperimentB}}
	for _, client := range versions {
		for _, node := range versions {
			t.Run(fmt.Sprintf("c=%v/s=%v", client, node), func(t *testing.T) {
				tcp, _ := startTestEcho(t)
				udp, _ := startUDPTestEcho(t)
				s, cfg := startTestServer(t, tcp, func(c *ServerConfig) {
					c.EnableV31, c.V32Experiment = node.on, node.exp
					c.UDPTargets = []string{udp}
				})
				cfg.EnableUDP, cfg.EnableV31, cfg.V32Experiment = true, client.on, client.exp
				c := newTestClient(t, cfg)
				ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
				defer cancel()
				a := dialTestUDP(t, ctx, c, udp)
				xor := (client.on || client.exp != "") && (node.on || node.exp != "")
				dual := client.exp == ExperimentB && node.exp == ExperimentB
				if a.V31() != xor || a.DualRepair() != dual || (s.FECStats().DualNegotiated == 1) != dual {
					t.Fatal("incorrect negotiation")
				}
				if xor && (a.fec.quality != nil) != (client.exp != "") {
					t.Fatal("changed v3.1 policy")
				}
				for _, n := range []int{0, 47, 48, 184, MaxUDPPayload} {
					checkUDPEcho(t, ctx, a, bytes.Repeat([]byte{0xa3}, n))
				}
				if c.FECStats().ExtraBytes != 0 || s.FECStats().ExtraBytes != 0 {
					t.Fatal("healthy path overhead")
				}
				if dual {
					bad := cfg
					bad.Secret = wrongSecret
					if _, err := newTestClient(t, bad).DialUDP(ctx, udp); !errors.Is(err, ErrRejected) {
						t.Fatal(err)
					}
				}
			})
		}
	}
	h := http.Header{}
	h.Set(v31Header, v31Offer)
	for _, v := range [][]string{nil, {"other"}, {dualOffer, dualOffer}, {dualOffer + ", other"}} {
		h[http.CanonicalHeaderKey(dualHeader)] = v
		if supportsDual(h) {
			t.Fatal("ambiguous second equation")
		}
	}
	h.Set(dualHeader, dualOffer)
	if !supportsDual(h) {
		t.Fatal("missing offer")
	}
	h.Del(v31Header)
	if supportsDual(h) {
		t.Fatal("accepted dual header alone")
	}
	for _, bad := range []string{"3.2", "a", "C", "D", "E", "F", "e", "f", "G", "g", "H", "h", "I", "i", "J", "j", "K", "k", "L", "l", "M", "IP", " A", "unknown"} {
		if _, err := NewClient(Config{V32Experiment: bad, Endpoint: "127.0.0.1:443", Account: "alice", Secret: wrongSecret}); err == nil {
			t.Fatalf("accepted bad profile or missing controllers: %q", bad)
		}
	}
}

func TestV32PathQuality(t *testing.T) {
	var out lossWindow
	var w qualityWindow
	now := time.Now()
	if longPath(quic.ConnectionStats{MinRTT: 100 * time.Millisecond, SmoothedRTT: 100 * time.Millisecond}) {
		t.Fatal("unmeasured default RTT enabled a larger window")
	}
	snapshot := quic.ConnectionStats{MinRTT: 150*time.Millisecond + 84*time.Nanosecond, SmoothedRTT: 150 * time.Millisecond, MeanDeviation: 10 * time.Millisecond}
	if !longPath(snapshot) {
		t.Fatal("stable high RTT ignored")
	}
	snapshot.PacketsLost = 1
	if longPath(snapshot) {
		t.Fatal("loss should suppress large startup window")
	}
	snapshot.PacketsLost = 0
	w.observe(&out, now, snapshot, 0)
	var pairs uint64
	advance := func(n, l, p uint64) {
		snapshot.PacketsSent += n
		snapshot.PacketsLost += l
		pairs += p
		now = now.Add(10 * time.Millisecond)
		w.observe(&out, now, snapshot, pairs)
	}
	advance(16, 1, 0)
	if out.group != 0 {
		t.Fatal("isolated loss activated repair")
	}
	advance(16, 1, 0)
	if out.group != 8 {
		t.Fatal("no fast trigger", out)
	}
	advance(3, 3, 2)
	if out.group != 6 || out.burst == 0 || !w.severe {
		t.Fatal("burst not detected promptly", out)
	}
	for range 6 {
		advance(16, 0, 0)
	}
	if out.group != 12 || w.severe {
		t.Fatal("did not taper")
	}
	for range 4 {
		advance(16, 0, 0)
	}
	if out.group != 0 || out.burst != 0 {
		t.Fatal("healthy path remained protected")
	}
	snapshot.SmoothedRTT = 300 * time.Millisecond
	if longPath(snapshot) {
		t.Fatal("queue should suppress startup gain")
	}
	advance(16, 4, 2)
	if out.group != 0 {
		t.Fatal("congested path protected")
	}
	snapshot.SmoothedRTT = 150 * time.Millisecond
	for range 4 {
		advance(16, 3, 1)
		if out.group != 0 {
			t.Fatal("queue hold expired early")
		}
	}
	advance(16, 3, 1)
	if out.group == 0 {
		t.Fatal("did not resume")
	}
	now = now.Add(6 * time.Second)
	advance(16, 3, 1)
	if out.group != 0 {
		t.Fatal("state survived idle")
	}
	advance(16, 3, 1)
	snapshot.PacketsLost = 0
	advance(16, 0, 0)
	if out.group != 0 {
		t.Fatal("counter rollback")
	}
}

func dualTestFEC() *datagramFEC {
	f := testRepair(6)
	f.quality = &qualityWindow{severe: true, last: time.Now()}
	f.dual = true
	return f
}

func dualTestPackets(t *testing.T) ([][]byte, [][]byte) {
	t.Helper()
	f, q := dualTestFEC(), &wireQueue{}
	p := make([][]byte, dualK)
	for i := range dualK {
		p[i] = make([]byte, MaxUDPPayload-i*5)
		for j := range p[i] {
			p[i][j] = byte(i*53 + j*17 + j/256)
		}
		if err := f.send(q, p[i]); err != nil {
			t.Fatal(err)
		}
	}
	if len(q.packets) != dualK+2 || f.metrics.secondSent.Load() != 1 || f.metrics.dualGroups.Load() != 1 {
		t.Fatal("no second repair")
	}
	return p, q.packets
}

func checkDelivery(t *testing.T, p, input [][]byte, expected int) *datagramFEC {
	t.Helper()
	f := dualTestFEC()
	q := &wireQueue{packets: input}
	seen := map[byte]bool{}
	for {
		payload, err := f.receive(t.Context(), q, nil)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || len(payload) == 0 || seen[payload[0]] || !slices.ContainsFunc(p, func(src []byte) bool { return bytes.Equal(src, payload) }) {
			t.Fatalf("delivery error %v, size %d", err, len(payload))
		}
		seen[payload[0]] = true
	}
	if len(seen) != expected {
		t.Fatalf("delivered %d, want %d, stats=%+v", len(seen), expected, f.metrics.snapshot())
	}
	return f
}

func TestV32AnyTwoErasures(t *testing.T) {
	p, wire := dualTestPackets(t)
	rng := rand.New(rand.NewPCG(801, 931))
	for a := range len(wire) {
		for b := a; b < len(wire); b++ {
			for order := range 3 {
				in := make([][]byte, 0)
				for i, packet := range wire {
					if i != a && i != b {
						in = append(in, packet, packet)
					}
				}
				if order == 1 {
					slices.Reverse(in)
				}
				if order == 2 {
					rng.Shuffle(len(in), func(i, j int) { in[i], in[j] = in[j], in[i] })
				}
				r := checkDelivery(t, p, in, dualK)
				if r.metrics.invalid.Load() != 0 {
					t.Fatal("invalid valid parity", a, b)
				}
				if a != b && b < dualK && r.metrics.twoRecovered.Load() != 1 {
					t.Fatal("expected two recovered shards")
				}
				checkDelivery(t, p, append(in, wire[a], wire[b]), dualK)
			}
		}
	}
	checkDelivery(t, p, wire[3:], dualK-3)
	if testRepair(6).decode(wire[0]) != nil {
		t.Fatal("unnegotiated context")
	}
}

func TestV32MalformedLengthsAndMixedContexts(t *testing.T) {
	p, wire := dualTestPackets(t)
	bad := bytes.Clone(wire[dualK+1])
	binary.BigEndian.PutUint16(bad[fecHeader:], 0xffff)
	in := append(slices.Clone(wire[2:dualK+1]), bad)
	r := checkDelivery(t, p, in, dualK-2)
	if r.metrics.invalid.Load() == 0 {
		t.Fatal("bad lengths accepted")
	}
	r = dualTestFEC()
	r.decode(wire[0])
	mixed := bytes.Clone(wire[1])
	mixed[0] = fecContext
	if r.decode(mixed) != nil || r.decode(wire[1]) == nil {
		t.Fatal("context changed within group")
	}
	for _, index := range []byte{0x6a, 0xce, 0xcd, 0x0f} {
		if r.decode([]byte{2, index, 0, 0, 0, 0, 17}) != nil {
			t.Fatal("malformed header")
		}
	}
	// Parity with bad padding must not manufacture a shorter payload.
	bad = bytes.Clone(wire[dualK+1])
	bad[len(bad)-1] ^= 1
	r = checkDelivery(t, p, append(slices.Clone(wire[:dualK-2]), wire[dualK], bad), dualK-2)
	if r.metrics.invalid.Load() == 0 {
		t.Fatal("bad padding accepted")
	}
}

func TestV32BudgetAndCadence(t *testing.T) {
	for _, size := range []int{48, 120, 183, 184, 900, 1150, -1} {
		f, q := dualTestFEC(), &wireQueue{}
		var base, total, prev int
		for i := range 72 {
			n := size
			if n < 0 {
				n = MaxUDPPayload
				if i%12 > 0 {
					n = 48
				}
			}
			if err := f.send(q, make([]byte, n)); err != nil {
				t.Fatal(err)
			}
			base += n + 1
			for _, p := range q.packets[prev:] {
				total += len(p)
			}
			prev = len(q.packets)
			if 5*(total-base) > base || f.metrics.extraBytes.Load() != uint64(total-base) {
				t.Fatal("budget exceeded", size, i)
			}
		}
		if (size >= 184) != (f.metrics.secondSent.Load() > 0) {
			t.Fatalf("second repair %d %+v", size, f.metrics.snapshot())
		}
	}
	f := dualTestFEC()
	f.loss.burst = 3
	now := time.Now()
	for _, tc := range []struct {
		interval  time.Duration
		k, stride int
		dual      bool
	}{{3, 12, 2, true}, {10, 12, 1, true}, {20, 6, 1, false}, {50, 0, 1, false}} {
		f.quality.lastData = now.Add(-tc.interval * time.Millisecond)
		f.quality.gap = 0
		if k, n, d := f.layout(now, 900); k != tc.k || n != tc.stride || d != tc.dual {
			t.Fatal(tc, k, n, d)
		}
	}
	q := &wireQueue{errAt: 14}
	f = dualTestFEC()
	for range dualK {
		if err := f.send(q, make([]byte, 900)); err != nil {
			t.Fatal(err)
		}
	}
	if f.metrics.repairSent.Load() != 1 || f.metrics.repairSkipped.Load() != 1 {
		t.Fatal("optional loss miscount")
	}
}

func TestV32LongRunRecovery(t *testing.T) {
	f, q := dualTestFEC(), &wireQueue{}
	f.loss.burst = 12
	f.quality.shortGroup = true
	f.quality.wide = 12
	now := time.Now()
	if k, n, d := f.layout(now, 900); k != 11 || n != 3 || !d {
		t.Fatal(k, n, d)
	}
	if k, _, _ := f.layout(now, 300); k != 12 {
		t.Fatal("short payload exceeded 11+2 budget")
	}
	var packets [][]byte
	for i := range 33 {
		payload := bytes.Repeat([]byte{byte(i)}, 900)
		packets = append(packets, payload)
		if err := f.send(q, payload); err != nil {
			t.Fatal(err)
		}
	}
	if len(q.packets) != 39 || f.metrics.extraBytes.Load()*5 > 33*901 {
		t.Fatalf("bad 11+2 group stats: %+v", f.metrics.snapshot())
	}
	// Six consecutive missing originals at different offsets, two per lane.
	for offset := 0; offset+6 <= 30; offset++ {
		in := append(slices.Clone(q.packets[:offset]), q.packets[offset+6:]...)
		r := checkDelivery(t, packets, in, 33)
		if r.metrics.twoRecovered.Load() != 3 {
			t.Fatal("missing repair", offset)
		}
	}
}

func TestV32SparseFlowAvoidsUnusableHeaders(t *testing.T) {
	f := dualTestFEC()
	now := time.Now()
	f.quality.lastData = now.Add(-time.Second)
	if k, _, _ := f.layout(now, 900); k != 0 {
		t.Fatal("unusable group on sparse flow", k)
	}
}
