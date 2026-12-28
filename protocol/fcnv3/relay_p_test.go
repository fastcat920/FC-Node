package fcnv3

import (
	"context"
	"io"
	"net"
	"testing"
	"time"
)

type pTestSource struct{ frames [][]byte }

func (s *pTestSource) ReceiveDatagram(context.Context) ([]byte, error) {
	if len(s.frames) == 0 {
		return nil, io.EOF
	}
	p := s.frames[0]
	s.frames = s.frames[1:]
	return p, nil
}
func (s *pTestSource) DrainFCN(dst [][]byte) int {
	n := copy(dst, s.frames)
	s.frames = s.frames[n:]
	return n
}

type pTestSink struct {
	data  []byte
	calls int
}

func (s *pTestSink) WriteFCNBatch(ps [][]byte) error {
	s.calls++
	for _, p := range ps {
		s.data = append(s.data, p[0])
	}
	return nil
}
func TestPDrain(t *testing.T) {
	src := new(pTestSource)
	for i := 0; i < 19; i++ {
		src.frames = append(src.frames, []byte{0, byte(i)})
	}
	sink := new(pTestSink)
	ctx := context.Background()
	r := &burstReader{life: ctx, source: src, expanded: true}
	f := &datagramFEC{}
	f.forwardBatches(ctx, r, src, sink, func() {}, nil)
	if len(sink.data) != 19 || sink.calls != 3 {
		t.Fatal(len(sink.data), sink.calls)
	}
	for i, x := range sink.data {
		if i != int(x) {
			t.Fatal(i, x)
		}
	}
}
func TestPConnectedUDP(t *testing.T) {
	srv, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	c, err := net.DialUDP("udp4", nil, srv.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	deadline := time.Now().Add(2 * time.Second)
	c.SetDeadline(deadline)
	srv.SetDeadline(deadline)
	f := &datagramFEC{}
	if _, sink, _ := f.batchUpstream(c); sink != nil {
		t.Fatal("legacy path changed")
	}
	f.batchRelay = true
	r, w, free := f.batchUpstream(c)
	if free == nil {
		t.Fatal("batch slot unavailable")
	}
	defer free()
	if err := w.WriteFCNBatch([][]byte{{1}, {2, 2}, {3, 3, 3}}); err != nil {
		t.Fatal(err)
	}
	var p [MaxUDPPayload + 1]byte
	for i := 1; i <= 3; i++ {
		n, a, err := srv.ReadFromUDP(p[:])
		if err != nil || n != i || int(p[0]) != i {
			t.Fatal(n, err)
		}
		if _, err = srv.WriteToUDP(p[:n], a); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 3; i++ {
		n, err := r.Read(p[:])
		if err != nil || n != i || int(p[0]) != i {
			t.Fatal(n, err)
		}
	}
}
