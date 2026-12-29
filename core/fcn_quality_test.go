package core

import (
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestSocketDropMatch(t *testing.T) {
	fixture := "0: local peer st q tr retr uid timeout 123 2 ptr 17\n1: local peer st q tr retr uid timeout 1234 2 ptr 0\n"
	for id, want := range map[string]uint64{"123": 17, "1234": 0} {
		if got, ok := socketDrops(strings.NewReader(fixture), id); !ok || got != want {
			t.Fatal(id, got, ok)
		}
	}
	if _, ok := socketDrops(strings.NewReader(fixture), "12"); ok {
		t.Fatal("partial match")
	}
}
func TestFirstReadCounters(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	m := new(outboundMetrics)
	c := &fcnV3DispatchConn{Conn: a, metrics: m}
	a.SetReadDeadline(time.Now().Add(-time.Second))
	c.Read(make([]byte, 1))
	c.Read(make([]byte, 1))
	if m.reply.attempts.Load() != 1 || m.reply.timeouts.Load() != 1 {
		t.Fatal("timeout counted incorrectly")
	}
	a.SetReadDeadline(time.Time{})
	c = &fcnV3DispatchConn{Conn: a, metrics: m}
	go func() { b.Write([]byte("x")); b.Close() }()
	if _, err := io.ReadAll(c); err != nil {
		t.Fatal(err)
	}
	if m.reply.attempts.Load() != 2 || m.reply.failed.Load() != 1 {
		t.Fatal("EOF after data counted as failure")
	}
}
