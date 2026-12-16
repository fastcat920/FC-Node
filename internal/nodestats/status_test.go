package nodestats

import (
	"github.com/fastcat920/fcnv3"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCapacityLevels(t *testing.T) {
	var s fcnv3.ConnectionStats
	s.MaxStreams, s.MaxConnections, s.MaxUDPStreams = 100, 100, 100
	for n, want := range map[int]string{69: "正常", 70: "繁忙", 90: "繁忙", 91: "容量紧张"} {
		s.UDPStreams = n
		if Level(s) != want {
			t.Fatal(n)
		}
	}
}

func TestSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "capacity.json")
	var st fcnv3.ConnectionStats
	st.ConnectionLimits, _ = st.ConnectionLimits.WithDefaults()
	if err := Write(path, st); err != nil {
		t.Fatal(err)
	}
	if got := Read(path); got != Format(st) {
		t.Fatal(got)
	}
	old := time.Now().Add(-time.Minute)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	if Read(path) != "" {
		t.Fatal("stale snapshot")
	}
}
