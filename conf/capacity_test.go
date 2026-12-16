package conf

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFCNV3LocalLimits(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config.json")
	load := func(settings string) (*Conf, error) {
		t.Helper()
		if err := os.WriteFile(file, []byte(`{"Nodes":[{"NodeID":1},{"NodeID":2,"FCNV3":`+settings+`}]}`), 0600); err != nil {
			t.Fatal(err)
		}
		cfg := New()
		return cfg, cfg.LoadFromPath(file)
	}
	cfg, err := load(`{"MaxConnections":500,"MaxConnectionsPerIP":40,"IdleTimeoutSeconds":35}`)
	if err != nil {
		t.Fatal(err)
	}
	defaults, _ := cfg.NodeConfigs[0].FCNV3.WithDefaults()
	custom := cfg.NodeConfigs[1].FCNV3
	if defaults.MaxConnections != 2048 || defaults.MaxConnectionsPerIP != 0 || custom.MaxConnections != 500 || custom.MaxConnectionsPerIP != 40 || custom.IdleTimeoutSeconds != 35 {
		t.Fatalf("unexpected limits: %+v %+v", defaults, custom)
	}
	for _, bad := range []string{`{"MaxConnections":-1}`, `{"MaxConnectionsPerIP":-1}`, `{"MaxConnections":1,"MaxConnectionsPerIP":2}`, `{"IdleTimeoutSeconds":-1}`, `{"MaxPendingStreams":-1}`, `{"StreamWaitMillis":501}`, `{"MaxQUICStreams":32,"MaxStreamsPerConnection":64}`, `{"MaxStreams":32,"MaxUDPStreams":64}`} {
		if _, err := load(bad); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}
