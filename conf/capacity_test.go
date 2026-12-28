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
	cfg, err := load(`{"EnableV31":true,"MaxConnections":500,"MaxConnectionsPerIP":40,"IdleTimeoutSeconds":35}`)
	if err != nil {
		t.Fatal(err)
	}
	defaults, _ := cfg.NodeConfigs[0].FCNV3.WithDefaults()
	custom := cfg.NodeConfigs[1].FCNV3
	if defaults.EnableV31 || !custom.EnableV31 || defaults.MaxConnections != 2048 || defaults.MaxConnectionsPerIP != 0 || custom.MaxConnections != 500 || custom.MaxConnectionsPerIP != 40 || custom.IdleTimeoutSeconds != 35 {
		t.Fatalf("unexpected limits: %+v %+v", defaults, custom)
	}
	for _, profile := range []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "P", "Q"} {
		experimental, err := load(`{"V32Experiment":"` + profile + `"}`)
		if err != nil || experimental.NodeConfigs[1].FCNV3.V32Experiment != profile || defaults.V32Experiment != "" {
			t.Fatalf("invalid experiment %s selection: %v", profile, err)
		}
	}
	for _, bad := range []string{`{"V32Experiment":"e"}`, `{"V32Experiment":"f"}`, `{"V32Experiment":"g"}`, `{"V32Experiment":"h"}`, `{"V32Experiment":"i"}`, `{"V32Experiment":"j"}`, `{"V32Experiment":"k"}`, `{"V32Experiment":"l"}`, `{"V32Experiment":"M"}`, `{"V32Experiment":"IP"}`, `{"V32Experiment":"Gq"}`, `{"V32Experiment":"d"}`, `{"V32Experiment":"auto"}`, `{"MaxConnections":-1}`, `{"MaxConnectionsPerIP":-1}`, `{"MaxConnections":1,"MaxConnectionsPerIP":2}`, `{"IdleTimeoutSeconds":-1}`, `{"MaxPendingStreams":-1}`, `{"StreamWaitMillis":501}`, `{"MaxQUICStreams":32,"MaxStreamsPerConnection":64}`, `{"MaxStreams":32,"MaxUDPStreams":64}`} {
		if _, err := load(bad); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}
