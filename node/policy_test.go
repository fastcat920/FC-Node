package node

import (
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/FC-Node/conf"
	"github.com/fastcat920/FC-Node/core"
	"github.com/xtls/xray-core/common/geodata"
	"google.golang.org/protobuf/proto"
)

func TestManagedGeoAndDNS(t *testing.T) {
	t.Setenv("xray.location.asset", t.TempDir())
	raw, err := proto.Marshal(&geodata.GeoSiteList{Entry: []*geodata.GeoSite{{Code: "TEST", Domain: []*geodata.Domain{{Type: geodata.Domain_Full, Value: "example.net"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	ips, err := proto.Marshal(&geodata.GeoIPList{Entry: []*geodata.GeoIP{{Code: "TEST", Cidr: []*geodata.CIDR{{Ip: []byte{192, 0, 2, 0}, Prefix: 24}}}}})
	if err != nil {
		t.Fatal(err)
	}
	var corrupt atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case corrupt.Load():
			w.Write([]byte("broken"))
		case r.URL.Path == "/ip":
			w.Write(ips)
		default:
			w.Write(raw)
		}
	}))
	defer srv.Close()
	cfg := conf.NodeConfig{APIHost: "panel", NodeID: 1, GeoData: conf.GeoConfig{GeoSite: conf.GeoSource{URL: srv.URL, SHA256: fmt.Sprintf("%x", sha256.Sum256(raw))}, GeoIP: conf.GeoSource{URL: srv.URL + "/ip"}, RefreshInterval: time.Hour}}
	snap, err := prepareGeo(&cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	info := &panel.NodeInfo{Tag: "one", Common: &panel.CommonNode{DNS: []conf.DNSUpstream{{Address: "127.0.0.1", Port: 5353, Via: "Default", Domains: []string{"geosite:test"}}}, Routes: []panel.Route{{Action: "block", Match: []string{"geosite:test"}}}}}
	info.Common.Routes = append(info.Common.Routes, panel.Route{Action: "block_ip", Match: []string{"geoip:test"}})
	snap.bind(info)
	dns, _, routes, err := core.GetCustomConfig([]*panel.NodeInfo{info})
	if err != nil {
		t.Fatal(err)
	}
	if dns.NameServer[0].Tag != routes.Rule[0].InboundTag[0] || routes.Rule[0].GetTag() != "Default" {
		t.Fatal("DNS egress route did not precede UDP interception")
	}
	if err = snap.commit(); err != nil {
		t.Fatal(err)
	}
	info.Common.DNS[0].Via = "missing"
	if _, _, _, err = core.GetCustomConfig([]*panel.NodeInfo{info}); err == nil {
		t.Fatal("unknown outbound accepted")
	}
	info.Common.DNS = nil
	info.Common.Routes[0].Match = []string{"geosite:absent"}
	snap.bind(info)
	if _, _, _, err = core.GetCustomConfig([]*panel.NodeInfo{info}); err == nil {
		t.Fatal("missing category accepted")
	}
	corrupt.Store(true)
	old := time.Now().Add(-2 * time.Hour)
	if err = os.Chtimes(snap.manifest, old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := prepareGeo(&cfg, false); err == nil {
		t.Fatal("accepted corrupt refresh")
	}
	srv.Close()
	cached, err := prepareGeo(&cfg, true)
	if err != nil || !sameGeo(cached, snap) {
		t.Fatalf("offline recovery: %v", err)
	}
}

func TestCertificateIsolationAndMigration(t *testing.T) {
	dir := t.TempDir()
	legacyCert := filepath.Join(dir, "old.cer")
	legacyKey := filepath.Join(dir, "old.key")
	if err := generateSelfSslCertificate("test.example", legacyCert, legacyKey); err != nil {
		t.Fatal(err)
	}
	prepare := func(host string) *panel.CertInfo {
		c := Controller{conf: &conf.NodeConfig{APIHost: host, NodeID: 1, TrafficDir: dir}, info: &panel.NodeInfo{Common: &panel.CommonNode{CertInfo: &panel.CertInfo{CertMode: "self", CertDomain: "test.example", CertFile: legacyCert, KeyFile: legacyKey}}}}
		if err := c.initTraffic(); err != nil {
			t.Fatal(err)
		}
		if err := c.requestCert(); err != nil {
			t.Fatal(err)
		}
		return c.info.Common.CertInfo
	}
	a, b := prepare("first"), prepare("second")
	if a.CertFile == b.CertFile || a.CertFile == legacyCert {
		t.Fatal("shared certificate cache")
	}
	old, _ := os.ReadFile(legacyCert)
	got, _ := os.ReadFile(a.CertFile)
	if string(old) != string(got) {
		t.Fatal("lost old certificate")
	}
	other := filepath.Join(dir, "new.pem")
	key := filepath.Join(dir, "new.key")
	if err := generateSelfSslCertificate("next.example", other, key); err != nil {
		t.Fatal(err)
	}
	certPEM, _ := os.ReadFile(other)
	keyPEM, _ := os.ReadFile(key)
	if err := writePair(a.CertFile, a.KeyFile, old, keyPEM); err == nil {
		t.Fatal("mismatched pair accepted")
	}
	if err := writePair(a.CertFile, a.KeyFile, certPEM, keyPEM); err != nil {
		t.Fatal(err)
	}
	pair, err := tls.LoadX509KeyPair(a.CertFile, a.KeyFile)
	if err != nil || pair.Leaf.VerifyHostname("next.example") != nil {
		t.Fatal("rotation failed")
	}
}
