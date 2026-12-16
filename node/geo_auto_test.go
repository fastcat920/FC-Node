package node

import (
	"bytes"
	"errors"
	"io"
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

func TestAutomaticGeo(t *testing.T) {
	root := t.TempDir()
	t.Setenv("xray.location.asset", root)
	info := &panel.NodeInfo{Tag: "test", Common: &panel.CommonNode{Routes: []panel.Route{{Action: "block", Match: []string{"domain:example.com"}}}}}
	cfg := conf.GeoConfig{}
	if geoConfig(cfg, info) != cfg {
		t.Fatal("ordinary domains must not trigger a download")
	}
	info.Common.Routes[0].Match = []string{"geosite:netflix"}
	info.Common.Routes = append(info.Common.Routes, panel.Route{Action: "block_ip", Match: []string{"geoip:private", "geoip:cn"}})
	effective := geoConfig(cfg, info)
	if effective.GeoSite.URL == "" || effective.GeoIP.URL == "" {
		t.Fatal("missing sources")
	}
	cfg.GeoSite.URL = "https://custom.invalid/rules"
	if geoConfig(cfg, info).GeoSite != cfg.GeoSite {
		t.Fatal("custom source replaced")
	}
	raw, err := proto.Marshal(&geodata.GeoSiteList{Entry: []*geodata.GeoSite{{Code: "NETFLIX", Domain: []*geodata.Domain{{Type: geodata.Domain_Domain, Value: "netflix.com"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	ips, err := proto.Marshal(&geodata.GeoIPList{Entry: []*geodata.GeoIP{{Code: "CN", Cidr: []*geodata.CIDR{{Ip: []byte{192, 0, 2, 0}, Prefix: 24}}}}})
	if err != nil {
		t.Fatal(err)
	}
	info.Common.Routes[1].Match = []string{"geoip:cn"}
	if os.Getenv("FC_TEST_GEO_FIXTURE") != "" {
		raw, err = os.ReadFile(filepath.Join(os.Getenv("FC_TEST_GEO_FIXTURE"), "GeoSite.dat"))
		if err != nil {
			t.Fatal(err)
		}
		ips, err = os.ReadFile(filepath.Join(os.Getenv("FC_TEST_GEO_FIXTURE"), "GeoIP.dat"))
		if err != nil {
			t.Fatal(err)
		}
	}
	var count atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		if r.URL.Path == "/geosite" {
			w.Write(raw)
		} else {
			w.Write(ips)
		}
	}))
	defer remote.Close()
	cache := t.TempDir()
	t.Setenv("FC_NODE_GEO_CACHE", cache)
	transport := http.DefaultTransport
	defer func() { http.DefaultTransport = transport }()
	http.DefaultTransport = geoTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "raw.githubusercontent.com" {
			return nil, errors.New("raw unavailable")
		}
		if r.URL.Host != "github.com" {
			return nil, errors.New("unexpected request")
		}
		if filepath.Base(r.URL.Path) == "geosite.dat" {
			r.URL.Path = "/geosite"
		} else {
			r.URL.Path = "/geoip"
		}
		r.URL.Scheme = "http"
		r.URL.Host = remote.Listener.Addr().String()
		return transport.RoundTrip(r)
	})
	n := conf.NodeConfig{APIHost: "panel", NodeID: 1, GeoData: effective}
	snap, err := prepareGeo(&n, false)
	if err != nil {
		t.Fatal(err)
	}
	n.NodeID = 2
	if _, err = prepareGeo(&n, false); err != nil {
		t.Fatal(err)
	}
	n.NodeID = 1
	if count.Load() != 2 {
		t.Fatal("expected one download per asset", count.Load())
	}
	snap.bind(info)
	if _, _, _, err = core.GetCustomConfig([]*panel.NodeInfo{info}); err != nil {
		t.Fatal(err)
	}
	if err = snap.commit(); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-25 * time.Hour)
	for _, p := range []string{snap.manifest, filepath.Join(cache, "geoip.json"), filepath.Join(cache, "geosite.json")} {
		if err = os.Chtimes(p, old, old); err != nil {
			t.Fatal(err)
		}
	}
	http.DefaultTransport = geoTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader([]byte("broken")))}, nil
	})
	if _, err = prepareGeo(&n, false); err == nil {
		t.Fatal("accepted invalid update")
	}
	cached, err := prepareGeo(&n, true)
	if err != nil || !sameGeo(snap, cached) {
		t.Fatal("last accepted snapshot lost", err)
	}
	if err = os.WriteFile(filepath.Join(root, "geosite.dat"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	info.Common.Routes[0].Match = []string{"geosite:netflix"}
	if geoConfig(conf.GeoConfig{}, info).GeoSite.URL != "" {
		t.Fatal("local database overridden")
	}
}

type geoTransport func(*http.Request) (*http.Response, error)

func (f geoTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
