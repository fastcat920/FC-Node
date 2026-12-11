package cmd

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastcat920/FC-Node/conf"
	"github.com/fastcat920/FC-Node/limiter"
	"github.com/fastcat920/FC-Node/node"
)

func TestBadPanelRouteKeepsBothListeners(t *testing.T) {
	var invalid atomic.Bool
	var secondRequests atomic.Int64
	var listeners []net.Listener
	ports := make(map[string]int)
	for _, id := range []string{"1", "2"} {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ports[id] = l.Addr().(*net.TCPAddr).Port
		listeners = append(listeners, l)
	}
	// Release reserved ports together, immediately before the first activation.
	panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("node_id")
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v2/server/config":
			if id == "2" {
				secondRequests.Add(1)
			}
			cfg := map[string]any{"protocol": "trojan", "server_port": ports[id], "listen_ip": "127.0.0.1", "base_config": map[string]int{"pull_interval": 3600, "push_interval": 3600}}
			if invalid.Load() && id == "1" {
				cfg["routes"] = []map[string]any{{"action": "route", "action_value": "{"}}
			}
			json.NewEncoder(w).Encode(cfg)
		case "/api/v1/server/UniProxy/user":
			fmt.Fprint(w, `{"users":[{"id":42,"uuid":"test-password"}]}`)
		default:
			fmt.Fprint(w, `{"alive":{}}`)
		}
	}))
	defer panel.Close()
	cfg := conf.New()
	for id := 1; id <= 2; id++ {
		cfg.NodeConfigs = append(cfg.NodeConfigs, conf.NodeConfig{APIHost: panel.URL, NodeID: id, TrafficDir: t.TempDir()})
	}
	limiter.Init()
	running := make(map[nodeKey]*node.Runtime)
	reload := newReloadQueue()
	defer func() {
		for _, n := range running {
			n.Close()
		}
	}()
	for _, l := range listeners {
		l.Close()
	}
	if err := reconcile(cfg, running, reload); err != nil {
		t.Fatal(err)
	}
	first, second := running[nodeKey{panel.URL, 1}], running[nodeKey{panel.URL, 2}]
	invalid.Store(true)
	key := nodeKey{panel.URL, 1}
	reload.add(key)
	reload.add(key)
	<-reload.wake
	keys := reload.take()
	if len(keys) != 1 || !keys[key] {
		t.Fatal("duplicate reload keys")
	}
	if err := reloadNode(first.Config, first.Log, running, reload); err == nil {
		t.Fatal("invalid route accepted")
	}
	if secondRequests.Load() != 1 {
		t.Fatal("unrelated node was polled")
	}
	if running[nodeKey{panel.URL, 1}] != first || running[nodeKey{panel.URL, 2}] != second {
		t.Fatal("replaced live node")
	}
	for _, port := range ports {
		c, err := net.Dial("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			t.Fatal(err)
		}
		c.Close()
	}
}

func TestPanelCertificateRotation(t *testing.T) {
	pair := func() (string, string, []byte) {

		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tpl := x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), DNSNames: []string{"node.test"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour)}
		der, err := x509.CreateCertificate(rand.Reader, &tpl, &tpl, &key.PublicKey, key)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: raw})), der
	}
	ac, ak, first := pair()
	bc, bk, second := pair()
	var phase atomic.Int32
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	addr := listener.Addr().String()
	listener.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v2/server/config":
			cert, key := ac, ak
			switch phase.Load() {
			case 1:
				cert = bc
			case 2:
				cert, key = bc, bk
			}
			json.NewEncoder(w).Encode(map[string]any{"protocol": "trojan", "server_port": port, "listen_ip": "127.0.0.1", "tls": 1, "tls_settings": map[string]any{"cert_mode": "remote", "tls_cert": cert, "tls_key": key}, "base_config": map[string]int{"pull_interval": 3600, "push_interval": 3600}})
		case "/api/v1/server/UniProxy/user":
			fmt.Fprint(w, `{"users":[{"id":1,"uuid":"account"}]}`)
		default:
			fmt.Fprint(w, `{"alive":{}}`)
		}
	}))
	defer srv.Close()
	cfg := conf.NodeConfig{APIHost: srv.URL, NodeID: 1, TrafficDir: t.TempDir()}
	limiter.Init()
	running := make(map[nodeKey]*node.Runtime)
	q := newReloadQueue()
	defer func() {
		for _, n := range running {
			n.Close()
		}
	}()
	roots := x509.NewCertPool()
	for _, der := range [][]byte{first, second} {
		c, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		roots.AddCert(c)
	}
	for i, want := range [][]byte{first, first, second} {
		phase.Store(int32(i))
		err := reloadNode(cfg, conf.New().LogConfig, running, q)
		if (err != nil) != (i == 1) {
			t.Fatalf("phase %d: %v", i, err)
		}
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 3 * time.Second}, "tcp", addr, &tls.Config{RootCAs: roots, ServerName: "node.test"})
		if err != nil {
			t.Fatal(err)
		}
		got := conn.ConnectionState().PeerCertificates[0].Raw
		conn.Close()
		if !bytes.Equal(got, want) {
			t.Fatalf("wrong certificate at phase %d", i)
		}
	}
}
