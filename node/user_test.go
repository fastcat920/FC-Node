package node

import (
	"context"
	"encoding/json"
	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/FC-Node/common/format"
	"github.com/fastcat920/FC-Node/conf"
	"github.com/fastcat920/FC-Node/limiter"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestAmbiguousTrafficBatchIsolatedFromNewTraffic(t *testing.T) {
	var bodies []map[string][]int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/server/UniProxy/push" {
			t.Errorf("wrong endpoint: %s", r.URL.Path)
		}
		if r.URL.Query().Get("node_type") != "v2node" || r.URL.Query().Get("node_id") != "92" {
			t.Error("wrong panel identity")
		}
		var body map[string][]int64
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		bodies = append(bodies, body)
		if len(bodies) == 1 {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
			return
		}
		w.Write([]byte(`{"data":true}`))
	}))
	defer server.Close()
	retries := 0
	api, err := panel.New(&conf.NodeConfig{APIHost: server.URL, NodeID: 92, Key: "test-only", RetryCount: &retries})
	if err != nil {
		t.Fatal(err)
	}
	limiter.Init()
	l := limiter.AddLimiter("fcn-v2", "test", nil)
	c := &Controller{trafficDir: t.TempDir(), apiClient: api, limiter: l, info: &panel.NodeInfo{Common: &panel.CommonNode{}}, pendingTraffic: []panel.UserTraffic{{UID: 42, Upload: 123, Download: 456}}}
	if err := c.reportUserTrafficTask(context.Background()); err != nil {
		t.Fatal(err)
	}
	entries, err := filepath.Glob(filepath.Join(c.trafficDir, "*.unconfirmed.json"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("missing uncertain batch: %v %v", entries, err)
	}
	raw, err := os.ReadFile(entries[0])
	if err != nil {
		t.Fatal(err)
	}
	var saved []panel.UserTraffic
	if err = json.Unmarshal(raw, &saved); err != nil || len(saved) != 1 || saved[0].Upload != 123 {
		t.Fatalf("wrong saved batch: %v", saved)
	}
	// A fresh controller finds pending data left on disk and skips the uncertain file.
	c.pendingTraffic = []panel.UserTraffic{{UID: 42, Upload: 111, Download: 222}}
	if err = c.saveTraffic(0); err != nil {
		t.Fatal(err)
	}
	c = &Controller{trafficDir: c.trafficDir, apiClient: api, limiter: l, info: c.info}
	if err := c.reportUserTrafficTask(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(c.pendingTraffic) != 0 || len(bodies) != 2 || reflect.DeepEqual(bodies[0], bodies[1]) {
		t.Fatal("unexpected resend")
	}
	if !reflect.DeepEqual(bodies[1], map[string][]int64{"42": {111, 222}}) {
		t.Fatalf("wrong account counters: %+v", bodies)
	}
}

func TestUnchangedUsersRenewDeadline(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/config", "/api/v1/server/UniProxy/user":
			w.WriteHeader(http.StatusNotModified)
		default:
			w.Header().Set("Content-Type", "application/json")
			t.Errorf("unexpected panel request: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	cfg := &conf.NodeConfig{APIHost: server.URL, NodeID: 1, MaxUserStaleness: time.Minute}
	api, err := panel.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	limiter.Init()
	user := panel.UserInfo{Id: 42, Uuid: "account"}
	l := limiter.AddLimiter("trojan", "test", []panel.UserInfo{user})
	c := &Controller{conf: cfg, apiClient: api, limiter: l, tag: "test"}
	c.confirmedAt = time.Now().Add(-2 * time.Minute)
	c.updateDeadline()
	email := format.UserTag("test", user.Uuid)
	if _, err := l.CheckLimit(email, "127.0.0.1", true); err != limiter.ErrUserListStale {
		t.Fatal("expired account admitted")
	}
	if err = c.nodeInfoMonitor(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := l.CheckLimit(email, "127.0.0.1", true); err != nil {
		t.Fatal("304 did not restore admission")
	}
}
