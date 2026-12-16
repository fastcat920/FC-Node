package node

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/FC-Node/conf"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/platform"
	"google.golang.org/protobuf/proto"
)

type geoSnapshot struct {
	Files     map[string]string
	manifest  string
	refreshed bool
}

func geoInterval(cfg conf.GeoConfig) time.Duration {
	if cfg.RefreshInterval > 0 {
		return cfg.RefreshInterval
	}
	return 24 * time.Hour
}

func prepareGeo(n *conf.NodeConfig, cacheOnly bool) (*geoSnapshot, error) {
	cfg := n.GeoData
	sources := map[string]conf.GeoSource{"geosite": cfg.GeoSite, "geoip": cfg.GeoIP}
	for kind, source := range sources {
		if source.SHA256 != "" {
			digest, err := hex.DecodeString(source.SHA256)
			if err != nil || len(digest) != sha256.Size || source.URL == "" {
				return nil, fmt.Errorf("invalid %s checksum or missing URL", kind)
			}
		}
	}
	if cfg.GeoSite.URL == "" && cfg.GeoIP.URL == "" {
		return nil, nil
	}
	group := filepath.Join("fc-node-geo", nodeIdentity(n))
	dir := platform.GetAssetLocation(group)
	legacy := platform.GetAssetLocation(filepath.Join("catnode-geo", nodeIdentity(n)))
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		if _, err := os.Stat(legacy); err == nil {
			group = filepath.Join("catnode-geo", nodeIdentity(n))
			dir = legacy
		}
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	settings, _ := json.Marshal(cfg)
	manifest := filepath.Join(dir, fmt.Sprintf("accepted-%x.json", sha256.Sum256(settings)))
	snapshot := &geoSnapshot{manifest: manifest, Files: make(map[string]string)}
	raw, err := os.ReadFile(manifest)
	if err == nil {
		st, err := os.Stat(manifest)
		if err != nil {
			return nil, err
		}
		if cacheOnly || time.Since(st.ModTime()) < geoInterval(cfg) {
			if json.Unmarshal(raw, &snapshot.Files) == nil && snapshot.valid(group, sources) {
				return snapshot, nil
			}
			if cacheOnly {
				return nil, fmt.Errorf("invalid cached Geo asset: %w", os.ErrNotExist)
			}
		}
	} else if cacheOnly || !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	snapshot.Files = make(map[string]string)
	for kind, source := range sources {
		if source.URL == "" {
			continue
		}
		name, err := fetchGeo(dir, kind, source, geoInterval(cfg))
		if err != nil {
			return nil, fmt.Errorf("%s update: %w", kind, err)
		}
		snapshot.Files[kind] = filepath.ToSlash(filepath.Join(group, name))
	}
	snapshot.refreshed = true
	return snapshot, nil
}

func downloadGeo(dir, kind string, src conf.GeoSource) (string, error) {
	client := http.Client{Timeout: 45 * time.Second}
	if strings.HasPrefix(src.URL, "https://github.com/Loyalsoldier/v2ray-rules-dat/releases/") {
		client.Timeout = 3 * time.Minute
	}
	response, err := client.Get(src.URL)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return "", fmt.Errorf("HTTP %d", response.StatusCode)
	}
	const limit = 64 << 20
	data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		return "", err
	}
	if len(data) == 0 || len(data) > limit {
		return "", fmt.Errorf("invalid Geo asset size")
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	if src.SHA256 != "" && !strings.EqualFold(src.SHA256, digest) {
		return "", fmt.Errorf("SHA-256 mismatch")
	}
	if kind == "geosite" {
		var list geodata.GeoSiteList
		if proto.Unmarshal(data, &list) != nil || len(list.Entry) == 0 {
			return "", fmt.Errorf("invalid GeoSite data")
		}
	} else {
		var list geodata.GeoIPList
		if proto.Unmarshal(data, &list) != nil || len(list.Entry) == 0 {
			return "", fmt.Errorf("invalid GeoIP data")
		}
	}
	name := kind + "-" + digest + ".dat"
	if err = atomicFile(filepath.Join(dir, name), data); err != nil {
		return "", err
	}
	return name, nil
}

func (s *geoSnapshot) commit() error {
	if s == nil || !s.refreshed {
		return nil
	}
	data, err := json.Marshal(s.Files)
	if err != nil {
		return err
	}
	return atomicFile(s.manifest, data)
}

func (s *geoSnapshot) bind(info *panel.NodeInfo) {
	if s == nil {
		return
	}
	bind := func(matches []string) {
		for i, m := range matches {
			prefix := strings.TrimLeft(m, "!")
			kind, code, ok := strings.Cut(prefix, ":")
			if file := s.Files[kind]; ok && file != "" {
				matches[i] = m[:len(m)-len(prefix)] + "ext:" + file + ":" + code
			}
		}
	}
	for _, r := range info.Common.Routes {
		bind(r.Match)
	}
	for _, up := range info.Common.DNS {
		bind(up.Domains)
	}
}

func (snapshot *geoSnapshot) valid(group string, sources map[string]conf.GeoSource) bool {
	for kind, source := range sources {
		if source.URL == "" {
			continue
		}
		name := snapshot.Files[kind]
		if filepath.Dir(filepath.FromSlash(name)) != group {
			return false
		}
		path := platform.GetAssetLocation(name)
		f, err := os.Open(path)
		if err != nil {
			return false
		}
		h := sha256.New()
		_, err = io.Copy(h, f)
		f.Close()
		digest := hex.EncodeToString(h.Sum(nil))
		if err != nil || filepath.Base(name) != kind+"-"+digest+".dat" || (source.SHA256 != "" && !strings.EqualFold(source.SHA256, digest)) {
			return false
		}
	}
	return true
}
