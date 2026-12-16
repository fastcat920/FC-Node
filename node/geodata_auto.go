package node

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/FC-Node/conf"
	"github.com/fastcat920/FC-Node/internal/nodestats"
	log "github.com/sirupsen/logrus"
	"github.com/xtls/xray-core/common/platform"
)

// Use the same source as the release archives. Never override operator files or pins.
const defaultGeoBase = "https://raw.githubusercontent.com/Loyalsoldier/v2ray-rules-dat/release/"

func geoConfig(cfg conf.GeoConfig, info *panel.NodeInfo) conf.GeoConfig {
	scan := func(matches []string) {
		for _, m := range matches {
			kind, code, ok := strings.Cut(strings.TrimLeft(m, "!"), ":")
			if !ok || code == "" {
				continue
			}
			var src *conf.GeoSource
			switch kind {
			case "geosite":
				src = &cfg.GeoSite
			case "geoip":
				src = &cfg.GeoIP
			default:
				continue
			}
			if *src != (conf.GeoSource{}) {
				continue
			}
			if _, err := os.Stat(platform.GetAssetLocation(kind + ".dat")); os.IsNotExist(err) {
				src.URL = defaultGeoBase + kind + ".dat"
			}
		}
	}
	for _, r := range info.Common.Routes {
		scan(r.Match)
	}
	for _, dns := range info.Common.DNS {
		scan(dns.Domains)
	}
	return cfg
}

func geoCacheDir() string {
	if dir := os.Getenv("FC_NODE_GEO_CACHE"); filepath.IsAbs(dir) {
		return dir
	}
	if runtime.GOOS == "linux" && os.Geteuid() == 0 {
		return "/var/cache/fc-node/geo"
	}
	if base, err := os.UserCacheDir(); err == nil {
		return filepath.Join(base, "fc-node", "geo")
	}
	return platform.GetAssetLocation("fc-node-geo")
}

func fetchGeo(dir, kind string, src conf.GeoSource, interval time.Duration) (string, error) {
	if src.URL != defaultGeoBase+kind+".dat" || src.SHA256 != "" {
		return downloadGeo(dir, kind, src)
	}
	return sharedGeo(geoCacheDir(), dir, kind, src, interval)
}

// Lock per database across systemd instances. The shared file is only a
// download cache. Each node still commits its own validated snapshot.
func sharedGeo(cache, dir, kind string, src conf.GeoSource, interval time.Duration) (string, error) {
	if err := os.MkdirAll(cache, 0700); err != nil {
		return "", err
	}
	unlock, err := lockGeo(filepath.Join(cache, kind+".lock"))
	if err != nil {
		return "", err
	}
	defer unlock()
	index := filepath.Join(cache, kind+".json")
	var name string
	if b, e := os.ReadFile(index); e == nil && json.Unmarshal(b, &name) == nil && filepath.Base(name) == name {
		if st, e := os.Stat(index); e == nil && time.Since(st.ModTime()) < interval {
			if e = linkGeo(cache, dir, kind, name); e == nil {
				return name, nil
			}
		}
	}
	old := name
	name, err = downloadGeo(cache, kind, src)
	if err != nil && src.URL == defaultGeoBase+kind+".dat" {
		first := err
		src.URL = "https://github.com/Loyalsoldier/v2ray-rules-dat/releases/latest/download/" + kind + ".dat"
		name, err = downloadGeo(cache, kind, src)
		if err != nil {
			err = errors.Join(first, err)
		}
	}
	if err != nil {
		return "", err
	}
	if err = linkGeo(cache, dir, kind, name); err != nil {
		return "", err
	}
	b, _ := json.Marshal(name)
	if err = atomicFile(index, b); err != nil {
		return "", err
	}
	if old != name && filepath.Base(old) == old && strings.HasPrefix(old, kind+"-") && strings.HasSuffix(old, ".dat") {
		_ = os.Remove(filepath.Join(cache, old))
	}
	return name, nil
}

func linkGeo(cache, dir, kind, name string) error {
	path := filepath.Join(cache, name)
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if name != fmt.Sprintf("%s-%x.dat", kind, sha256.Sum256(data)) {
		return fmt.Errorf("invalid cached %s checksum", kind)
	}
	dest := filepath.Join(dir, name)
	if d, e := os.Stat(dest); e == nil {
		if c, e := os.Stat(path); e == nil && os.SameFile(c, d) {
			return nil
		}
	}
	if err = os.Link(path, dest); err == nil {
		return nil
	}
	// Existing file, or the cache and node live on different filesystems.
	return atomicFile(dest, data)
}

func (r *Runtime) geoStatusPath() string {
	if p := nodestats.Path(os.Getpid(), r.Config.NodeID); p != "" {
		return p + ".geo"
	}
	return ""
}

func (r *Runtime) publishGeoStatus() {
	path := r.geoStatusPath()
	if path == "" {
		return
	}
	databases := map[string]int64{}
	for _, kind := range []string{"geosite", "geoip"} {
		name := kind + ".dat"
		if r.geo != nil && r.geo.Files[kind] != "" {
			name = r.geo.Files[kind]
		}
		if st, err := os.Stat(platform.GetAssetLocation(name)); err == nil && st.Mode().IsRegular() {
			databases[kind] = st.ModTime().Unix()
		}
	}
	if len(databases) == 0 {
		_ = os.Remove(path)
		return
	}
	data, _ := json.Marshal(databases)
	if err := atomicFile(path, data); err != nil {
		log.WithError(err).Warn("Geo status snapshot unavailable")
	}
}
