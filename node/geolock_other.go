//go:build !linux && !darwin && !freebsd

package node

import "sync"

var geoMu sync.Mutex

func lockGeo(string) (func(), error) { geoMu.Lock(); return geoMu.Unlock, nil }
