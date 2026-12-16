package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"

	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/FC-Node/conf"
	"github.com/fastcat920/FC-Node/core"
	"github.com/fastcat920/FC-Node/limiter"
	log "github.com/sirupsen/logrus"
)

// Each panel node owns its routing, listeners, accounting and background tasks.
type Runtime struct {
	Config     conf.NodeConfig
	Log        conf.LogConfig
	Hash       string
	geo        *geoSnapshot
	controller *Controller
	core       *core.V2Core
}

func Prepare(config conf.NodeConfig, logging conf.LogConfig, reload func(), current *Runtime) (*Runtime, error) {
	api, err := panel.New(&config)
	if err != nil {
		return nil, err
	}
	info, err := api.GetNodeInfo(context.Background())
	if err != nil {
		return nil, err
	}
	if info == nil {
		return nil, fmt.Errorf("panel returned no initial configuration")
	}
	if config.DNS != nil {
		info.Common.DNS = slices.Clone(config.DNS)
		for i := range info.Common.DNS {
			info.Common.DNS[i].Domains = slices.Clone(info.Common.DNS[i].Domains)
		}
	}
	// Keep Runtime.Config equal to the panel-independent local settings.
	effective := config
	effective.GeoData = geoConfig(config.GeoData, info)
	var geo *geoSnapshot
	// On process restart, use the last accepted snapshot before refreshing remotely.
	if current == nil {
		geo, err = prepareGeo(&effective, true)
		if errors.Is(err, os.ErrNotExist) {
			geo, err = prepareGeo(&effective, false)
		}
	} else {
		geo, err = prepareGeo(&effective, false)
		if err != nil {
			updateErr := err
			geo, err = prepareGeo(&effective, true)
			if err != nil {
				return nil, updateErr
			}
			log.WithError(updateErr).WithField("node", config.NodeID).Warn("Using accepted Geo files after refresh failure")
		}
	}
	if err != nil {
		return nil, err
	}
	if current != nil && current.Hash == api.ConfigHash() && current.Log == logging && reflect.DeepEqual(current.Config, config) && sameGeo(current.geo, geo) {
		if err := geo.commit(); err != nil {
			return nil, err
		}
		current.publishGeoStatus()
		return current, nil
	}
	geo.bind(info)
	c := NewController(api, &effective, info)
	if err = c.Prepare(); err != nil {
		return nil, err
	}
	v := core.New(&conf.Conf{LogConfig: logging})
	v.RequestReload = reload
	if err = v.Start([]*panel.NodeInfo{info}); err != nil {
		return nil, err
	}
	return &Runtime{Config: config, Log: logging, Hash: api.ConfigHash(), geo: geo, controller: c, core: v}, nil
}

func (r *Runtime) Activate() error {
	if err := r.controller.Start(r.core); err != nil {
		limiter.DeleteLimiter(r.controller.tag)
		r.core.Close()
		return err
	}
	if err := r.geo.commit(); err != nil {
		log.WithError(err).Error("Persist accepted Geo snapshot")
	}
	r.publishGeoStatus()
	return nil
}
func (r *Runtime) Close() error {
	if path := r.geoStatusPath(); path != "" {
		_ = os.Remove(path)
	}
	return errors.Join(r.controller.Close(), r.core.Close())
}

func (r *Runtime) Restore() error {
	v := core.New(&conf.Conf{LogConfig: r.Log})
	v.RequestReload = r.core.RequestReload
	if err := v.Start([]*panel.NodeInfo{r.controller.info}); err != nil {
		return err
	}
	r.core = v
	return r.Activate()
}

func sameGeo(a, b *geoSnapshot) bool {
	if a == nil || b == nil {
		return a == b
	}
	return reflect.DeepEqual(a.Files, b.Files)
}

// ClosePrepared closes a validated candidate without starting node listeners.
func (r *Runtime) ClosePrepared() error { return r.core.Close() }
