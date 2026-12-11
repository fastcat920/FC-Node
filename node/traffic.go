package node

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"

	log "github.com/sirupsen/logrus"
	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/FC-Node/conf"
)

func (c *Controller) initTraffic() error {
	c.trafficDir = filepath.Join(c.conf.TrafficDir, nodeIdentity(c.conf))
	return os.MkdirAll(c.trafficDir, 0700)
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// Keep drained counters in memory until their pending file is committed.
func (c *Controller) saveTraffic(minimum int) error {
	if len(c.pendingTraffic) == 0 && c.server != nil {
		batch, err := c.server.GetUserTrafficSlice(c.tag, minimum)
		if err != nil {
			return err
		}
		c.pendingTraffic = batch
	}
	if len(c.pendingTraffic) == 0 {
		return nil
	}
	data, err := json.Marshal(c.pendingTraffic)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(c.trafficDir, ".write-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err = errors.Join(err, closeErr); err != nil {
		return err
	}
	id := rand.Text()
	if err = os.Rename(f.Name(), filepath.Join(c.trafficDir, id+".pending.json")); err != nil {
		return err
	}
	c.pendingTraffic = nil
	return syncDir(c.trafficDir)
}

// Claim before sending. A crash anywhere after the rename leaves evidence for reconciliation.
func (c *Controller) sendTraffic(ctx context.Context) error {
	entries, err := os.ReadDir(c.trafficDir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		id, ok := strings.CutSuffix(entry.Name(), ".pending.json")
		if !ok {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		pending := filepath.Join(c.trafficDir, entry.Name())
		uncertain := filepath.Join(c.trafficDir, id+".unconfirmed.json")
		raw, err := os.ReadFile(pending)
		if err != nil {
			return err
		}
		var batch []panel.UserTraffic
		if err = json.Unmarshal(raw, &batch); err != nil {
			return fmt.Errorf("read batch %s: %w", id, err)
		}
		if err = os.Rename(pending, uncertain); err != nil {
			return err
		}
		if err = syncDir(c.trafficDir); err != nil {
			return err
		}
		err = c.apiClient.ReportUserTraffic(ctx, batch, id)
		if err != nil {
			// With redirects and request retries disabled, a dial failure precedes delivery.
			var op *net.OpError
			if errors.As(err, &op) && op.Op == "dial" {
				return errors.Join(fmt.Errorf("traffic batch %s: dial failed", id), os.Rename(uncertain, pending), syncDir(c.trafficDir))
			}
			log.WithField("batch", id).Error("Traffic acknowledgement uncertain; reconcile unconfirmed batch")
			continue
		}
		if err = os.Remove(uncertain); err != nil {
			return err
		}
		if err = syncDir(c.trafficDir); err != nil {
			return err
		}
	}
	return nil
}

func nodeIdentity(n *conf.NodeConfig) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s/%d", strings.TrimRight(n.APIHost, "/"), n.NodeID))))
}
