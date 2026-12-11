package node

import (
	"context"
	"errors"
	"fmt"
	"time"

	log "github.com/sirupsen/logrus"
	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/FC-Node/common/task"
	"github.com/fastcat920/FC-Node/conf"
	"github.com/fastcat920/FC-Node/core"
	"github.com/fastcat920/FC-Node/limiter"
)

type Controller struct {
	pendingTraffic          []panel.UserTraffic
	trafficDir              string
	appliedConfig           string
	confirmedAt             time.Time
	server                  *core.V2Core
	apiClient               *panel.Client
	tag                     string
	limiter                 *limiter.Limiter
	userList                []panel.UserInfo
	aliveMap                map[int]int
	conf                    *conf.NodeConfig
	info                    *panel.NodeInfo
	nodeInfoMonitorPeriodic *task.Task
	userReportPeriodic      *task.Task
	renewCertPeriodic       *task.Task
	geoPeriodic             *task.Task
}

// NewController return a Node controller with default parameters.
func NewController(api *panel.Client, conf *conf.NodeConfig, info *panel.NodeInfo) *Controller {
	controller := &Controller{
		apiClient: api,
		info:      info,
		conf:      conf,
	}
	return controller
}

// Prepare validates the panel snapshot before replacing a running listener.
func (c *Controller) Prepare() error {
	var err error
	// First fetch Node Info
	node := c.info
	if node == nil {
		c.info, err = c.apiClient.GetNodeInfo(context.Background())
		if err != nil {
			return fmt.Errorf("get node info error: %s", err)
		}
		node = c.info
	}
	c.appliedConfig = c.apiClient.ConfigHash()
	if err := c.initTraffic(); err != nil {
		return err
	}
	// Update user
	c.userList, err = c.apiClient.GetUserList(context.Background())
	if err != nil {
		return fmt.Errorf("get user list error: %s", err)
	}
	if c.userList == nil || len(c.userList) == 0 && node.Type != "fcn-v3" {
		return errors.New("add users error: not have any user")
	}
	if node.Type == "fcn-v3" {
		if _, err := core.FCNV3LimiterUsers(c.userList); err != nil {
			return err
		}
	}
	c.confirmedAt = time.Now()
	c.aliveMap, err = c.apiClient.GetUserAlive(context.Background())
	if err != nil {
		return fmt.Errorf("failed to get user alive list: %s", err)
	}
	c.tag = node.Tag

	if node.Security == panel.Tls {
		err = c.requestCert()
		if err != nil {
			return fmt.Errorf("request cert error: %s", err)
		}
	}
	return core.ValidateInbound(node)
}
func (c *Controller) Start(x *core.V2Core) error {
	c.server = x
	node := c.info
	if ci := node.Common.CertInfo; node.Security == panel.Tls && ci.CertMode == "remote" {
		if err := writePair(ci.CertFile, ci.KeyFile, []byte(ci.TlsCert), []byte(ci.TlsKey)); err != nil {
			return err
		}
	}
	users := c.userList
	if node.Type == "fcn-v3" {
		var err error
		users, err = core.FCNV3LimiterUsers(users)
		if err != nil {
			return err
		}
	}
	l := limiter.AddLimiter(node.Type, c.tag, users, c.aliveMap)
	c.limiter = l
	c.updateDeadline()
	// Add new tag
	err := c.server.AddNode(c.tag, node)
	if err != nil {
		return fmt.Errorf("add new node error: %s", err)
	}

	added, err := c.server.AddUsers(&core.AddUsersParams{
		Tag:      c.tag,
		Users:    c.userList,
		NodeInfo: node,
	})
	if err != nil {
		return fmt.Errorf("add users error: %s", err)
	}
	log.WithField("tag", c.tag).Infof("Added %d new users", added)
	c.info = node
	c.startTasks(node)

	return nil
}

func (c *Controller) confirmUsers() {
	c.confirmedAt = time.Now()
	c.updateDeadline()
}
func (c *Controller) updateDeadline() {
	if d := c.conf.MaxUserStaleness; d > 0 {
		c.limiter.UserDeadline.Store(c.confirmedAt.Add(d).UnixNano())
	}
}

// Close stops polling before sealing the final traffic batch.
func (c *Controller) Close() error {

	if c.nodeInfoMonitorPeriodic != nil {
		c.nodeInfoMonitorPeriodic.Close()
	}
	if c.userReportPeriodic != nil {
		c.userReportPeriodic.Close()
	}
	if c.geoPeriodic != nil {
		c.geoPeriodic.Close()
	}
	if c.renewCertPeriodic != nil {
		c.renewCertPeriodic.Close()
	}
	err := c.server.DelNode(c.tag)
	limiter.DeleteLimiter(c.tag)
	if len(c.pendingTraffic) > 0 {
		if e := c.saveTraffic(0); e != nil {
			return errors.Join(err, e)
		}
	}
	if flushErr := c.saveTraffic(0); flushErr != nil {
		err = errors.Join(err, flushErr)
	}
	if err != nil {
		return fmt.Errorf("del node error: %s", err)
	}
	return nil
}
