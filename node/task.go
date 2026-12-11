package node

import (
	"context"
	"errors"
	"time"

	log "github.com/sirupsen/logrus"
	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/FC-Node/common/task"
	vCore "github.com/fastcat920/FC-Node/core"
)

func (c *Controller) startTasks(node *panel.NodeInfo) {
	if cfg := c.conf.GeoData; cfg.GeoSite.URL != "" || cfg.GeoIP.URL != "" {
		c.geoPeriodic = &task.Task{Name: "refreshGeo", Interval: geoInterval(cfg), Execute: func(context.Context) error { c.server.RequestReload(); return nil }}
		_ = c.geoPeriodic.Start(false)
	}
	// fetch node info task
	c.nodeInfoMonitorPeriodic = &task.Task{
		Name:     "nodeInfoMonitor",
		Interval: node.PullInterval,
		Execute:  c.nodeInfoMonitor,
	}
	// fetch user list task
	c.userReportPeriodic = &task.Task{
		Name:     "reportUserTrafficTask",
		Interval: node.PushInterval,
		Execute:  c.reportUserTrafficTask,
	}
	log.WithField("tag", c.tag).Info("Start monitor node status")
	// delay to start nodeInfoMonitor
	_ = c.nodeInfoMonitorPeriodic.Start(false)
	log.WithField("tag", c.tag).Info("Start report node status")
	_ = c.userReportPeriodic.Start(false)
	if node.Security == panel.Tls {
		switch c.info.Common.CertInfo.CertMode {
		case "none", "", "file", "self", "remote":
		default:
			c.renewCertPeriodic = &task.Task{
				Name:     "renewCertTask",
				Interval: time.Hour * 24,
				Execute:  c.renewCertTask,
			}
			log.WithField("tag", c.tag).Info("Start renew cert")
			// delay to start renewCert
			_ = c.renewCertPeriodic.Start(true)
		}
	}
}

func (c *Controller) nodeInfoMonitor(ctx context.Context) (err error) {
	// get node info
	newN, err := c.apiClient.GetNodeInfo(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		log.WithFields(log.Fields{
			"tag": c.tag,
			"err": err,
		}).Error("Get node info failed")
	}
	if newN != nil || c.apiClient.ConfigHash() != c.appliedConfig {
		log.WithFields(log.Fields{
			"tag": c.tag,
		}).Error("Got new node info, reload")
		c.server.RequestReload()
	}
	log.WithField("tag", c.tag).Debug("Node info no change")

	// get user info
	newU, err := c.apiClient.GetUserList(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		log.WithFields(log.Fields{
			"tag": c.tag,
			"err": err,
		}).Error("Get user list failed")
		return nil
	}
	// get user alive
	newA, err := c.apiClient.GetUserAlive(ctx)
	if err != nil {
		if c.info.Type == "fcn-v3" && newU != nil {
			c.apiClient.InvalidateUserListETag()
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		log.WithFields(log.Fields{
			"tag": c.tag,
			"err": err,
		}).Error("Get alive list failed")

	}

	// update alive list
	if newA != nil {
		c.limiter.SetAliveList(newA)
	}
	// node no changed, check users
	if newU == nil {
		c.confirmUsers()
		log.WithField("tag", c.tag).Debug("User list no change")
		return nil
	}
	if c.info.Type == "fcn-v3" {
		if err := c.replaceFCNV3Users(newU); err != nil {
			c.apiClient.InvalidateUserListETag()
			log.WithField("tag", c.tag).WithError(err).Error("Replace FCN v3 users failed")
		} else {
			c.confirmUsers()
		}
		return nil
	}
	deleted, added, modified := compareUserList(c.userList, newU)
	if len(deleted) > 0 {
		// have deleted users
		err = c.server.DelUsers(deleted, c.tag, c.info)
		if err != nil {
			log.WithFields(log.Fields{
				"tag": c.tag,
				"err": err,
			}).Error("Delete users failed")
			c.apiClient.RetryUserList()
			return nil
		}
	}
	if len(added) > 0 {
		// have added users
		_, err = c.server.AddUsers(&vCore.AddUsersParams{
			Tag:      c.tag,
			NodeInfo: c.info,
			Users:    added,
		})
		if err != nil {
			log.WithFields(log.Fields{
				"tag": c.tag,
				"err": err,
			}).Error("Add users failed")
			c.apiClient.RetryUserList()
			return nil
		}
	}
	if len(added) > 0 || len(deleted) > 0 || len(modified) > 0 {
		// update Limiter
		c.limiter.UpdateUser(c.tag, added, deleted, modified)
	}
	c.userList = newU
	c.confirmUsers()
	log.WithField("tag", c.tag).Infof("%d user deleted, %d user added, %d user modified", len(deleted), len(added), len(modified))
	return nil
}

func (c *Controller) replaceFCNV3Users(users []panel.UserInfo) error {
	before, err := vCore.FCNV3LimiterUsers(c.userList)
	if err != nil {
		return err
	}
	after, err := vCore.FCNV3LimiterUsers(users)
	if err != nil {
		return err
	}
	deleted, added, modified := compareUserList(before, after)
	// Add limiter state before opening new authorizations. Stop old leases
	// before retiring access state, and retain their accumulated traffic.
	c.limiter.UpdateUser(c.tag, added, nil, nil)
	if err := c.server.ReplaceFCNV3Users(c.tag, users); err != nil {
		c.limiter.UpdateUser(c.tag, nil, added, nil)
		return err
	}
	c.limiter.UpdateUser(c.tag, nil, deleted, modified)
	c.userList = users
	return nil
}
