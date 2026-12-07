package cmd

import (
	"context"
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"

	"errors"
	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"github.com/wyx2685/v2node/conf"
	"github.com/wyx2685/v2node/limiter"
	"github.com/wyx2685/v2node/node"
)

var (
	config string
	watch  bool
)

var serverCommand = cobra.Command{
	Use:   "server",
	Short: "Run v2node server",
	Run:   serverHandle,
	Args:  cobra.NoArgs,
}

func init() {
	serverCommand.PersistentFlags().
		StringVarP(&config, "config", "c",
			"/etc/v2node/config.json", "config file path")
	serverCommand.PersistentFlags().
		BoolVarP(&watch, "watch", "w",
			true, "watch file path change")
	command.AddCommand(&serverCommand)
}

func serverHandle(_ *cobra.Command, _ []string) {
	showVersion()
	c := conf.New()
	err := c.LoadFromPath(config)
	log.SetFormatter(&log.TextFormatter{
		DisableTimestamp: true,
		DisableQuote:     true,
		PadLevelText:     false,
	})
	if err != nil {
		log.WithField("err", err).Error("Load config file failed")
		return
	}
	configureLogging(c.LogConfig)
	// Enable pprof if configured
	if c.PprofPort != 0 {
		go func() {
			log.Infof("Starting pprof server on :%d", c.PprofPort)
			if err := http.ListenAndServe(fmt.Sprintf("127.0.0.1:%d", c.PprofPort), nil); err != nil {
				log.WithField("err", err).Error("pprof server failed")
			}
		}()
	}
	//init limiter
	limiter.Init()
	fileChanged := make(chan struct{}, 1)
	reload := newReloadQueue()
	running := make(map[nodeKey]*node.Runtime)
	defer func() {
		for _, n := range running {
			if err := n.Close(); err != nil {
				log.WithError(err).Error("Close node")
			}
		}
	}()
	if err := reconcile(c, running, reload); err != nil {
		log.WithError(err).Error("Start nodes")
		if len(running) == 0 && c.FastCatV2 == nil {
			return
		}
	}
	log.Info("Nodes started")
	v2ctx, cancelV2 := context.WithCancel(context.Background())
	defer cancelV2()
	var v2Done <-chan error
	if c.FastCatV2 != nil {
		v2Done, err = c.FastCatV2.Start(v2ctx)
		if err != nil {
			log.WithError(err).Error("Start FastCat v2 failed")
			return
		}
		defer func() {
			cancelV2()
			if v2Done != nil {
				<-v2Done
			}
		}()
	}
	if watch {
		// On file change, just signal reload; do not run reload concurrently here
		err = c.Watch(config, func() {
			select {
			case fileChanged <- struct{}{}:
			default: // drop if a reload is already queued
			}
		})
		if err != nil {
			log.WithField("err", err).Error("start watch failed")
			return
		}
	}
	// clear memory
	runtime.GC()

	osSignals := make(chan os.Signal, 1)
	signal.Notify(osSignals, syscall.SIGINT, syscall.SIGTERM)

	for {
		select {
		case <-osSignals:
			log.Info("收到退出信号，正在关闭程序...")

			return
		case err := <-v2Done:
			v2Done = nil
			log.WithError(err).Error("FastCat v2 listener stopped")
		case <-reload.wake:
			for k := range reload.take() {
				if current := running[k]; current != nil {
					if err := reloadNode(current.Config, current.Log, running, reload); err != nil {
						log.WithError(err).Error("Reload node")
					}
				}
			}
		case <-fileChanged:
			log.Info("收到重启信号，正在重新加载配置...")
			candidate := conf.New()
			if err := candidate.LoadFromPath(config); err != nil {
				log.WithError(err).Error("Read candidate config")
				continue
			}
			if err := reconcile(candidate, running, reload); err != nil {
				log.WithError(err).Error("Reload nodes")
			} else if candidate.LogConfig != c.LogConfig {
				configureLogging(candidate.LogConfig)
				c.LogConfig = candidate.LogConfig
			}
		}
	}
}

type nodeKey struct {
	host string
	id   int
}

func reconcile(c *conf.Conf, running map[nodeKey]*node.Runtime, reload *reloadQueue) error {
	wanted := make(map[nodeKey]bool)
	for _, n := range c.NodeConfigs {
		k := nodeKey{n.APIHost, n.NodeID}
		if wanted[k] {
			return fmt.Errorf("duplicate node %d", n.NodeID)
		}
		wanted[k] = true
	}
	var failures error
	for _, n := range c.NodeConfigs {
		err := reloadNode(n, c.LogConfig, running, reload)
		if err != nil {
			failures = errors.Join(failures, fmt.Errorf("node %d: %w", n.NodeID, err))
		}
	}
	if failures == nil {
		for k, n := range running {
			if !wanted[k] {
				failures = errors.Join(failures, n.Close())
				delete(running, k)
			}
		}
	}
	return failures
}

func configureLogging(cfg conf.LogConfig) {
	if level, err := log.ParseLevel(cfg.Level); err == nil {
		log.SetLevel(level)
	}
	output := os.Stderr
	if cfg.Output != "" {
		f, err := os.OpenFile(cfg.Output, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		if err != nil {
			log.WithError(err).Error("Open log file")
			return
		}
		output = f
	}
	previous := log.StandardLogger().Out
	log.SetOutput(output)
	if f, ok := previous.(*os.File); ok && f != os.Stderr && f != os.Stdout {
		f.Close()
	}
}

type reloadQueue struct {
	mu      sync.Mutex
	pending map[nodeKey]bool
	wake    chan struct{}
}

func newReloadQueue() *reloadQueue {
	return &reloadQueue{pending: make(map[nodeKey]bool), wake: make(chan struct{}, 1)}
}
func (q *reloadQueue) add(k nodeKey) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.pending[k] = true
	select {
	case q.wake <- struct{}{}:
	default:
	}
}
func (q *reloadQueue) take() map[nodeKey]bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	keys := q.pending
	q.pending = make(map[nodeKey]bool)
	return keys
}
func reloadNode(n conf.NodeConfig, logging conf.LogConfig, running map[nodeKey]*node.Runtime, reload *reloadQueue) error {
	k := nodeKey{n.APIHost, n.NodeID}
	old := running[k]
	next, err := node.Prepare(n, logging, func() { reload.add(k) }, old)
	if err == nil && old != next {
		if old != nil {
			if closeErr := old.Close(); closeErr != nil {
				log.WithError(closeErr).Error("Close previous node")
			}
		}
		err = next.Activate()
		if err == nil {
			running[k] = next
		} else if old != nil {
			if restoreErr := old.Restore(); restoreErr != nil {
				delete(running, k)
				err = errors.Join(err, restoreErr)
			}
		}
	}
	return err
}
