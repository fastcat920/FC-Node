package task

import (
	"context"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

type Task struct {
	Name     string
	Interval time.Duration
	Execute  func(context.Context) error
	cancel   context.CancelFunc
	done     chan struct{}
	Access   sync.RWMutex
	Running  bool
}

func (t *Task) Start(first bool) error {
	t.Access.Lock()
	if t.Running {
		t.Access.Unlock()
		return nil
	}
	t.Running = true
	ctx, cancel := context.WithCancel(context.Background())
	t.cancel = cancel
	t.done = make(chan struct{})
	done := t.done
	t.Access.Unlock()
	go func() {
		defer close(done)
		run := func() {
			deadline, stop := context.WithTimeout(ctx, min(5*t.Interval, 5*time.Minute))
			defer stop()
			if err := t.Execute(deadline); err != nil && ctx.Err() == nil {
				log.WithError(err).Warn(t.Name)
			}
		}
		if first {
			run()
		}
		timer := time.NewTimer(t.Interval)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				run()
				timer.Reset(t.Interval)
			}
		}
	}()
	return nil
}
func (t *Task) Close() {
	t.Access.Lock()
	if !t.Running {
		t.Access.Unlock()
		return
	}
	t.Running = false
	t.cancel()
	done := t.done
	t.Access.Unlock()
	<-done
}
