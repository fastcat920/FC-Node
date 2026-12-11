//go:build linux || darwin || freebsd

package manager

import (
	"errors"
	"golang.org/x/sys/unix"
	"os"
)

func lock() (func(), error) {
	if err := requireRoot(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile("/run/lock/fc-node-manager.lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		return nil, errors.New("另一个节点管理操作正在运行")
	}
	return func() { unix.Flock(int(f.Fd()), unix.LOCK_UN); f.Close() }, nil
}
