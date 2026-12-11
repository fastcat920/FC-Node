//go:build !linux && !darwin && !freebsd

package manager

import "errors"

func lock() (func(), error) { return nil, errors.New("节点管理需要 Linux systemd") }
