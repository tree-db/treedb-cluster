//go:build linux

package safekeeper

import (
	"errors"
	"syscall"

	"github.com/prince776/go-dst-kit/dst"
	"golang.org/x/sys/unix"
)

type syscallConnFile interface {
	SyscallConn() (syscall.RawConn, error)
}

func preallocateWALFile(w *dst.World, f dst.File, size int64) (bool, error) {
	if dst.Simulated(dst.Or(w)) || f == nil || size <= 0 {
		return false, nil
	}
	sc, ok := f.(syscallConnFile)
	if !ok {
		return false, nil
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return false, err
	}
	var sysErr error
	if err := rc.Control(func(fd uintptr) {
		for {
			sysErr = unix.Fallocate(int(fd), 0, 0, size)
			if !errors.Is(sysErr, unix.EINTR) {
				break
			}
		}
	}); err != nil {
		return false, err
	}
	if sysErr != nil {
		if errors.Is(sysErr, unix.EOPNOTSUPP) ||
			errors.Is(sysErr, unix.ENOSYS) ||
			errors.Is(sysErr, unix.EINVAL) ||
			errors.Is(sysErr, unix.ENOSPC) ||
			errors.Is(sysErr, unix.EDQUOT) {
			return false, nil
		}
		return false, sysErr
	}
	return true, nil
}

func syncWALData(w *dst.World, f dst.File, useDataSync bool) error {
	if !useDataSync || dst.Simulated(dst.Or(w)) {
		return f.Sync()
	}
	sc, ok := f.(syscallConnFile)
	if !ok {
		return f.Sync()
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return err
	}
	var sysErr error
	if err := rc.Control(func(fd uintptr) {
		for {
			sysErr = unix.Fdatasync(int(fd))
			if !errors.Is(sysErr, unix.EINTR) {
				break
			}
		}
	}); err != nil {
		return err
	}
	return sysErr
}
