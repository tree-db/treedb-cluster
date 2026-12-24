//go:build unix && !aix && !solaris

package node

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func lockDataDir(dir string) (*os.File, error) {
	lockPath := filepath.Join(dir, "NODE.LOCK")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("node: open data dir lock %q: %w", lockPath, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%w: %q", ErrDataDirLocked, dir)
		}
		return nil, fmt.Errorf("node: flock %q: %w", lockPath, err)
	}
	return f, nil
}

func unlockDataDir(f *os.File) error {
	if f == nil {
		return nil
	}
	unlockErr := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	closeErr := f.Close()
	if unlockErr != nil {
		return unlockErr
	}
	return closeErr
}
