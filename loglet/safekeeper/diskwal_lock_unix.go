//go:build unix && !aix && !solaris

package safekeeper

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/realworld"
)

type simLockedFile struct {
	dst.File
	unlock func() error
}

func (f *simLockedFile) Close() error {
	if f.unlock != nil {
		u := f.unlock
		f.unlock = nil
		return u()
	}
	return nil
}

func lockWALDir(w *dst.World, dir string) (dst.File, error) {
	lockPath := filepath.Join(dir, "LOCK")
	if w != nil && w != realworld.Default() {
		unlock, err := dst.LockFile(w.FS(), lockPath)
		if err != nil {
			if errors.Is(err, dst.ErrLocked) {
				return nil, fmt.Errorf("%w: %q", ErrWALLocked, dir)
			}
			return nil, fmt.Errorf("safekeeper diskwal: lock %q: %w", lockPath, err)
		}
		return &simLockedFile{unlock: unlock}, nil
	}
	f, err := w.FS().OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("safekeeper diskwal: open lock file %q: %w", lockPath, err)
	}
	osf, ok := f.(*os.File)
	if !ok {
		_ = f.Close()
		return nil, fmt.Errorf("%w: unsupported WAL lock file %T for %q", ErrWALLocked, f, lockPath)
	}
	if err := syscall.Flock(int(osf.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%w: %q", ErrWALLocked, dir)
		}
		return nil, fmt.Errorf("safekeeper diskwal: flock %q: %w", lockPath, err)
	}
	return f, nil
}

func unlockWALDir(f dst.File) error {
	if f == nil {
		return nil
	}
	if sf, ok := f.(*simLockedFile); ok {
		return sf.Close()
	}
	var unlockErr error
	if osf, ok := f.(*os.File); ok {
		unlockErr = syscall.Flock(int(osf.Fd()), syscall.LOCK_UN)
	}
	closeErr := f.Close()
	if unlockErr != nil {
		return unlockErr
	}
	return closeErr
}
