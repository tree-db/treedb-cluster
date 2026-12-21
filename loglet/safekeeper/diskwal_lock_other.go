//go:build !unix || aix || solaris

package safekeeper

import (
	"fmt"
	"runtime"

	"github.com/prince776/go-dst-kit/dst"
)

func lockWALDir(_ *dst.World, dir string) (dst.File, error) {
	return nil, fmt.Errorf("%w: exclusive WAL directory locking is unsupported on %s/%s (%q)", ErrWALLocked, runtime.GOOS, runtime.GOARCH, dir)
}

func unlockWALDir(f dst.File) error {
	if f == nil {
		return nil
	}
	return f.Close()
}
