//go:build !unix || aix || solaris

package safekeeper

import (
	"fmt"
	"os"
	"runtime"
)

func lockWALDir(dir string) (*os.File, error) {
	return nil, fmt.Errorf("%w: exclusive WAL directory locking is unsupported on %s/%s (%q)", ErrWALLocked, runtime.GOOS, runtime.GOARCH, dir)
}

func unlockWALDir(f *os.File) error {
	if f == nil {
		return nil
	}
	return f.Close()
}
