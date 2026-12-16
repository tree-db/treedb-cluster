//go:build !unix || aix || solaris

package node

import (
	"fmt"
	"os"
	"runtime"
)

func lockDataDir(dir string) (*os.File, error) {
	return nil, fmt.Errorf("%w: exclusive data directory locking is unsupported on %s/%s (%q)", ErrDataDirLocked, runtime.GOOS, runtime.GOARCH, dir)
}

func unlockDataDir(f *os.File) error {
	if f == nil {
		return nil
	}
	return f.Close()
}
