//go:build !unix

package safekeeper

import "os"

func lockWALDir(dir string) (*os.File, error) {
	return nil, nil
}

func unlockWALDir(f *os.File) error {
	if f == nil {
		return nil
	}
	return f.Close()
}
