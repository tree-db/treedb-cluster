//go:build !linux

package safekeeper

import "github.com/prince776/go-dst-kit/dst"

func preallocateWALFile(_ *dst.World, _ dst.File, _ int64) (bool, error) {
	return false, nil
}

func syncWALData(_ *dst.World, f dst.File, _ bool) error {
	return f.Sync()
}
