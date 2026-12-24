//go:build !linux

package safekeeper

import (
	"io"

	"github.com/prince776/go-dst-kit/dst"
)

var (
	probePwritev2DSyncFn func(fd int, data []byte, offset int64) error
	onLinuxWALSyncMode   func(usedDSync bool)
)

func isWALSpaceExhaustedErr(_ error) bool {
	return false
}

func zeroFillWALRange(_ *dst.World, _ dst.File, _, _ int64) (bool, error) {
	return false, nil
}

func probeWALPwritev2DSync(_ *dst.World, _ dst.File, _ int64) (bool, error) {
	return false, nil
}

func writeAndSyncWALFrameAt(w *dst.World, f dst.File, frame []byte, offset int64, mustSync, disableSync, useDataSync, _ bool) error {
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	if err := writeFull(f, frame); err != nil {
		return err
	}
	if mustSync && !disableSync {
		return syncWALData(w, f, useDataSync)
	}
	return nil
}

func syncWALData(_ *dst.World, f dst.File, _ bool) error {
	return f.Sync()
}
