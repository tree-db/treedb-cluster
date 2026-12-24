//go:build linux

package safekeeper

import (
	"errors"
	"io"
	"syscall"

	"github.com/prince776/go-dst-kit/dst"
	"golang.org/x/sys/unix"
)

type syscallConnFile interface {
	SyscallConn() (syscall.RawConn, error)
}

// walZeroChunk is a shared read-only 256 KiB zero buffer used to convert newly
// extended WAL ranges into written extents via explicit-offset pwrite.
var walZeroChunk [initialWALZeroFillBytes]byte

var (
	probePwritev2DSyncFn = pwritev2DSyncFD
	onLinuxWALSyncMode   func(usedDSync bool)
)

func isWALSpaceExhaustedErr(err error) bool {
	return errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT)
}

func pwriteFullFD(fd int, data []byte, offset int64) error {
	for len(data) > 0 {
		n, err := unix.Pwrite(fd, data, offset)
		if err != nil {
			if errors.Is(err, unix.EINTR) || errors.Is(err, unix.EAGAIN) {
				continue
			}
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
		offset += int64(n)
	}
	return nil
}

func pwritev2DSyncFD(fd int, data []byte, offset int64) error {
	var iovs [1][]byte
	for len(data) > 0 {
		iovs[0] = data
		n, err := unix.Pwritev2(fd, iovs[:], offset, unix.RWF_DSYNC)
		if err != nil {
			if errors.Is(err, unix.EINTR) || errors.Is(err, unix.EAGAIN) {
				continue
			}
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
		offset += int64(n)
	}
	return nil
}

// zeroFillWALRange writes explicit-offset zeros across [fromOffset, toOffset)
// on real Linux OS files so ext4/XFS allocate written extents rather than
// unwritten extents (which otherwise trigger extent-tree splits and JBD2
// journal commits on every fdatasync). Callers must follow a true return with
// f.Sync() and handle ENOSPC/EDQUOT rollback via f.Truncate(activeSize).
func zeroFillWALRange(w *dst.World, f dst.File, fromOffset, toOffset int64) (bool, error) {
	if dst.Simulated(dst.Or(w)) || f == nil || toOffset <= fromOffset {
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
		off := fromOffset
		for off < toOffset {
			rem := toOffset - off
			n := int64(len(walZeroChunk))
			if rem < n {
				n = rem
			}
			if err := pwriteFullFD(int(fd), walZeroChunk[:n], off); err != nil {
				sysErr = err
				return
			}
			off += n
		}
	}); err != nil {
		return false, err
	}
	if sysErr != nil {
		return false, sysErr
	}
	return true, nil
}

// probeWALPwritev2DSync safely probes pwritev2(RWF_DSYNC) support once per
// segment by performing an idempotent 1-byte zero write at offset inside a
// newly zero-filled tail. Works with os.O_WRONLY without ReadAt.
func isPwritev2Unsupported(err error) bool {
	return errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.EINVAL) ||
		errors.Is(err, unix.ENOSYS) ||
		errors.Is(err, unix.EPERM)
}

func probeWALPwritev2DSync(w *dst.World, f dst.File, offset int64) (bool, error) {
	if dst.Simulated(dst.Or(w)) || f == nil || offset < 0 {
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
	var probe [1]byte
	var sysErr error
	if err := rc.Control(func(fd uintptr) {
		sysErr = probePwritev2DSyncFn(int(fd), probe[:], offset)
	}); err != nil {
		return false, err
	}
	if sysErr != nil {
		if isPwritev2Unsupported(sysErr) {
			return false, nil
		}
		return false, sysErr
	}
	return true, nil
}

// writeAndSyncWALFrameAt writes frame at explicit byte offset and applies the
// requested durability barrier. On real Linux syscallConnFile handles when
// mustSync && !disableSync && useDataSync && useDSync, the write and data sync
// are fused into a single pwritev2(RWF_DSYNC) syscall. Non-syscallConnFile and
// simulated handles seek explicitly before writeFull so Write() wrappers remain
// intact even after earlier explicit-offset pwrite/pwritev2 calls.
func writeAndSyncWALFrameAt(w *dst.World, f dst.File, frame []byte, offset int64, mustSync, disableSync, useDataSync, useDSync bool) error {
	if !dst.Simulated(dst.Or(w)) {
		if sc, ok := f.(syscallConnFile); ok {
			rc, err := sc.SyscallConn()
			if err != nil {
				return err
			}
			if mustSync && !disableSync && useDataSync && useDSync {
				var sysErr error
				if err := rc.Control(func(fd uintptr) {
					sysErr = pwritev2DSyncFD(int(fd), frame, offset)
				}); err != nil {
					return err
				}
				if sysErr == nil {
					if obs := onLinuxWALSyncMode; obs != nil {
						obs(true)
					}
					return nil
				}
				if !isPwritev2Unsupported(sysErr) {
					return sysErr
				}
				// Fall through cleanly to pwrite + fdatasync if pwritev2(RWF_DSYNC)
				// is rejected as unsupported at runtime (e.g. seccomp EPERM/ENOSYS).
			}
			var sysErr error
			if err := rc.Control(func(fd uintptr) {
				sysErr = pwriteFullFD(int(fd), frame, offset)
				if sysErr == nil && mustSync && !disableSync && useDataSync {
					for {
						sysErr = unix.Fdatasync(int(fd))
						if !errors.Is(sysErr, unix.EINTR) {
							break
						}
					}
				}
			}); err != nil {
				return err
			}
			if sysErr != nil {
				return sysErr
			}
			if mustSync && !disableSync && useDataSync {
				if obs := onLinuxWALSyncMode; obs != nil {
					obs(false)
				}
			}
			if mustSync && !disableSync && !useDataSync {
				return f.Sync()
			}
			return nil
		}
	}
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
