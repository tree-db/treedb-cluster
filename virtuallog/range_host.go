package virtuallog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"treedb.dev/replication"
)

const maxRangeExportWatermarkRetries = 8

// RangeSnapshotRequest identifies the target range, keyspace bounds, and
// fencing metadata requested from a peer RangeSnapshotSource.
type RangeSnapshotRequest struct {
	PartitionID  string
	Bounds       replication.RangeBounds
	RangeEpoch   uint64
	MinWatermark replication.Watermark
	MaxEpoch     uint64
}

// RangeSnapshotSource streams a single range's [StartKey, EndKey) snapshot cut
// (encoded by replication.ExportRangeSnapshotCutStream) from a healthy peer
// directly to installFn without touching sibling ranges or object storage.
//
// Implementations MUST verify transport framing, per-frame checksums, range
// bounds, and RangeEpoch fencing before signaling io.EOF on the reader passed
// to installFn so mid-stream disconnects or epoch bumps abort atomically with
// zero partial keys applied.
type RangeSnapshotSource interface {
	StreamRangeSnapshot(ctx context.Context, req RangeSnapshotRequest, installFn func(r io.Reader) error) error
}

// isWALPrunedErr reports whether err indicates that the requested WAL index
// has been pruned or compacted and snapshot catch-up is required.
//
// Because virtuallog MUST remain consensus-library-agnostic (zero imports of
// go.etcd.io/raft/v3 or loglet/safekeeper), this helper checks ErrWALPruned,
// an optional IsWALPruned() interface, and the canonical safekeeper compaction
// message ("log entries compacted").
func isWALPrunedErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrWALPruned) {
		return true
	}
	var pruned interface{ IsWALPruned() bool }
	if errors.As(err, &pruned) && pruned.IsWALPruned() {
		return true
	}
	return strings.Contains(err.Error(), "log entries compacted")
}

// RangeBounds returns a defensive copy of the host's configured logical
// [StartKey, EndKey) range bounds and whether unified-keyspace range mode is
// enabled.
func (h *PartitionHost) RangeBounds() (replication.RangeBounds, bool) {
	if !h.rangeBoundsEnabled {
		return replication.RangeBounds{}, false
	}
	return h.rangeBounds.Clone(), true
}

// RangeEpoch returns the current monotonic structural RangeEpoch tracked by
// this PartitionHost without acquiring any mutex.
func (h *PartitionHost) RangeEpoch() uint64 {
	return h.rangeEpoch.Load()
}

// SetRangeEpoch atomically updates the structural RangeEpoch tracked by this
// PartitionHost (used to fence P2P range snapshot exports and installs).
func (h *PartitionHost) SetRangeEpoch(epoch uint64) {
	h.rangeEpoch.Store(epoch)
}

// SetRangeSnapshotSource configures or replaces the peer-to-peer range
// snapshot source used for zero-S3 catch-up on WAL compaction/pruning.
func (h *PartitionHost) SetRangeSnapshotSource(src RangeSnapshotSource) {
	h.opMu.Lock()
	h.rangeSnapshotSource = src
	h.opMu.Unlock()
}

func (h *PartitionHost) canCatchUpRangeFromSnapshot() bool {
	if !h.rangeBoundsEnabled {
		return false
	}
	h.opMu.Lock()
	hasSrc := h.rangeSnapshotSource != nil
	h.opMu.Unlock()
	return hasSrc
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (cw *countingWriter) Write(p []byte) (int, error) {
	n, err := cw.w.Write(p)
	cw.n += int64(n)
	return n, err
}

// ExportRangeToWriter streams a consistent point-in-time snapshot of this
// host's logical [StartKey, EndKey) range (plus its \x00sys/range/<PartitionID>/
// metadata) to w via replication.ExportRangeSnapshotCutStream.
//
// Outer-Lock Audit Guarantee: ExportRangeToWriter NEVER holds h.applyMu or
// h.dbMu during streaming (and never touches sibling ranges' locks). It grabs
// local references under a brief dbMu.RLock(), releases dbMu immediately, and
// lets replication.ExportRangeSnapshotCutStream acquire the per-partition
// StateApplier lock only long enough to verify the watermark and capture an
// immutable COW db.AcquireSnapshot() before streaming bytes.
func (h *PartitionHost) ExportRangeToWriter(ctx context.Context, w io.Writer) (replication.RangeSnapshotStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if w == nil {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: export writer is nil", ErrInvalidConfig)
	}
	if !h.rangeBoundsEnabled {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: %w: ExportRangeToWriter requires RangeBounds-enabled PartitionHost", ErrInvalidConfig, errors.ErrUnsupported)
	}

	h.dbMu.RLock()
	if h.dbClosed || h.db == nil || h.applier == nil {
		h.dbMu.RUnlock()
		return replication.RangeSnapshotStats{}, ErrClosed
	}
	db := h.db
	applier := h.applier
	h.dbMu.RUnlock()

	bounds := h.rangeBounds.Clone()
	opts := replication.RangeSnapshotCutOptions{
		Bounds:                  bounds,
		UseSystemRangeNamespace: applier.UsesSystemRangeNamespace(),
		KeyPrefix:               h.keyPrefix,
		Applier:                 applier,
	}

	cw := &countingWriter{w: w}
	var lastErr error
	for attempt := 0; attempt < maxRangeExportWatermarkRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return replication.RangeSnapshotStats{}, err
		}
		wm, err := applier.AppliedWatermark(h.partitionID)
		if err != nil {
			return replication.RangeSnapshotStats{}, fmt.Errorf("virtuallog: read range watermark for export: %w", err)
		}
		if wm.Index == 0 {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: cannot export empty range %q with index 0", replication.ErrInvalidWatermark, h.partitionID)
		}
		stats, err := replication.ExportRangeSnapshotCutStream(ctx, db, cw, wm, opts)
		if err == nil {
			return stats, nil
		}
		// ExportRangeSnapshotCutStream verifies persistedWM == wm BEFORE writing
		// any bytes to w. If a concurrent Apply on this range advanced the
		// watermark in the microsecond window before acquirePartitionLock, retry
		// cleanly only while 0 bytes have been emitted.
		if errors.Is(err, replication.ErrWatermarkMismatch) && cw.n == 0 {
			lastErr = err
			continue
		}
		return replication.RangeSnapshotStats{}, err
	}
	return replication.RangeSnapshotStats{}, lastErr
}

// InstallRangeFromReader reads, checksum-verifies, and atomically installs a
// range snapshot stream produced by ExportRangeToWriter /
// replication.ExportRangeSnapshotCutStream into this host's SharedDB without
// closing or swapping SharedDB and without blocking sibling ranges.
//
// Only RoleFollower hosts accept live snapshot installs (RolePrimary fails
// closed with ErrReadOnlyReplica).
func (h *PartitionHost) InstallRangeFromReader(ctx context.Context, r io.Reader) (replication.RangeSnapshotStats, error) {
	if h.Role() != RoleFollower {
		return replication.RangeSnapshotStats{}, ErrReadOnlyReplica
	}
	var maxEpoch uint64
	if vl := h.VirtualLog(); vl != nil {
		maxEpoch = vl.Epoch()
	}
	return h.installRangeFromReaderInternal(ctx, r, maxEpoch, replication.Watermark{}, false)
}

func (h *PartitionHost) installRangeFromReaderInternal(
	ctx context.Context,
	r io.Reader,
	maxEpoch uint64,
	minCurrentWM replication.Watermark,
	requireStrictAdvance bool,
) (replication.RangeSnapshotStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if r == nil {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: install reader is nil", ErrInvalidConfig)
	}
	if !h.rangeBoundsEnabled {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: %w: InstallRangeFromReader requires RangeBounds-enabled PartitionHost", ErrInvalidConfig, errors.ErrUnsupported)
	}

	h.dbMu.RLock()
	if h.dbClosed || h.db == nil || h.applier == nil {
		h.dbMu.RUnlock()
		return replication.RangeSnapshotStats{}, ErrClosed
	}
	db := h.db
	applier := h.applier
	h.dbMu.RUnlock()

	bounds := h.rangeBounds.Clone()
	opts := replication.RangeSnapshotCutOptions{
		Bounds:                  bounds,
		UseSystemRangeNamespace: applier.UsesSystemRangeNamespace(),
		KeyPrefix:               h.keyPrefix,
		Applier:                 applier,
	}

	// InstallRangeSnapshotCutStream reads, stages, and checksum-verifies the
	// entire stream BEFORE acquiring the per-partition StateApplier lock and
	// applying [StartKey, EndKey), so neither h.applyMu nor sibling ranges are
	// blocked during network I/O and mid-stream failures leave zero partial keys.
	stats, err := replication.InstallRangeSnapshotCutStream(ctx, db, r, opts)
	if err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if stats.Watermark.PartitionID != h.partitionID {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: installed range snapshot partition %q != host %q",
			ErrInvalidConfig, stats.Watermark.PartitionID, h.partitionID)
	}
	if maxEpoch > 0 && stats.Watermark.Epoch > maxEpoch {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: installed range snapshot epoch %d > loglet epoch %d",
			ErrStaleEpoch, stats.Watermark.Epoch, maxEpoch)
	}
	if requireStrictAdvance && minCurrentWM.Index > 0 && !watermarkStrictlyAfter(stats.Watermark, minCurrentWM) {
		return stats, fmt.Errorf("%w: peer range snapshot watermark %+v is not ahead of local watermark %+v",
			ErrWALPruned, stats.Watermark, minCurrentWM)
	}

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return replication.RangeSnapshotStats{}, ErrClosed
	}
	h.setAppliedWMLocked(stats.Watermark)
	h.opMu.Unlock()
	return stats, nil
}

// catchUpRangeFromSnapshot hydrates this RangeBounds-enabled SharedDB host's
// [StartKey, EndKey) span from its configured RangeSnapshotSource when WAL
// replay encounters ErrWALPruned / compacted Safekeeper logs.
//
// Outer-Lock Audit: serialized per-range via h.rangeInstallMu strictly outside
// h.applyMu, h.opMu, and h.dbMu so sibling ranges on SharedDB are never
// stalled and SharedDB is never closed or swapped.
func (h *PartitionHost) catchUpRangeFromSnapshot(
	ctx context.Context,
	maxEpoch uint64,
	minCurrentWM replication.Watermark,
) (replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.Watermark{}, err
	}
	if !h.rangeBoundsEnabled {
		return replication.Watermark{}, fmt.Errorf("%w: %w: range snapshot catch-up requires RangeBounds-enabled PartitionHost", ErrInvalidConfig, errors.ErrUnsupported)
	}

	h.rangeInstallMu.Lock()
	defer h.rangeInstallMu.Unlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return replication.Watermark{}, ErrClosed
	}
	curWM := h.appliedWM
	src := h.rangeSnapshotSource
	h.opMu.Unlock()

	if src == nil {
		return replication.Watermark{}, fmt.Errorf("%w: %w: RangeSnapshotSource is nil for SharedDB range host", ErrInvalidConfig, errors.ErrUnsupported)
	}

	// If a concurrent catch-up already advanced past minCurrentWM, skip duplicate transfer.
	if minCurrentWM.Index > 0 && watermarkStrictlyAfter(curWM, minCurrentWM) {
		return curWM, nil
	}
	if watermarkStrictlyAfter(curWM, minCurrentWM) {
		minCurrentWM = curWM
	}

	req := RangeSnapshotRequest{
		PartitionID:  h.partitionID,
		Bounds:       h.rangeBounds.Clone(),
		RangeEpoch:   h.rangeEpoch.Load(),
		MinWatermark: minCurrentWM,
		MaxEpoch:     maxEpoch,
	}

	var installedStats replication.RangeSnapshotStats
	err := src.StreamRangeSnapshot(ctx, req, func(r io.Reader) error {
		st, ierr := h.installRangeFromReaderInternal(ctx, r, maxEpoch, minCurrentWM, minCurrentWM.Index > 0)
		if ierr != nil {
			return ierr
		}
		installedStats = st
		return nil
	})
	if err != nil {
		return replication.Watermark{}, err
	}
	return installedStats.Watermark, nil
}
