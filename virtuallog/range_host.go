package virtuallog

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"strings"

	"treedb.dev/replication"
)

const (
	maxRangeExportWatermarkRetries = 8
	rangeSnapHeaderMagic           = "TDRS"
	rangeSnapHeaderVersionV1       = uint8(1)
	rangeSnapHeaderFlagSysNS       = uint8(1 << 0)
	rangeSnapFixedHeaderBytes      = 42
	maxRangeSnapKeyBytes           = 64 << 10
	maxRangeStageInMemBytes        = 4 << 20 // 4 MiB in RAM, spill to temp file above
)

var rangeCastagnoliTable = crc32.MakeTable(crc32.Castagnoli)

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

// currentRangeBounds returns a lock-free defensive copy of the host's active
// RangeBounds (safe under concurrent SplitBarrier/MergeBarrier updates).
func (h *PartitionHost) currentRangeBounds() replication.RangeBounds {
	if st := h.rangeState.Load(); st != nil {
		return st.bounds.Clone()
	}
	return h.rangeBounds.Clone()
}

// RangeBounds returns a defensive copy of the host's configured logical
// [StartKey, EndKey) range bounds and whether unified-keyspace range mode is
// enabled.
func (h *PartitionHost) RangeBounds() (replication.RangeBounds, bool) {
	if !h.rangeBoundsEnabled {
		return replication.RangeBounds{}, false
	}
	return h.currentRangeBounds(), true
}

// RangeEpoch returns the current monotonic structural RangeEpoch tracked by
// this PartitionHost without acquiring any mutex.
func (h *PartitionHost) RangeEpoch() uint64 {
	if st := h.rangeState.Load(); st != nil {
		return st.epoch
	}
	return 0
}

// SetRangeEpoch atomically updates the structural RangeEpoch tracked by this
// PartitionHost (used to fence P2P range snapshot exports and installs).
func (h *PartitionHost) SetRangeEpoch(epoch uint64) {
	h.opMu.Lock()
	h.updateRangeStateLocked(func(next *rangeBarrierState) {
		next.epoch = epoch
	})
	h.opMu.Unlock()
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

	bounds := h.currentRangeBounds()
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

// stagedRangeStream buffers an incoming range snapshot stream outside
// PartitionHost locks (in memory up to 4 MiB, spilling to a temporary file
// above that) so all header/fencing validation completes BEFORE acquiring
// applyMu/dbMu or mutating SharedDB.
type stagedRangeStream struct {
	mem  []byte
	file *os.File
	path string
}

func (s *stagedRangeStream) reader() (io.Reader, error) {
	if s.file != nil {
		if _, err := s.file.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		return s.file, nil
	}
	return bytes.NewReader(s.mem), nil
}

func (s *stagedRangeStream) close() {
	if s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
	if s.path != "" {
		_ = os.Remove(s.path)
		s.path = ""
	}
	s.mem = nil
}

func stageRangeStreamAndParseHeader(ctx context.Context, r io.Reader) (*stagedRangeStream, replication.Watermark, replication.RangeBounds, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, replication.Watermark{}, replication.RangeBounds{}, false, err
	}
	staged := &stagedRangeStream{}
	cleanup := true
	defer func() {
		if cleanup {
			staged.close()
		}
	}()

	var (
		buf   [64 << 10]byte
		total int64
	)
	for {
		if err := ctx.Err(); err != nil {
			return nil, replication.Watermark{}, replication.RangeBounds{}, false, err
		}
		n, readErr := r.Read(buf[:])
		if n > 0 {
			chunk := buf[:n]
			if staged.file == nil && total+int64(n) > maxRangeStageInMemBytes {
				f, err := os.CreateTemp("", "treedb-range-stage-*")
				if err != nil {
					return nil, replication.Watermark{}, replication.RangeBounds{}, false, fmt.Errorf("virtuallog: create range stage temp file: %w", err)
				}
				staged.file = f
				staged.path = f.Name()
				if len(staged.mem) > 0 {
					if _, werr := staged.file.Write(staged.mem); werr != nil {
						return nil, replication.Watermark{}, replication.RangeBounds{}, false, fmt.Errorf("virtuallog: spill range stage temp file: %w", werr)
					}
					staged.mem = nil
				}
			}
			if staged.file != nil {
				if _, werr := staged.file.Write(chunk); werr != nil {
					return nil, replication.Watermark{}, replication.RangeBounds{}, false, fmt.Errorf("virtuallog: write range stage temp file: %w", werr)
				}
			} else {
				staged.mem = append(staged.mem, chunk...)
			}
			total += int64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, replication.Watermark{}, replication.RangeBounds{}, false, readErr
		}
	}

	rd, err := staged.reader()
	if err != nil {
		return nil, replication.Watermark{}, replication.RangeBounds{}, false, err
	}

	var fixedHdr [rangeSnapFixedHeaderBytes]byte
	if _, err := io.ReadFull(rd, fixedHdr[:]); err != nil {
		return nil, replication.Watermark{}, replication.RangeBounds{}, false, fmt.Errorf("%w: truncated range snapshot header: %v", replication.ErrCorruptEnvelope, err)
	}
	if string(fixedHdr[0:4]) != rangeSnapHeaderMagic {
		return nil, replication.Watermark{}, replication.RangeBounds{}, false, fmt.Errorf("%w: invalid range snapshot magic", replication.ErrCorruptEnvelope)
	}
	if fixedHdr[4] != rangeSnapHeaderVersionV1 {
		return nil, replication.Watermark{}, replication.RangeBounds{}, false, fmt.Errorf("%w: unsupported range snapshot version %d", replication.ErrCorruptEnvelope, fixedHdr[4])
	}
	streamSysNS := (fixedHdr[5] & rangeSnapHeaderFlagSysNS) != 0
	epoch := binary.BigEndian.Uint64(fixedHdr[6:14])
	term := binary.BigEndian.Uint64(fixedHdr[14:22])
	index := binary.BigEndian.Uint64(fixedHdr[22:30])
	partLen := binary.BigEndian.Uint32(fixedHdr[30:34])
	startLen := binary.BigEndian.Uint32(fixedHdr[34:38])
	endLen := binary.BigEndian.Uint32(fixedHdr[38:42])
	if partLen == 0 || partLen > replication.MaxPartitionIDBytes || startLen > maxRangeSnapKeyBytes || endLen > maxRangeSnapKeyBytes {
		return nil, replication.Watermark{}, replication.RangeBounds{}, false, fmt.Errorf("%w: invalid range snapshot header lengths", replication.ErrCorruptEnvelope)
	}

	varBuf := make([]byte, int(partLen)+int(startLen)+int(endLen)+4)
	if _, err := io.ReadFull(rd, varBuf); err != nil {
		return nil, replication.Watermark{}, replication.RangeBounds{}, false, fmt.Errorf("%w: truncated range snapshot header payload: %v", replication.ErrCorruptEnvelope, err)
	}
	hdrHash := crc32.New(rangeCastagnoliTable)
	_, _ = hdrHash.Write(fixedHdr[:])
	_, _ = hdrHash.Write(varBuf[:len(varBuf)-4])
	wantHdrCRC := binary.BigEndian.Uint32(varBuf[len(varBuf)-4:])
	if hdrHash.Sum32() != wantHdrCRC {
		return nil, replication.Watermark{}, replication.RangeBounds{}, false, fmt.Errorf("%w: range snapshot header crc32c mismatch", replication.ErrCorruptEnvelope)
	}

	off := 0
	partID := string(varBuf[off : off+int(partLen)])
	off += int(partLen)
	startKey := append([]byte(nil), varBuf[off:off+int(startLen)]...)
	off += int(startLen)
	endKey := append([]byte(nil), varBuf[off:off+int(endLen)]...)

	wm := replication.Watermark{
		PartitionID: partID,
		Epoch:       epoch,
		Term:        term,
		Index:       index,
	}
	bounds := replication.RangeBounds{
		StartKey: startKey,
		EndKey:   endKey,
	}
	cleanup = false
	return staged, wm, bounds, streamSysNS, nil
}

// InstallRangeFromReader reads, checksum-verifies, and atomically installs a
// range snapshot stream produced by ExportRangeToWriter /
// replication.ExportRangeSnapshotCutStream into this host's SharedDB without
// closing or swapping SharedDB and without blocking sibling ranges.
//
// Only RoleFollower hosts accept live snapshot installs (RolePrimary fails
// closed with ErrReadOnlyReplica). Network/stream staging and header validation
// execute strictly outside applyMu/dbMu; only the local DB commit phase
// acquires this range's applyMu -> dbMu (never blocking sibling ranges).
func (h *PartitionHost) InstallRangeFromReader(ctx context.Context, r io.Reader) (replication.RangeSnapshotStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	if !h.rangeBoundsEnabled {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: %w: InstallRangeFromReader requires RangeBounds-enabled PartitionHost", ErrInvalidConfig, errors.ErrUnsupported)
	}

	h.rangeInstallMu.Lock()
	defer h.rangeInstallMu.Unlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return replication.RangeSnapshotStats{}, ErrClosed
	}
	if h.role != RoleFollower {
		h.opMu.Unlock()
		return replication.RangeSnapshotStats{}, ErrReadOnlyReplica
	}
	var maxEpoch uint64
	if h.vlog != nil {
		maxEpoch = h.vlog.Epoch()
	}
	curWM := h.appliedWM
	expectedRangeEpoch := h.RangeEpoch()
	h.opMu.Unlock()

	return h.installRangeFromReaderUnderInstallMu(ctx, r, maxEpoch, curWM, expectedRangeEpoch, false, false)
}

// installRangeFromReaderUnderInstallMu stages and validates the full stream
// strictly outside applyMu/dbMu, then acquires ONLY this range's applyMu ->
// opMu -> dbMu to re-verify liveness/role/RangeEpoch/watermark monotonicity and
// atomically apply [StartKey, EndKey) without touching sibling ranges.
//
// Caller MUST hold h.rangeInstallMu.
func (h *PartitionHost) installRangeFromReaderUnderInstallMu(
	ctx context.Context,
	r io.Reader,
	maxEpoch uint64,
	minCurrentWM replication.Watermark,
	expectedRangeEpoch uint64,
	requireStrictAdvance bool,
	allowPrimary bool,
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
	wantSysNS := h.applier.UsesSystemRangeNamespace()
	h.dbMu.RUnlock()

	// Phase 1 (LOCK-FREE for applyMu/opMu/dbMu): read entire stream into staging
	// and validate header PartitionID, RangeBounds, namespace, Epoch, and
	// watermark monotonicity BEFORE touching SharedDB.
	staged, hdrWM, hdrBounds, hdrSysNS, err := stageRangeStreamAndParseHeader(ctx, r)
	if err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	defer staged.close()

	if hdrWM.PartitionID != h.partitionID {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: range snapshot partition %q != host %q",
			ErrInvalidConfig, hdrWM.PartitionID, h.partitionID)
	}
	if hdrSysNS != wantSysNS {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: range snapshot metadata namespace mismatch (stream sys=%v, host sys=%v)",
			replication.ErrCorruptEnvelope, hdrSysNS, wantSysNS)
	}
	curBounds := h.currentRangeBounds()
	if !bytes.Equal(hdrBounds.StartKey, curBounds.StartKey) || !bytes.Equal(hdrBounds.EndKey, curBounds.EndKey) {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: range snapshot bounds [%x,%x) != host [%x,%x)",
			replication.ErrOutOfRangeBounds, hdrBounds.StartKey, hdrBounds.EndKey, curBounds.StartKey, curBounds.EndKey)
	}
	if hdrWM.Index == 0 {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: range snapshot watermark index must be >= 1", replication.ErrInvalidWatermark)
	}
	if maxEpoch > 0 && hdrWM.Epoch > maxEpoch {
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: range snapshot epoch %d > loglet epoch %d",
			ErrStaleEpoch, hdrWM.Epoch, maxEpoch)
	}
	if minCurrentWM.Index > 0 {
		if requireStrictAdvance && !watermarkStrictlyAfter(hdrWM, minCurrentWM) {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: peer range snapshot watermark %+v is not ahead of local watermark %+v",
				ErrWALPruned, hdrWM, minCurrentWM)
		}
		if watermarkStrictlyAfter(minCurrentWM, hdrWM) {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: range snapshot watermark %+v regresses local watermark %+v",
				ErrStaleEpoch, hdrWM, minCurrentWM)
		}
	}

	// Phase 2 (LOCAL COMMIT ONLY — per-range applyMu -> opMu -> dbMu):
	// serialize against this range's local applies, Read callbacks, Close, and
	// PromoteToPrimary/FollowEpoch while leaving sibling ranges R2..R1000 100%
	// unblocked.
	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	h.opMu.Lock()
	if h.closed {
		h.opMu.Unlock()
		return replication.RangeSnapshotStats{}, ErrClosed
	}
	if !allowPrimary && h.role != RoleFollower {
		h.opMu.Unlock()
		return replication.RangeSnapshotStats{}, ErrReadOnlyReplica
	}
	if expectedRangeEpoch > 0 && h.RangeEpoch() != expectedRangeEpoch {
		curEpoch := h.RangeEpoch()
		h.opMu.Unlock()
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: range epoch changed during install (%d -> %d)",
			ErrFenced, expectedRangeEpoch, curEpoch)
	}
	if h.vlog != nil && hdrWM.Epoch > h.vlog.Epoch() {
		vlogEpoch := h.vlog.Epoch()
		h.opMu.Unlock()
		return replication.RangeSnapshotStats{}, fmt.Errorf("%w: range snapshot epoch %d > active loglet epoch %d",
			ErrStaleEpoch, hdrWM.Epoch, vlogEpoch)
	}
	liveWM := h.appliedWM
	h.opMu.Unlock()

	if liveWM.Index > 0 {
		if requireStrictAdvance && !watermarkStrictlyAfter(hdrWM, liveWM) {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: peer range snapshot watermark %+v is not ahead of live local watermark %+v",
				ErrWALPruned, hdrWM, liveWM)
		}
		if watermarkStrictlyAfter(liveWM, hdrWM) {
			return replication.RangeSnapshotStats{}, fmt.Errorf("%w: range snapshot watermark %+v regresses live local watermark %+v",
				ErrStaleEpoch, hdrWM, liveWM)
		}
	}

	stagedReader, err := staged.reader()
	if err != nil {
		return replication.RangeSnapshotStats{}, err
	}

	h.dbMu.Lock()
	if h.dbClosed || h.db == nil || h.applier == nil {
		h.dbMu.Unlock()
		return replication.RangeSnapshotStats{}, ErrClosed
	}
	opts := replication.RangeSnapshotCutOptions{
		Bounds:                  h.currentRangeBounds(),
		UseSystemRangeNamespace: h.applier.UsesSystemRangeNamespace(),
		KeyPrefix:               h.keyPrefix,
		Applier:                 h.applier,
	}
	stats, err := replication.InstallRangeSnapshotCutStream(ctx, h.db, stagedReader, opts)
	h.dbMu.Unlock()
	if err != nil {
		return replication.RangeSnapshotStats{}, err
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

// catchUpRangeFromSnapshot hydrates this RangeBounds-enabled host's
// [StartKey, EndKey) span from its configured RangeSnapshotSource when WAL
// replay encounters ErrWALPruned / compacted Safekeeper logs.
//
// Outer-Lock Audit: serialized per-range via h.rangeInstallMu strictly outside
// h.applyMu, h.opMu, and h.dbMu during TCP download; only the local commit
// phase briefly acquires this range's applyMu -> dbMu (sibling ranges on
// SharedDB are never blocked, and SharedDB is never closed or swapped).
func (h *PartitionHost) catchUpRangeFromSnapshot(
	ctx context.Context,
	maxEpoch uint64,
	minCurrentWM replication.Watermark,
	allowPrimary bool,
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
	if !allowPrimary && h.role != RoleFollower {
		h.opMu.Unlock()
		return replication.Watermark{}, ErrReadOnlyReplica
	}
	curWM := h.appliedWM
	src := h.rangeSnapshotSource
	expectedRangeEpoch := h.RangeEpoch()
	h.opMu.Unlock()

	if src == nil {
		return replication.Watermark{}, fmt.Errorf("%w: %w: RangeSnapshotSource is nil for range host", ErrInvalidConfig, errors.ErrUnsupported)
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
		Bounds:       h.currentRangeBounds(),
		RangeEpoch:   expectedRangeEpoch,
		MinWatermark: minCurrentWM,
		MaxEpoch:     maxEpoch,
	}

	var installedStats replication.RangeSnapshotStats
	err := src.StreamRangeSnapshot(ctx, req, func(r io.Reader) error {
		st, ierr := h.installRangeFromReaderUnderInstallMu(ctx, r, maxEpoch, minCurrentWM, expectedRangeEpoch, minCurrentWM.Index > 0, allowPrimary)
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
