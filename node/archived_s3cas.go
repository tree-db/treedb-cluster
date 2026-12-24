package node

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"sort"
	"sync/atomic"

	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	s3casSegmentMagic         = "TDBW"
	s3casSegmentVersionV1     = uint8(1)
	s3casSegmentHeaderBytes   = 4 + 1 + 4 // magic + version + recordCount
	s3casSegmentChecksumBytes = 4
	s3casSegmentMinBytes      = s3casSegmentHeaderBytes + s3casSegmentChecksumBytes
)

var s3casCastagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// archivedS3CASLoglet provides a read-only virtuallog.Loglet view over a
// superseded sealed S3CAS epoch archived at <prefix>/wal/sealed_epoch_<epoch>.json
// (with crash-atomic fallback to epoch_manifest.json's embedded PrevSealed) so
// NewNode can replay predecessor epochs on cold restart after promotion without
// modifying loglet/s3cas.
type archivedS3CASLoglet struct {
	partitionID string
	epoch       uint64
	backend     objstore.Backend
	manifest    s3cas.EpochManifest
	closed      atomic.Bool
}

var (
	_ virtuallog.Loglet                      = (*archivedS3CASLoglet)(nil)
	_ virtuallog.LinearizableWatermarkReader = (*archivedS3CASLoglet)(nil)
	_ virtuallog.PartitionIDProvider         = (*archivedS3CASLoglet)(nil)
	_ virtuallog.ReadOnlyProvider            = (*archivedS3CASLoglet)(nil)
)

func openArchivedS3CASLoglet(
	ctx context.Context,
	backend objstore.Backend,
	prefix string,
	partitionID string,
	epoch uint64,
) (*archivedS3CASLoglet, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if backend == nil {
		return nil, fmt.Errorf("%w: object-store backend is nil", virtuallog.ErrInvalidConfig)
	}

	var manifest s3cas.EpochManifest
	sealedKey := s3cas.SealedEpochManifestKey(prefix, epoch)
	rawSealed, err := backend.Get(ctx, sealedKey)
	if err == nil {
		if uerr := json.Unmarshal(rawSealed, &manifest); uerr != nil {
			return nil, fmt.Errorf("archived s3cas: decode sealed manifest %q: %w", sealedKey, uerr)
		}
	} else if errors.Is(err, objstore.ErrNotFound) {
		// Crash-atomic fallback: check epoch_manifest.json for an embedded
		// PrevSealed archive matching epoch (in case a prior owner crashed
		// between PutIfMatch and PutIfAbsent).
		curKey := s3cas.EpochManifestKey(prefix)
		rawCur, gerr := backend.Get(ctx, curKey)
		if gerr != nil {
			return nil, fmt.Errorf("%w: sealed manifest %q missing and read %q failed: %v", virtuallog.ErrFenced, sealedKey, curKey, gerr)
		}
		var cur s3cas.EpochManifest
		if uerr := json.Unmarshal(rawCur, &cur); uerr != nil {
			return nil, fmt.Errorf("archived s3cas: decode current manifest %q: %w", curKey, uerr)
		}
		if cur.PrevSealed == nil || cur.PrevSealed.Epoch != epoch || !cur.PrevSealed.Sealed {
			return nil, fmt.Errorf("%w: sealed manifest %q not found (active epoch=%d)", virtuallog.ErrFenced, sealedKey, cur.Epoch)
		}
		manifest = *cur.PrevSealed
	} else {
		return nil, fmt.Errorf("archived s3cas: read sealed manifest %q: %w", sealedKey, err)
	}

	if manifest.Epoch != epoch || !manifest.Sealed {
		return nil, fmt.Errorf("%w: archived manifest %q invalid (epoch=%d sealed=%v)", virtuallog.ErrFenced, sealedKey, manifest.Epoch, manifest.Sealed)
	}
	if manifest.PartitionID != "" && manifest.PartitionID != partitionID {
		return nil, fmt.Errorf("%w: archived manifest partition %q != configured %q", virtuallog.ErrInvalidConfig, manifest.PartitionID, partitionID)
	}

	return &archivedS3CASLoglet{
		partitionID: partitionID,
		epoch:       epoch,
		backend:     backend,
		manifest:    manifest,
	}, nil
}

func (l *archivedS3CASLoglet) Tier() virtuallog.Tier { return virtuallog.TierColdS3CAS }
func (l *archivedS3CASLoglet) Epoch() uint64         { return l.epoch }
func (l *archivedS3CASLoglet) PartitionID() string   { return l.partitionID }
func (l *archivedS3CASLoglet) IsReadOnly() bool      { return true }
func (l *archivedS3CASLoglet) Close() error {
	l.closed.Store(true)
	return nil
}

func (l *archivedS3CASLoglet) Append(context.Context, replication.CommandEnvelope) (replication.Watermark, error) {
	if l.closed.Load() {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	return replication.Watermark{}, virtuallog.ErrEpochSealed
}

func (l *archivedS3CASLoglet) Seal(context.Context) (uint64, error) {
	if l.closed.Load() {
		return 0, virtuallog.ErrClosed
	}
	return l.manifest.LastIndex, nil
}

func (l *archivedS3CASLoglet) Watermark(context.Context) (replication.Watermark, error) {
	if l.closed.Load() {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	return replication.Watermark{
		PartitionID: l.partitionID,
		Epoch:       l.epoch,
		Index:       l.manifest.LastIndex,
	}, nil
}

func (l *archivedS3CASLoglet) LinearizableWatermark(context.Context) (replication.Watermark, error) {
	if l.closed.Load() {
		return replication.Watermark{}, virtuallog.ErrClosed
	}
	return replication.Watermark{}, virtuallog.ErrEpochSealed
}

func (l *archivedS3CASLoglet) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if l.closed.Load() {
		return nil, virtuallog.ErrClosed
	}

	segs := make([]s3cas.SegmentDescriptor, 0, len(l.manifest.Segments))
	for _, s := range l.manifest.Segments {
		if s.Epoch != l.epoch || s.LastIndex < fromIndex {
			continue
		}
		segs = append(segs, s)
	}
	sort.Slice(segs, func(i, j int) bool {
		return segs[i].FirstIndex < segs[j].FirstIndex
	})

	var out []virtuallog.Record
	for _, seg := range segs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := l.backend.Get(ctx, seg.Key)
		if err != nil {
			return nil, fmt.Errorf("archived s3cas: read segment %q: %w", seg.Key, err)
		}
		recs, err := decodeS3CASSegment(raw)
		if err != nil {
			return nil, fmt.Errorf("archived s3cas: decode segment %q: %w", seg.Key, err)
		}
		for _, rec := range recs {
			if rec.Watermark.Index < fromIndex {
				continue
			}
			out = append(out, rec)
			if limit > 0 && len(out) >= limit {
				return out, nil
			}
		}
	}
	return out, nil
}

func decodeS3CASSegment(raw []byte) ([]virtuallog.Record, error) {
	if len(raw) < s3casSegmentMinBytes {
		return nil, fmt.Errorf("%w: truncated (%d < %d bytes)", s3cas.ErrCorruptSegment, len(raw), s3casSegmentMinBytes)
	}
	if string(raw[0:4]) != s3casSegmentMagic {
		return nil, fmt.Errorf("%w: invalid magic", s3cas.ErrCorruptSegment)
	}
	bodyEnd := len(raw) - s3casSegmentChecksumBytes
	wantCRC := binary.BigEndian.Uint32(raw[bodyEnd:])
	gotCRC := crc32.Checksum(raw[:bodyEnd], s3casCastagnoliTable)
	if gotCRC != wantCRC {
		return nil, fmt.Errorf("%w: crc32c mismatch (got 0x%08x want 0x%08x)", s3cas.ErrCorruptSegment, gotCRC, wantCRC)
	}
	if raw[4] != s3casSegmentVersionV1 {
		return nil, fmt.Errorf("%w: unsupported version %d", s3cas.ErrCorruptSegment, raw[4])
	}

	count := int(binary.BigEndian.Uint32(raw[5:9]))
	off := s3casSegmentHeaderBytes
	records := make([]virtuallog.Record, 0, count)
	for i := 0; i < count; i++ {
		if off+4 > bodyEnd {
			return nil, fmt.Errorf("%w: truncated record %d length header", s3cas.ErrCorruptSegment, i)
		}
		recLen := int(binary.BigEndian.Uint32(raw[off : off+4]))
		off += 4
		if recLen <= 0 || off+recLen > bodyEnd {
			return nil, fmt.Errorf("%w: truncated record %d body", s3cas.ErrCorruptSegment, i)
		}
		rawEnv := make([]byte, recLen)
		copy(rawEnv, raw[off:off+recLen])
		off += recLen

		env, err := replication.DecodeEnvelope(rawEnv)
		if err != nil {
			return nil, fmt.Errorf("%w: record %d envelope: %w", s3cas.ErrCorruptSegment, i, err)
		}
		records = append(records, virtuallog.Record{
			Watermark:      env.Watermark,
			IdempotencyKey: env.IdempotencyKey,
			Payload:        env.Payload,
			RawEnvelope:    rawEnv,
		})
	}
	if off != bodyEnd {
		return nil, fmt.Errorf("%w: trailing %d bytes after %d records", s3cas.ErrCorruptSegment, bodyEnd-off, count)
	}
	return records, nil
}
