// Package s3cas implements the serverless / cold-tenant CAS Loglet over
// treedb.dev/objstore ConditionalBackend using immutable PutIfAbsent WAL
// segments and CAS-fenced epoch manifests under <prefix>/wal/... (GC-safe with
// objstore.GarbageCollectRemote).
package s3cas

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"path"
	"strings"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	segmentMagic               = "TDBW"
	segmentVersionV1     uint8 = 1
	segmentHeaderBytes         = 4 + 1 + 4 // magic + version + recordCount
	segmentChecksumBytes       = 4
	segmentMinBytes            = segmentHeaderBytes + segmentChecksumBytes

	walSubdirName        = "wal"
	epochManifestRelName = "wal/epoch_manifest.json"
)

var (
	// ErrCorruptSegment is returned when a WAL segment fails framing or CRC32C checks.
	ErrCorruptSegment = errors.New("s3cas: corrupt wal segment")

	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
)

// SegmentDescriptor identifies one immutable WAL segment object in object storage.
type SegmentDescriptor struct {
	Epoch       uint64 `json:"epoch"`
	FirstIndex  uint64 `json:"first_index"`
	LastIndex   uint64 `json:"last_index"`
	Key         string `json:"key"`
	SizeBytes   int64  `json:"size_bytes"`
	RecordCount int    `json:"record_count"`
}

// EpochManifest is the CAS-fenced JSON manifest stored at <prefix>/wal/epoch_manifest.json.
type EpochManifest struct {
	Version       int                 `json:"version"`
	PartitionID   string              `json:"partition_id"`
	Epoch         uint64              `json:"epoch"`
	OwnerID       string              `json:"owner_id"`
	Sealed        bool                `json:"sealed"`
	SealedIndex   uint64              `json:"sealed_index,omitempty"`
	LastIndex     uint64              `json:"last_index"`
	PrunedThrough uint64              `json:"pruned_through,omitempty"`
	Segments      []SegmentDescriptor `json:"segments"`
	// PrevSealed embeds the final sealed manifest of an unsealed predecessor
	// epoch during CAS epoch rollover so sealed_epoch_<prev>.json can self-heal
	// atomically if the claiming process crashes between PutIfMatch and PutIfAbsent.
	PrevSealed *EpochManifest `json:"prev_sealed,omitempty"`
}

func joinPrefix(prefix, rel string) string {
	p := strings.Trim(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	r := strings.Trim(strings.ReplaceAll(strings.TrimSpace(rel), "\\", "/"), "/")
	if p == "" {
		return r
	}
	if r == "" {
		return p
	}
	return path.Join(p, r)
}

// EpochManifestKey returns the canonical GC-safe object key for the s3cas WAL
// epoch manifest under prefix: <prefix>/wal/epoch_manifest.json.
func EpochManifestKey(prefix string) string {
	return joinPrefix(prefix, epochManifestRelName)
}

// SegmentKey returns the canonical GC-safe object key for an immutable WAL
// segment under <prefix>/wal/...:
//   - nonce == 0: <prefix>/wal/e<epoch:020d>/i<firstIdx:020d>-<lastIdx:020d>.wal
//   - nonce != 0: <prefix>/wal/e<epoch:020d>/i<firstIdx:020d>-<lastIdx:020d>-<nonce:016x>.wal
//
// Including a unique per-attempt nonce prevents an orphaned segment object
// left behind by a failed PutIfMatch from self-fencing a healthy owner on retry.
func SegmentKey(prefix string, epoch, firstIdx, lastIdx, nonce uint64) string {
	var rel string
	if nonce == 0 {
		rel = fmt.Sprintf("%s/e%020d/i%020d-%020d.wal", walSubdirName, epoch, firstIdx, lastIdx)
	} else {
		rel = fmt.Sprintf("%s/e%020d/i%020d-%020d-%016x.wal", walSubdirName, epoch, firstIdx, lastIdx, nonce)
	}
	return joinPrefix(prefix, rel)
}

// encodeSegment serializes ordered CommandEnvelopes into a single CRC32C-framed
// immutable WAL segment blob.
func encodeSegment(envelopes []replication.CommandEnvelope) ([]byte, [][]byte, error) {
	if len(envelopes) == 0 {
		return nil, nil, errors.New("s3cas: cannot encode empty segment")
	}
	rawEnvs := make([][]byte, len(envelopes))
	totalSize := segmentHeaderBytes + segmentChecksumBytes
	for i, env := range envelopes {
		raw, err := replication.EncodeEnvelope(env)
		if err != nil {
			return nil, nil, err
		}
		rawEnvs[i] = raw
		totalSize += 4 + len(raw)
	}

	buf := make([]byte, totalSize)
	copy(buf[0:4], segmentMagic)
	buf[4] = segmentVersionV1
	binary.BigEndian.PutUint32(buf[5:9], uint32(len(rawEnvs)))

	off := segmentHeaderBytes
	for _, raw := range rawEnvs {
		binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(raw)))
		off += 4
		off += copy(buf[off:], raw)
	}
	sum := crc32.Checksum(buf[:off], castagnoliTable)
	binary.BigEndian.PutUint32(buf[off:off+4], sum)
	return buf, rawEnvs, nil
}

// decodeSegment verifies framing and Castagnoli CRC32C and decodes all
// virtuallog.Records stored inside raw.
func decodeSegment(raw []byte) ([]virtuallog.Record, error) {
	if len(raw) < segmentMinBytes {
		return nil, fmt.Errorf("%w: truncated (%d < %d bytes)", ErrCorruptSegment, len(raw), segmentMinBytes)
	}
	if string(raw[0:4]) != segmentMagic {
		return nil, fmt.Errorf("%w: invalid magic", ErrCorruptSegment)
	}
	bodyEnd := len(raw) - segmentChecksumBytes
	wantCRC := binary.BigEndian.Uint32(raw[bodyEnd:])
	gotCRC := crc32.Checksum(raw[:bodyEnd], castagnoliTable)
	if gotCRC != wantCRC {
		return nil, fmt.Errorf("%w: crc32c mismatch (got 0x%08x want 0x%08x)", ErrCorruptSegment, gotCRC, wantCRC)
	}
	if raw[4] != segmentVersionV1 {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptSegment, raw[4])
	}

	count := int(binary.BigEndian.Uint32(raw[5:9]))
	off := segmentHeaderBytes
	records := make([]virtuallog.Record, 0, count)
	for i := 0; i < count; i++ {
		if off+4 > bodyEnd {
			return nil, fmt.Errorf("%w: truncated record %d length header", ErrCorruptSegment, i)
		}
		recLen := int(binary.BigEndian.Uint32(raw[off : off+4]))
		off += 4
		if recLen <= 0 || off+recLen > bodyEnd {
			return nil, fmt.Errorf("%w: truncated record %d body", ErrCorruptSegment, i)
		}
		rawEnv := make([]byte, recLen)
		copy(rawEnv, raw[off:off+recLen])
		off += recLen

		env, err := replication.DecodeEnvelope(rawEnv)
		if err != nil {
			return nil, fmt.Errorf("%w: record %d envelope: %w", ErrCorruptSegment, i, err)
		}
		records = append(records, virtuallog.Record{
			Watermark:      env.Watermark,
			IdempotencyKey: env.IdempotencyKey,
			Payload:        env.Payload,
			RawEnvelope:    rawEnv,
		})
	}
	if off != bodyEnd {
		return nil, fmt.Errorf("%w: trailing %d bytes after %d records", ErrCorruptSegment, bodyEnd-off, count)
	}
	return records, nil
}

// mergeEncodedSegments validates framing and Castagnoli CRC32C of each raw WAL
// segment and splices their raw record frames into a single valid immutable WAL
// segment blob without decoding or re-encoding individual envelopes.
func mergeEncodedSegments(rawSegs [][]byte) ([]byte, int, error) {
	if len(rawSegs) == 0 {
		return nil, 0, errors.New("s3cas: cannot merge zero segments")
	}
	totalRecords := 0
	totalBodyBytes := 0
	for sIdx, raw := range rawSegs {
		if len(raw) < segmentMinBytes {
			return nil, 0, fmt.Errorf("%w: segment %d truncated (%d < %d bytes)", ErrCorruptSegment, sIdx, len(raw), segmentMinBytes)
		}
		if string(raw[0:4]) != segmentMagic {
			return nil, 0, fmt.Errorf("%w: segment %d invalid magic", ErrCorruptSegment, sIdx)
		}
		bodyEnd := len(raw) - segmentChecksumBytes
		wantCRC := binary.BigEndian.Uint32(raw[bodyEnd:])
		gotCRC := crc32.Checksum(raw[:bodyEnd], castagnoliTable)
		if gotCRC != wantCRC {
			return nil, 0, fmt.Errorf("%w: segment %d crc32c mismatch (got 0x%08x want 0x%08x)", ErrCorruptSegment, sIdx, gotCRC, wantCRC)
		}
		if raw[4] != segmentVersionV1 {
			return nil, 0, fmt.Errorf("%w: segment %d unsupported version %d", ErrCorruptSegment, sIdx, raw[4])
		}
		count := int(binary.BigEndian.Uint32(raw[5:9]))
		off := segmentHeaderBytes
		for i := 0; i < count; i++ {
			if off+4 > bodyEnd {
				return nil, 0, fmt.Errorf("%w: segment %d truncated record %d length header", ErrCorruptSegment, sIdx, i)
			}
			recLen := int(binary.BigEndian.Uint32(raw[off : off+4]))
			off += 4
			if recLen <= 0 || off+recLen > bodyEnd {
				return nil, 0, fmt.Errorf("%w: segment %d truncated record %d body", ErrCorruptSegment, sIdx, i)
			}
			off += recLen
		}
		if off != bodyEnd {
			return nil, 0, fmt.Errorf("%w: segment %d trailing %d bytes after %d records", ErrCorruptSegment, sIdx, bodyEnd-off, count)
		}
		totalRecords += count
		totalBodyBytes += bodyEnd - segmentHeaderBytes
	}

	buf := make([]byte, segmentHeaderBytes+totalBodyBytes+segmentChecksumBytes)
	copy(buf[0:4], segmentMagic)
	buf[4] = segmentVersionV1
	binary.BigEndian.PutUint32(buf[5:9], uint32(totalRecords))

	off := segmentHeaderBytes
	for _, raw := range rawSegs {
		bodyEnd := len(raw) - segmentChecksumBytes
		off += copy(buf[off:], raw[segmentHeaderBytes:bodyEnd])
	}
	sum := crc32.Checksum(buf[:off], castagnoliTable)
	binary.BigEndian.PutUint32(buf[off:off+4], sum)
	return buf, totalRecords, nil
}
