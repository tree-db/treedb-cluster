package s3cas

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

// WALGCStats summarizes WAL objects inspected and reclaimed by PruneWALBefore.
type WALGCStats struct {
	Listed     int
	Deleted    int
	Skipped    int
	BytesFreed int64
}

// PruneWALBefore paginates through all objects under <prefix>/wal/ and deletes
// ONLY immutable WAL segment objects strictly covered by durableWM:
//   - any segment from an older epoch (segEpoch < durableWM.Epoch), OR
//   - any segment in durableWM.Epoch with segLastIndex <= durableWM.Index.
//
// epoch_manifest.json, sealed_epoch_<E>.json, and any non-WAL keys are never
// deleted. Requires backend to implement both objstore.ListBackend and
// objstore.DeleteBackend, returning errors.ErrUnsupported otherwise.
func PruneWALBefore(
	ctx context.Context,
	backend objstore.Backend,
	prefix string,
	durableWM replication.Watermark,
) (WALGCStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return WALGCStats{}, err
	}
	if backend == nil {
		return WALGCStats{}, fmt.Errorf("%w: objstore backend is nil", virtuallog.ErrInvalidConfig)
	}

	cleanPrefix, err := validateCleanWALPrefix(prefix)
	if err != nil {
		return WALGCStats{}, err
	}
	if durableWM.Epoch == 0 {
		return WALGCStats{}, fmt.Errorf("%w: durable watermark epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}

	lb, okList := backend.(objstore.ListBackend)
	db, okDel := backend.(objstore.DeleteBackend)
	if !okList || !okDel {
		return WALGCStats{}, fmt.Errorf("s3cas: PruneWALBefore requires objstore.ListBackend and objstore.DeleteBackend: %w", errors.ErrUnsupported)
	}

	walPrefix := joinPrefix(cleanPrefix, walSubdirName) + "/"
	entries, err := listAllWALObjects(ctx, lb, walPrefix)
	if err != nil {
		return WALGCStats{}, err
	}

	var stats WALGCStats
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		stats.Listed++

		segEpoch, _, segLast, ok := parseWALSegmentKey(walPrefix, entry.Key)
		if !ok {
			stats.Skipped++
			continue
		}
		covered := segEpoch < durableWM.Epoch || (segEpoch == durableWM.Epoch && segLast <= durableWM.Index)
		if !covered {
			stats.Skipped++
			continue
		}

		if err := db.Delete(ctx, entry.Key); err != nil {
			return stats, fmt.Errorf("s3cas: delete wal segment %q: %w", entry.Key, err)
		}
		stats.Deleted++
		if entry.Size > 0 {
			stats.BytesFreed += entry.Size
		}
	}
	return stats, nil
}

func validateCleanWALPrefix(prefix string) (string, error) {
	trimmed := strings.Trim(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	if trimmed == "" {
		return "", fmt.Errorf("%w: prefix is empty", virtuallog.ErrInvalidConfig)
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("%w: invalid prefix %q", virtuallog.ErrInvalidConfig, prefix)
		}
	}
	return trimmed, nil
}

func listAllWALObjects(ctx context.Context, lb objstore.ListBackend, walPrefix string) ([]objstore.ObjectEntry, error) {
	var (
		all    []objstore.ObjectEntry
		cursor string
	)
	seen := make(map[string]struct{})
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		page, err := lb.List(ctx, walPrefix, cursor, 0)
		if err != nil {
			return nil, fmt.Errorf("s3cas: list wal objects under %q: %w", walPrefix, err)
		}
		all = append(all, page.Objects...)
		if !page.Truncated {
			return all, nil
		}
		if page.NextCursor == "" || page.NextCursor == cursor {
			return nil, fmt.Errorf("s3cas: wal list %q stalled on cursor %q", walPrefix, page.NextCursor)
		}
		if _, dup := seen[page.NextCursor]; dup {
			return nil, fmt.Errorf("s3cas: wal list %q encountered cursor cycle %q", walPrefix, page.NextCursor)
		}
		seen[page.NextCursor] = struct{}{}
		cursor = page.NextCursor
	}
}

// parseWALSegmentKey strictly parses keys matching:
//   - <walPrefix>e<epoch>/i<first>-<last>.wal
//   - <walPrefix>e<epoch>/i<first>-<last>-<nonceHex>.wal
//
// Rejects epoch_manifest.json, sealed_epoch_<E>.json, nested paths, non-.wal
// files, non-digit/signed tokens, zero epoch/first index, or last < first.
func parseWALSegmentKey(walPrefix, key string) (epoch, firstIdx, lastIdx uint64, ok bool) {
	if !strings.HasPrefix(key, walPrefix) {
		return 0, 0, 0, false
	}
	rel := strings.TrimPrefix(key, walPrefix)
	slash := strings.IndexByte(rel, '/')
	if slash <= 0 || strings.IndexByte(rel[slash+1:], '/') >= 0 {
		return 0, 0, 0, false
	}

	epochDir := rel[:slash]
	fileName := rel[slash+1:]
	if len(epochDir) < 2 || epochDir[0] != 'e' {
		return 0, 0, 0, false
	}
	epoch, ok = parseStrictUint64Dec(epochDir[1:])
	if !ok || epoch == 0 {
		return 0, 0, 0, false
	}

	if !strings.HasPrefix(fileName, "i") || !strings.HasSuffix(fileName, ".wal") {
		return 0, 0, 0, false
	}
	stem := fileName[1 : len(fileName)-len(".wal")]
	parts := strings.Split(stem, "-")
	if len(parts) != 2 && len(parts) != 3 {
		return 0, 0, 0, false
	}

	firstIdx, ok = parseStrictUint64Dec(parts[0])
	if !ok || firstIdx == 0 {
		return 0, 0, 0, false
	}
	lastIdx, ok = parseStrictUint64Dec(parts[1])
	if !ok || lastIdx < firstIdx {
		return 0, 0, 0, false
	}
	if len(parts) == 3 {
		if _, hexOK := parseStrictUint64Hex(parts[2]); !hexOK {
			return 0, 0, 0, false
		}
	}
	return epoch, firstIdx, lastIdx, true
}

func parseStrictUint64Dec(s string) (uint64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func parseStrictUint64Hex(s string) (uint64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isDigit := c >= '0' && c <= '9'
		isLower := c >= 'a' && c <= 'f'
		isUpper := c >= 'A' && c <= 'F'
		if !isDigit && !isLower && !isUpper {
			return 0, false
		}
	}
	v, err := strconv.ParseUint(s, 16, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}
