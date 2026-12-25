package virtuallog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/objstore"
	"treedb.dev/replication"
)

const (
	rangeObjMetaSchemaVersion   = 1
	rangeObjMetaFileName        = "range_meta.json"
	defaultRangeTargetChunkSize = 256 << 10 // 256 KiB target content-defined chunk
	minRangeChunkFloorBytes     = 1 << 10   // 1 KiB minimum floor
	maxRangeChunkCapBytes       = 8 << 20   // 8 MiB hard single-chunk cap
	defaultStageUploadWorkers   = 4
	defaultHydrateConcurrency   = 8
	defaultObjStoreMaxRetries   = 3
	defaultObjStoreRetryBase    = 25 * time.Millisecond
	maxObjStoreRetryDelay       = 2 * time.Second
	rangeSnapTagRecordByte      = uint8(1)
	rangeSnapTagTrailerByte     = uint8(2)
	rangeSnapTrailerTotalBytes  = 17
	maxRangeObjIDBytes          = 256
	maxRangeManifestJSONBytes   = 4 << 20  // 4 MiB pointer manifest cap
	maxRangeMetaJSONBytes       = 64 << 20 // 64 MiB range_meta.json cap
	maxRangeSnapHeaderBytes     = rangeSnapFixedHeaderBytes + replication.MaxPartitionIDBytes + 2*maxRangeSnapKeyBytes + 4
	maxHydrateChunks            = 1 << 20  // 1,048,576 chunks cap
	maxHydrateChunkBytes        = 64 << 20 // 64 MiB single-chunk cap
	defaultPooledRangeChunkCap  = defaultRangeTargetChunkSize
	maxPooledRangeChunkCap      = 1 << 20 // 1 MiB cap on pooled chunk buffers
)

var (
	errShortChunkBody    = errors.New("short chunk body")
	errOversizeChunkBody = errors.New("oversize chunk body")

	rangeChunkBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, defaultPooledRangeChunkCap)
			return &b
		},
	}
)

func getRangeChunkBuf(size int) ([]byte, *[]byte) {
	if size <= 0 {
		return nil, nil
	}
	if size > maxPooledRangeChunkCap {
		return make([]byte, size), nil
	}
	bp := rangeChunkBufPool.Get().(*[]byte)
	if cap(*bp) < size {
		allocCap := size
		if allocCap < defaultPooledRangeChunkCap {
			allocCap = defaultPooledRangeChunkCap
		}
		*bp = make([]byte, size, allocCap)
		return *bp, bp
	}
	return (*bp)[:size], bp
}

func putRangeChunkBuf(bp *[]byte) {
	if bp == nil || cap(*bp) > maxPooledRangeChunkCap {
		return
	}
	*bp = (*bp)[:0]
	rangeChunkBufPool.Put(bp)
}

func resolveHTTPBackendObjectURL(baseURL, key string) (string, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return "", errors.New("objstore: HTTPBackend BaseURL is empty")
	}
	trimmed := strings.TrimPrefix(strings.TrimSpace(strings.ReplaceAll(key, "\\", "/")), "/")
	if trimmed == "" {
		return "", errors.New("objstore: empty object key")
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("objstore: invalid object key %q", key)
	}
	parts := strings.Split(cleaned, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return base + "/" + strings.Join(parts, "/"), nil
}

func httpBackendReadClient(hb *objstore.HTTPBackend) *http.Client {
	base := http.DefaultClient
	if hb != nil && hb.Client != nil {
		base = hb.Client
	}
	if hb == nil || len(hb.Headers) == 0 || strings.TrimSpace(hb.BaseURL) == "" {
		return base
	}
	baseParsed, err := url.Parse(strings.TrimSpace(hb.BaseURL))
	if err != nil || baseParsed.Scheme == "" || baseParsed.Host == "" {
		return base
	}
	cloned := *base
	prevCheck := cloned.CheckRedirect
	cloned.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if req != nil && req.URL != nil {
			if !strings.EqualFold(req.URL.Scheme, baseParsed.Scheme) || !strings.EqualFold(req.URL.Host, baseParsed.Host) {
				return fmt.Errorf("objstore: refused cross-origin redirect to %s://%s", req.URL.Scheme, req.URL.Host)
			}
		}
		if prevCheck != nil {
			return prevCheck(req, via)
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}
	return &cloned
}

// readExactChunkBody fills dst completely from r without allocating via
// io.ReadAll, returning errShortChunkBody on premature clean EOF,
// errOversizeChunkBody if extra bytes remain past len(dst), or any underlying
// non-EOF transport error verbatim for transient retry handling.
func readExactChunkBody(r io.Reader, dst []byte) (int, error) {
	read := 0
	for read < len(dst) {
		n, err := r.Read(dst[read:])
		read += n
		if err != nil {
			if err == io.EOF {
				if read == len(dst) {
					break
				}
				return read, errShortChunkBody
			}
			return read, err
		}
	}
	var extra [1]byte
	for {
		n, err := r.Read(extra[:])
		if n > 0 {
			return read, errOversizeChunkBody
		}
		if err == io.EOF {
			return read, nil
		}
		if err != nil {
			return read, err
		}
	}
}

func fetchHTTPChunkExact(ctx context.Context, hb *objstore.HTTPBackend, fullKey string, dst []byte) error {
	u, err := resolveHTTPBackendObjectURL(hb.BaseURL, fullKey)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	for k, v := range hb.Headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := httpBackendReadClient(hb).Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("%w: %s", objstore.ErrNotFound, fullKey)
	}
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("objstore: GET %q failed with status %d", fullKey, resp.StatusCode)
	}
	if resp.ContentLength >= 0 && resp.ContentLength != int64(len(dst)) {
		return fmt.Errorf("%w: object %q length %d != %d",
			replication.ErrCorruptEnvelope, fullKey, resp.ContentLength, len(dst))
	}
	n, rerr := readExactChunkBody(resp.Body, dst)
	if rerr != nil {
		if errors.Is(rerr, errShortChunkBody) {
			return fmt.Errorf("%w: object %q length %d != %d",
				replication.ErrCorruptEnvelope, fullKey, n, len(dst))
		}
		if errors.Is(rerr, errOversizeChunkBody) {
			return fmt.Errorf("%w: object %q length > %d",
				replication.ErrCorruptEnvelope, fullKey, len(dst))
		}
		return rerr
	}
	return nil
}

type getIntoBackend interface {
	GetInto(ctx context.Context, key string, dst []byte) error
}

// fetchRangeObjectInto downloads fullKey directly into pre-sized dst without
// io.ReadAll heap churn when backed by *objstore.HTTPBackend or GetInto.
func fetchRangeObjectInto(ctx context.Context, backend objstore.Backend, fullKey string, dst []byte) error {
	if hb, ok := backend.(*objstore.HTTPBackend); ok && hb != nil && strings.TrimSpace(hb.BaseURL) != "" {
		return fetchHTTPChunkExact(ctx, hb, fullKey, dst)
	}
	if gib, ok := backend.(getIntoBackend); ok {
		return gib.GetInto(ctx, fullKey, dst)
	}
	raw, err := backend.Get(ctx, fullKey)
	if err != nil {
		return err
	}
	if len(raw) != len(dst) {
		return fmt.Errorf("%w: object %q length %d != %d",
			replication.ErrCorruptEnvelope, fullKey, len(raw), len(dst))
	}
	copy(dst, raw)
	return nil
}

// RangeChunkRef describes one immutable content-addressed range snapshot chunk
// stored under <prefix>/objects/<sha256>.
type RangeChunkRef struct {
	ObjectKey string `json:"object_key"`
	SHA256    string `json:"sha256"`
	CRC32C    uint32 `json:"crc32c"`
	Bytes     int64  `json:"bytes"`
	Offset    int64  `json:"offset"`
}

// RangeSnapshotMetadata is persisted as immutable JSON at
// <prefix>/ranges/<RangeID>/snapshots/<SnapshotID>/range_meta.json and
// cryptographically authenticated by objstore.SnapshotManifest.MetaSHA256.
type RangeSnapshotMetadata struct {
	SchemaVersion    int                   `json:"schema_version"`
	RangeID          string                `json:"range_id"`
	PartitionID      string                `json:"partition_id"`
	RangeEpoch       uint64                `json:"range_epoch"`
	Watermark        replication.Watermark `json:"watermark"`
	StartKey         []byte                `json:"start_key,omitempty"`
	EndKey           []byte                `json:"end_key,omitempty"`
	UseSystemRangeNS bool                  `json:"use_system_range_ns"`
	HeaderBytes      []byte                `json:"header_bytes"`
	TrailerBytes     []byte                `json:"trailer_bytes"`
	StreamCRC32C     uint32                `json:"stream_crc32c"`
	TotalStreamBytes uint64                `json:"total_stream_bytes"`
	Chunks           []RangeChunkRef       `json:"chunks,omitempty"`
}

// StageRangeSnapshotOptions configures off-leader content-addressed range
// snapshot staging to an S3/R2-compatible conditional object store.
type StageRangeSnapshotOptions struct {
	// RangeID optionally overrides the <RangeID> directory segment under
	// <prefix>/ranges/<RangeID>/manifest.json (defaults to h.PartitionID()).
	RangeID string
	// ExpectedETag optionally supplies an explicit CAS fencing ETag for
	// objstore.PublishManifestConditional. Passing a pointer to "" fences
	// initial creation via If-None-Match: *; passing nil auto-reads the current
	// pointer manifest ETag (and dedup inventory) before staging.
	ExpectedETag *string
	// PriorMetadata optionally supplies the previously staged metadata for
	// zero-GET chunk deduplication across consecutive incremental checkpoints.
	PriorMetadata *RangeSnapshotMetadata
	// TargetChunkBytes sets the target record-aligned CDC chunk size (default 256 KiB).
	TargetChunkBytes int
	// MinChunkBytes sets the minimum chunk size before CDC cutpoints activate.
	MinChunkBytes int
	// MaxChunkBytes sets the hard upper bound for a single chunk.
	MaxChunkBytes int
	// UploadConcurrency bounds parallel PutIfAbsent chunk uploads (default 4).
	UploadConcurrency int
	// MaxUploadBytesPerSec optionally rate-paces chunk uploads (0 = unlimited).
	MaxUploadBytesPerSec int64
	// World optionally supplies a go-dst-kit simulation World.
	World *dst.World
}

// StageRangeSnapshotStats summarizes chunking, deduplication, and upload counts
// for a single StageRangeSnapshotObjStore run.
type StageRangeSnapshotStats struct {
	TotalChunks              int
	ChunksUploaded           int
	ChunksReused             int
	ChunksDeduplicatedRemote int
	TotalStreamBytes         uint64
	BytesUploaded            int64
	BytesReused              int64
	RangeStats               replication.RangeSnapshotStats
}

// StageRangeSnapshotResult is returned by PartitionHost.StageRangeSnapshotObjStore.
type StageRangeSnapshotResult struct {
	Manifest *objstore.SnapshotManifest
	Metadata *RangeSnapshotMetadata
	ETag     string
	Stats    StageRangeSnapshotStats
}

// HydrateRangeOptions configures parallel verified range hydration from an
// S3/R2-compatible object store.
type HydrateRangeOptions struct {
	RangeID              string
	ExpectedRangeEpoch   uint64
	MinWatermark         replication.Watermark
	MaxEpoch             uint64
	SafekeeperFirstIndex uint64
	HydrateConcurrency   int
	MaxRetries           int
	RetryBaseDelay       time.Duration
	World                *dst.World
}

// HydrateRangeResult summarizes a completed HydrateRangeFromObjStore install.
type HydrateRangeResult struct {
	Manifest        *objstore.SnapshotManifest
	Metadata        *RangeSnapshotMetadata
	Stats           replication.RangeSnapshotStats
	ChunksFetched   int
	BytesDownloaded int64
}

// RangeObjStorePrefix returns the canonical per-range object-store prefix
// (<prefix>/ranges/<rangeID>) used for range manifests and versioned snapshots.
func RangeObjStorePrefix(prefix, rangeID string) (string, error) {
	cleanPrefix, err := normalizeRangeObjPrefix(prefix)
	if err != nil {
		return "", err
	}
	cleanID, err := validateRangeObjID(rangeID)
	if err != nil {
		return "", err
	}
	if cleanPrefix == "" {
		return path.Join("ranges", cleanID), nil
	}
	return path.Join(cleanPrefix, "ranges", cleanID), nil
}

// RangeManifestKey returns the canonical pointer manifest key
// (<prefix>/ranges/<rangeID>/manifest.json).
func RangeManifestKey(prefix, rangeID string) (string, error) {
	rangePrefix, err := RangeObjStorePrefix(prefix, rangeID)
	if err != nil {
		return "", err
	}
	return path.Join(rangePrefix, objstore.DefaultManifestFileName), nil
}

// RangeChunkObjectKey returns the canonical content-addressed immutable chunk
// key (<prefix>/objects/<sha256>), which is 100% compatible with
// objstore.GarbageCollectRemote and isolated from <prefix>/wal/....
func RangeChunkObjectKey(prefix, sha256Hex string) (string, error) {
	cleanPrefix, err := normalizeRangeObjPrefix(prefix)
	if err != nil {
		return "", err
	}
	normHash := strings.ToLower(strings.TrimSpace(sha256Hex))
	if !isValidSHA256HexLower(normHash) {
		return "", fmt.Errorf("%w: invalid chunk sha256 %q", ErrInvalidConfig, sha256Hex)
	}
	if cleanPrefix == "" {
		return path.Join("objects", normHash), nil
	}
	return path.Join(cleanPrefix, "objects", normHash), nil
}

func normalizeRangeObjPrefix(prefix string) (string, error) {
	raw := strings.TrimSpace(strings.ReplaceAll(prefix, "\\", "/"))
	trimmed := strings.Trim(raw, "/")
	if trimmed == "" {
		return "", nil
	}
	if !utf8.ValidString(trimmed) {
		return "", fmt.Errorf("%w: objstore prefix is not valid UTF-8", ErrInvalidConfig)
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("%w: invalid objstore prefix %q", ErrInvalidConfig, prefix)
		}
		for i := 0; i < len(seg); i++ {
			if seg[i] < 0x20 || seg[i] == 0x7f {
				return "", fmt.Errorf("%w: objstore prefix contains control characters", ErrInvalidConfig)
			}
		}
	}
	return trimmed, nil
}

func validateRangeObjID(rangeID string) (string, error) {
	if rangeID == "" || strings.TrimSpace(rangeID) != rangeID {
		return "", fmt.Errorf("%w: invalid range_id %q", ErrInvalidConfig, rangeID)
	}
	if len(rangeID) > maxRangeObjIDBytes || !utf8.ValidString(rangeID) {
		return "", fmt.Errorf("%w: invalid range_id %q", ErrInvalidConfig, rangeID)
	}
	if rangeID == "." || rangeID == ".." || strings.Contains(rangeID, "..") || strings.ContainsAny(rangeID, "/\\") {
		return "", fmt.Errorf("%w: unsafe range_id %q", ErrInvalidConfig, rangeID)
	}
	for i := 0; i < len(rangeID); i++ {
		if rangeID[i] < 0x20 || rangeID[i] == 0x7f {
			return "", fmt.Errorf("%w: range_id contains control characters", ErrInvalidConfig)
		}
	}
	return rangeID, nil
}

func isValidSHA256HexLower(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func joinRangeObjKey(prefix, rel string) string {
	if prefix == "" {
		return rel
	}
	return path.Join(prefix, rel)
}

func sha256HexOf(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// FetchRangeSnapshotManifest reads and cryptographically verifies the live
// pointer manifest (<prefix>/ranges/<rangeID>/manifest.json) and its SHA-256
// pinned RangeSnapshotMetadata (<rangePrefix>/<manifest.MetaFile>).
func FetchRangeSnapshotManifest(
	ctx context.Context,
	backend objstore.Backend,
	prefix string,
	rangeID string,
) (*objstore.SnapshotManifest, *RangeSnapshotMetadata, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, "", err
	}
	if backend == nil {
		return nil, nil, "", fmt.Errorf("%w: objstore backend is nil", ErrInvalidConfig)
	}
	rangePrefix, err := RangeObjStorePrefix(prefix, rangeID)
	if err != nil {
		return nil, nil, "", err
	}
	manifestKey := path.Join(rangePrefix, objstore.DefaultManifestFileName)

	var (
		raw  []byte
		etag string
	)
	if gwe, ok := backend.(objstore.GetWithETagBackend); ok {
		raw, etag, err = gwe.GetWithETag(ctx, manifestKey)
	} else {
		raw, err = backend.Get(ctx, manifestKey)
	}
	if err != nil {
		return nil, nil, "", err
	}
	if len(raw) == 0 || len(raw) > maxRangeManifestJSONBytes {
		return nil, nil, "", fmt.Errorf("%w: range manifest %q size %d exceeds limit %d",
			replication.ErrCorruptEnvelope, manifestKey, len(raw), maxRangeManifestJSONBytes)
	}
	var manifest objstore.SnapshotManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, nil, "", fmt.Errorf("%w: decode range manifest %q: %v", replication.ErrCorruptEnvelope, manifestKey, err)
	}
	if manifest.SchemaVersion != objstore.SnapshotManifestSchemaVersion || manifest.SnapshotID == "" || manifest.MetaFile == "" {
		return nil, nil, "", fmt.Errorf("%w: invalid range manifest %q", replication.ErrCorruptEnvelope, manifestKey)
	}
	if manifest.MetaBytes <= 0 || manifest.MetaBytes > maxRangeMetaJSONBytes || !isValidSHA256HexLower(strings.ToLower(manifest.MetaSHA256)) {
		return nil, nil, "", fmt.Errorf("%w: invalid range manifest metadata digest or size (%d) in %q", replication.ErrCorruptEnvelope, manifest.MetaBytes, manifestKey)
	}
	metaRel := strings.TrimSpace(strings.ReplaceAll(manifest.MetaFile, "\\", "/"))
	if metaRel == "" || strings.HasPrefix(metaRel, "/") || strings.Contains(metaRel, "..") {
		return nil, nil, "", fmt.Errorf("%w: unsafe range manifest meta_file %q", replication.ErrCorruptEnvelope, manifest.MetaFile)
	}
	metaKey := path.Join(rangePrefix, metaRel)
	var metaRaw []byte
	if manifest.MetaBytes <= maxPooledRangeChunkCap {
		metaRaw = make([]byte, manifest.MetaBytes)
		if err := fetchRangeObjectInto(ctx, backend, metaKey, metaRaw); err != nil {
			return nil, nil, "", err
		}
	} else {
		metaRaw, err = backend.Get(ctx, metaKey)
		if err != nil {
			return nil, nil, "", err
		}
		if int64(len(metaRaw)) != manifest.MetaBytes {
			return nil, nil, "", fmt.Errorf("%w: range metadata %q length %d != manifest %d",
				replication.ErrCorruptEnvelope, metaKey, len(metaRaw), manifest.MetaBytes)
		}
	}
	if gotSHA := sha256HexOf(metaRaw); !strings.EqualFold(gotSHA, manifest.MetaSHA256) {
		return nil, nil, "", fmt.Errorf("%w: range metadata %q sha256 %s != manifest %s",
			replication.ErrCorruptEnvelope, metaKey, gotSHA, manifest.MetaSHA256)
	}
	var meta RangeSnapshotMetadata
	if err := json.Unmarshal(metaRaw, &meta); err != nil {
		return nil, nil, "", fmt.Errorf("%w: decode range metadata %q: %v", replication.ErrCorruptEnvelope, metaKey, err)
	}
	if meta.SchemaVersion != rangeObjMetaSchemaVersion {
		return nil, nil, "", fmt.Errorf("%w: unsupported range metadata schema_version %d",
			replication.ErrCorruptEnvelope, meta.SchemaVersion)
	}
	return &manifest, &meta, strings.TrimSpace(etag), nil
}

// StageRangeSnapshotObjStore captures a consistent point-in-time COW snapshot
// of this RangeBounds-enabled PartitionHost (acquiring the DB read cut in <1ms
// strictly outside PartitionHost.applyMu, opMu, and dbMu), splits records into
// content-defined SHA-256 chunks under <prefix>/objects/<sha256> via
// PutIfAbsent with prior-manifest deduplication, and atomically publishes
// <prefix>/ranges/<RangeID>/manifest.json via objstore.PublishManifestConditional
// (mapping HTTP 412 / objstore.ErrPreconditionFailed to virtuallog.ErrFenced).
func (h *PartitionHost) StageRangeSnapshotObjStore(
	ctx context.Context,
	backend objstore.Backend,
	prefix string,
	opts StageRangeSnapshotOptions,
) (*StageRangeSnapshotResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !h.rangeBoundsEnabled {
		return nil, fmt.Errorf("%w: %w: StageRangeSnapshotObjStore requires RangeBounds-enabled PartitionHost", ErrInvalidConfig, errors.ErrUnsupported)
	}
	if backend == nil {
		return nil, fmt.Errorf("%w: objstore backend is nil", ErrInvalidConfig)
	}
	condBackend, ok := backend.(objstore.ConditionalBackend)
	if !ok {
		return nil, fmt.Errorf("%w: %w: StageRangeSnapshotObjStore requires objstore.ConditionalBackend", ErrInvalidConfig, errors.ErrUnsupported)
	}

	cleanPrefix, err := normalizeRangeObjPrefix(prefix)
	if err != nil {
		return nil, err
	}
	rangeID := strings.TrimSpace(opts.RangeID)
	if rangeID == "" {
		rangeID = h.partitionID
	}
	rangePrefix, err := RangeObjStorePrefix(cleanPrefix, rangeID)
	if err != nil {
		return nil, err
	}

	world := opts.World
	if world == nil {
		world = h.world
	}
	world = dst.Or(world)

	targetChunk := opts.TargetChunkBytes
	if targetChunk <= 0 {
		targetChunk = defaultRangeTargetChunkSize
	}
	if targetChunk > maxRangeChunkCapBytes {
		targetChunk = maxRangeChunkCapBytes
	}
	minChunk := opts.MinChunkBytes
	if minChunk <= 0 {
		minChunk = targetChunk / 4
	}
	if minChunk < minRangeChunkFloorBytes {
		minChunk = minRangeChunkFloorBytes
	}
	if minChunk > targetChunk {
		minChunk = targetChunk
	}
	maxChunk := opts.MaxChunkBytes
	if maxChunk <= 0 {
		maxChunk = targetChunk * 4
	}
	if maxChunk < targetChunk {
		maxChunk = targetChunk
	}
	if maxChunk > maxRangeChunkCapBytes {
		maxChunk = maxRangeChunkCapBytes
	}
	uploadWorkers := opts.UploadConcurrency
	if uploadWorkers <= 0 {
		uploadWorkers = defaultStageUploadWorkers
	}

	// Build prior dedup inventory and resolve ExpectedETag outside host locks.
	var (
		expectedETag string
		prevManifest *objstore.SnapshotManifest
		prevMeta     *RangeSnapshotMetadata
	)
	if opts.ExpectedETag != nil {
		expectedETag = strings.TrimSpace(*opts.ExpectedETag)
		prevMeta = opts.PriorMetadata
		if prevMeta == nil && expectedETag != "" {
			if pm, pmeta, _, ferr := FetchRangeSnapshotManifest(ctx, backend, cleanPrefix, rangeID); ferr == nil {
				prevManifest = pm
				prevMeta = pmeta
			}
		}
	} else {
		pm, pmeta, curETag, ferr := FetchRangeSnapshotManifest(ctx, backend, cleanPrefix, rangeID)
		if ferr != nil {
			if !errors.Is(ferr, objstore.ErrNotFound) {
				return nil, fmt.Errorf("virtuallog: read existing range manifest for %q: %w", rangeID, ferr)
			}
			expectedETag = ""
		} else {
			prevManifest = pm
			prevMeta = pmeta
			expectedETag = curETag
		}
	}
	if opts.PriorMetadata != nil {
		prevMeta = opts.PriorMetadata
	}

	knownSHAs := make(map[string]struct{})
	if prevMeta != nil {
		for _, ch := range prevMeta.Chunks {
			hLower := strings.ToLower(strings.TrimSpace(ch.SHA256))
			if isValidSHA256HexLower(hLower) {
				knownSHAs[hLower] = struct{}{}
			}
		}
	}

	// Capture starting structural RangeEpoch and check monotonicity against prior manifest.
	startRangeEpoch := h.RangeEpoch()
	curWM, err := h.Watermark()
	if err != nil {
		return nil, err
	}
	if curWM.Index == 0 {
		return nil, fmt.Errorf("%w: cannot stage empty range %q with index 0", replication.ErrInvalidWatermark, h.partitionID)
	}
	if prevManifest != nil {
		if curWM.Epoch < prevManifest.ConsensusEpoch ||
			(curWM.Epoch == prevManifest.ConsensusEpoch && curWM.Index < prevManifest.ConsensusIndex) {
			return nil, fmt.Errorf("%w: local watermark (e=%d,i=%d) lags staged manifest (e=%d,i=%d)",
				ErrFenced, curWM.Epoch, curWM.Index, prevManifest.ConsensusEpoch, prevManifest.ConsensusIndex)
		}
	}
	if prevMeta != nil && startRangeEpoch > 0 && prevMeta.RangeEpoch > 0 && startRangeEpoch < prevMeta.RangeEpoch {
		return nil, fmt.Errorf("%w: local range_epoch %d < staged range_epoch %d",
			ErrFenced, startRangeEpoch, prevMeta.RangeEpoch)
	}

	// Launch bounded async upload worker pool (strictly outside host locks).
	uploadCtx, uploadCancel := dst.WithCancel(world, ctx)
	defer uploadCancel()

	pool := newRangeChunkUploadPool(uploadCtx, uploadCancel, world, condBackend, cleanPrefix, uploadWorkers, opts.MaxUploadBytesPerSec, knownSHAs)

	chunker := newRangeStreamChunker(minChunk, targetChunk, maxChunk, func(chunk []byte, offset int64) error {
		return pool.Submit(chunk, offset)
	})

	// ExportRangeToWriter acquires the COW snapshot in <1ms and streams with
	// zero PartitionHost locks held (applyMu, opMu, dbMu all released). If a
	// concurrent foreground write advances the watermark in the microsecond
	// window before ExportRangeSnapshotCutStream captures its COW snapshot
	// (0 bytes written to chunker), retry cleanly without holding any host lock.
	var (
		rangeStats replication.RangeSnapshotStats
		exportErr  error
	)
	for attempt := 0; attempt < 64; attempt++ {
		rangeStats, exportErr = h.ExportRangeToWriter(uploadCtx, chunker)
		if exportErr == nil {
			break
		}
		if !errors.Is(exportErr, replication.ErrWatermarkMismatch) ||
			chunker.state != chunkStateHeaderFixed || len(chunker.buf) != 0 {
			break
		}
		if attempt >= 4 {
			if serr := sleepWithWorld(uploadCtx, world, 100*time.Microsecond); serr != nil {
				exportErr = serr
				break
			}
		}
	}
	poolErr := pool.CloseAndWait()
	if exportErr != nil {
		return nil, exportErr
	}
	if poolErr != nil {
		return nil, poolErr
	}
	if err := chunker.Finish(); err != nil {
		return nil, err
	}

	// Re-verify structural RangeEpoch did not advance during background export.
	if endRangeEpoch := h.RangeEpoch(); startRangeEpoch > 0 && endRangeEpoch != startRangeEpoch {
		return nil, fmt.Errorf("%w: range_epoch changed during staging (%d -> %d)", ErrFenced, startRangeEpoch, endRangeEpoch)
	}

	h.dbMu.RLock()
	useSysNS := h.applier != nil && h.applier.UsesSystemRangeNamespace()
	h.dbMu.RUnlock()

	chunks := pool.Chunks()
	meta := &RangeSnapshotMetadata{
		SchemaVersion:    rangeObjMetaSchemaVersion,
		RangeID:          rangeID,
		PartitionID:      h.partitionID,
		RangeEpoch:       startRangeEpoch,
		Watermark:        rangeStats.Watermark,
		StartKey:         append([]byte(nil), rangeStats.Bounds.StartKey...),
		EndKey:           append([]byte(nil), rangeStats.Bounds.EndKey...),
		UseSystemRangeNS: useSysNS,
		HeaderBytes:      chunker.headerBytes,
		TrailerBytes:     chunker.trailerBytes,
		StreamCRC32C:     rangeStats.StreamCRC32C,
		TotalStreamBytes: rangeStats.TotalBytes,
		Chunks:           chunks,
	}

	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return nil, fmt.Errorf("virtuallog: marshal range snapshot metadata: %w", err)
	}
	metaSHA := sha256HexOf(metaJSON)
	snapID := fmt.Sprintf("rsnap-e%06d-i%012d-re%06d-%s",
		rangeStats.Watermark.Epoch, rangeStats.Watermark.Index, startRangeEpoch, metaSHA[:12])
	metaRelPath := path.Join("snapshots", snapID, rangeObjMetaFileName)
	metaFullKey := path.Join(rangePrefix, metaRelPath)

	if _, err := condBackend.PutIfAbsent(ctx, metaFullKey, metaJSON, "application/json"); err != nil {
		if !errors.Is(err, objstore.ErrPreconditionFailed) {
			return nil, fmt.Errorf("virtuallog: upload range metadata %q: %w", metaFullKey, err)
		}
		existing, gerr := backend.Get(ctx, metaFullKey)
		if gerr != nil {
			return nil, fmt.Errorf("virtuallog: verify existing range metadata %q: %w", metaFullKey, gerr)
		}
		if !bytes.Equal(existing, metaJSON) {
			return nil, fmt.Errorf("%w: range metadata %q already exists with different content", ErrFenced, metaFullKey)
		}
	}

	manifest := &objstore.SnapshotManifest{
		SchemaVersion:  objstore.SnapshotManifestSchemaVersion,
		SnapshotID:     snapID,
		CreatedAtUTC:   world.Now().UTC().Format(time.RFC3339Nano),
		MetaFile:       metaRelPath,
		MetaSHA256:     metaSHA,
		MetaBytes:      int64(len(metaJSON)),
		BlockSize:      int64(targetChunk),
		PartitionID:    h.partitionID,
		ConsensusEpoch: rangeStats.Watermark.Epoch,
		ConsensusTerm:  rangeStats.Watermark.Term,
		ConsensusIndex: rangeStats.Watermark.Index,
	}

	newETag, err := objstore.PublishManifestConditional(ctx, condBackend, rangePrefix, manifest, expectedETag)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			return nil, fmt.Errorf("%w: %w", ErrFenced, err)
		}
		return nil, fmt.Errorf("virtuallog: publish range manifest %q: %w", rangePrefix, err)
	}

	stats := pool.Stats()
	stats.TotalChunks = len(chunks)
	stats.TotalStreamBytes = rangeStats.TotalBytes
	stats.RangeStats = rangeStats

	return &StageRangeSnapshotResult{
		Manifest: manifest,
		Metadata: meta,
		ETag:     strings.TrimSpace(newETag),
		Stats:    stats,
	}, nil
}

// HydrateRangeFromObjStore downloads content-addressed range chunks in parallel
// (default 8 workers), cryptographically verifies every chunk's SHA-256 and
// CRC32C as well as manifest PartitionID/Bounds/RangeEpoch/Watermark BEFORE
// mutating SharedDB, and installs the verified range snapshot via
// PartitionHost.InstallRangeFromReader.
func (h *PartitionHost) HydrateRangeFromObjStore(
	ctx context.Context,
	backend objstore.Backend,
	prefix string,
	opts HydrateRangeOptions,
) (*HydrateRangeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !h.rangeBoundsEnabled {
		return nil, fmt.Errorf("%w: %w: HydrateRangeFromObjStore requires RangeBounds-enabled PartitionHost", ErrInvalidConfig, errors.ErrUnsupported)
	}
	if backend == nil {
		return nil, fmt.Errorf("%w: objstore backend is nil", ErrInvalidConfig)
	}

	world := opts.World
	if world == nil {
		world = h.world
	}
	world = dst.Or(world)

	rangeID := strings.TrimSpace(opts.RangeID)
	if rangeID == "" {
		rangeID = h.partitionID
	}
	expectedEpoch := opts.ExpectedRangeEpoch
	if expectedEpoch == 0 {
		expectedEpoch = h.RangeEpoch()
	}

	assembled, manifest, meta, chunksFetched, bytesDown, err := fetchAndVerifyRangeSnapshot(
		ctx,
		backend,
		prefix,
		rangeID,
		h.partitionID,
		h.currentRangeBounds(),
		expectedEpoch,
		opts.MinWatermark,
		opts.MaxEpoch,
		opts.SafekeeperFirstIndex,
		false,
		opts.HydrateConcurrency,
		opts.MaxRetries,
		opts.RetryBaseDelay,
		world,
	)
	if err != nil {
		return nil, err
	}
	defer assembled.close()

	rd, err := assembled.reader()
	if err != nil {
		return nil, err
	}
	stats, err := h.InstallRangeFromReader(ctx, rd)
	if err != nil {
		return nil, err
	}
	return &HydrateRangeResult{
		Manifest:        manifest,
		Metadata:        meta,
		Stats:           stats,
		ChunksFetched:   chunksFetched,
		BytesDownloaded: bytesDown,
	}, nil
}

// ObjStoreRangeSnapshotSourceConfig configures an opt-in S3/R2
// RangeSnapshotSource that hydrates ranges in parallel from object storage and
// automatically falls back to M2-3's P2P TCP RangeSnapshotSource when Backend
// is nil, the manifest is missing/stale, or S3 returns transient 5xx errors
// after bounded retries.
type ObjStoreRangeSnapshotSourceConfig struct {
	Backend              objstore.Backend
	Prefix               string
	RangeID              string
	HydrateConcurrency   int
	MaxRetries           int
	RetryBaseDelay       time.Duration
	SafekeeperFirstIndex func(partitionID string) uint64
	Fallback             RangeSnapshotSource
	World                *dst.World
}

// ObjStoreRangeSnapshotSource implements RangeSnapshotSource with off-leader
// S3/R2 parallel hydration and automatic P2P TCP fallback.
type ObjStoreRangeSnapshotSource struct {
	backend            objstore.Backend
	prefix             string
	rangeID            string
	hydrateConcurrency int
	maxRetries         int
	retryBaseDelay     time.Duration
	safekeeperFirstIdx func(partitionID string) uint64
	fallback           RangeSnapshotSource
	world              *dst.World

	objStoreHydrations atomic.Uint64
	objStoreBytesRead  atomic.Uint64
	fallbackHydrations atomic.Uint64
	transientErrors    atomic.Uint64
}

var _ RangeSnapshotSource = (*ObjStoreRangeSnapshotSource)(nil)

// NewObjStoreRangeSnapshotSource constructs an ObjStoreRangeSnapshotSource.
// Backend may be nil, in which case all requests transparently delegate to
// cfg.Fallback with zero S3 requirement.
func NewObjStoreRangeSnapshotSource(cfg ObjStoreRangeSnapshotSourceConfig) *ObjStoreRangeSnapshotSource {
	conc := cfg.HydrateConcurrency
	if conc <= 0 {
		conc = defaultHydrateConcurrency
	}
	retries := cfg.MaxRetries
	if retries <= 0 {
		retries = defaultObjStoreMaxRetries
	}
	retryBase := cfg.RetryBaseDelay
	if retryBase <= 0 {
		retryBase = defaultObjStoreRetryBase
	}
	return &ObjStoreRangeSnapshotSource{
		backend:            cfg.Backend,
		prefix:             cfg.Prefix,
		rangeID:            strings.TrimSpace(cfg.RangeID),
		hydrateConcurrency: conc,
		maxRetries:         retries,
		retryBaseDelay:     retryBase,
		safekeeperFirstIdx: cfg.SafekeeperFirstIndex,
		fallback:           cfg.Fallback,
		world:              dst.Or(cfg.World),
	}
}

// ObjStoreHydrations returns the number of hydrations served from S3/R2.
func (s *ObjStoreRangeSnapshotSource) ObjStoreHydrations() uint64 {
	return s.objStoreHydrations.Load()
}

// ObjStoreBytesRead returns the total verified chunk bytes fetched from S3/R2.
func (s *ObjStoreRangeSnapshotSource) ObjStoreBytesRead() uint64 {
	return s.objStoreBytesRead.Load()
}

// FallbackHydrations returns the number of hydrations served via the P2P fallback.
func (s *ObjStoreRangeSnapshotSource) FallbackHydrations() uint64 {
	return s.fallbackHydrations.Load()
}

// TransientErrors returns the number of transient S3/R2 errors observed.
func (s *ObjStoreRangeSnapshotSource) TransientErrors() uint64 {
	return s.transientErrors.Load()
}

// StreamRangeSnapshot implements RangeSnapshotSource.
func (s *ObjStoreRangeSnapshotSource) StreamRangeSnapshot(
	ctx context.Context,
	req RangeSnapshotRequest,
	installFn func(r io.Reader) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if installFn == nil {
		return fmt.Errorf("%w: installFn is nil", ErrInvalidConfig)
	}

	if s.backend == nil {
		return s.runFallback(ctx, req, installFn, fmt.Errorf("%w: objstore backend is nil", ErrInvalidConfig))
	}

	rangeID := s.rangeID
	if rangeID == "" {
		rangeID = req.PartitionID
	}
	var firstIdx uint64
	if s.safekeeperFirstIdx != nil {
		firstIdx = s.safekeeperFirstIdx(req.PartitionID)
	}

	assembled, _, _, _, bytesDown, err := fetchAndVerifyRangeSnapshot(
		ctx,
		s.backend,
		s.prefix,
		rangeID,
		req.PartitionID,
		req.Bounds,
		req.RangeEpoch,
		req.MinWatermark,
		req.MaxEpoch,
		firstIdx,
		req.MinWatermark.Index > 0,
		s.hydrateConcurrency,
		s.maxRetries,
		s.retryBaseDelay,
		s.world,
	)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if shouldFallbackToP2P(err) {
			if isTransientObjStoreErr(err) {
				s.transientErrors.Add(1)
			}
			return s.runFallback(ctx, req, installFn, err)
		}
		return err
	}
	defer assembled.close()

	rd, err := assembled.reader()
	if err != nil {
		return err
	}
	if err := installFn(rd); err != nil {
		return err
	}
	s.objStoreHydrations.Add(1)
	if bytesDown > 0 {
		s.objStoreBytesRead.Add(uint64(bytesDown))
	}
	return nil
}

func (s *ObjStoreRangeSnapshotSource) runFallback(
	ctx context.Context,
	req RangeSnapshotRequest,
	installFn func(r io.Reader) error,
	cause error,
) error {
	if s.fallback == nil {
		return cause
	}
	if err := s.fallback.StreamRangeSnapshot(ctx, req, installFn); err != nil {
		return err
	}
	s.fallbackHydrations.Add(1)
	return nil
}

func isHardRangeObjStoreErr(err error) bool {
	return errors.Is(err, replication.ErrCorruptEnvelope) ||
		errors.Is(err, replication.ErrOutOfRangeBounds) ||
		errors.Is(err, ErrInvalidConfig) ||
		errors.Is(err, ErrFenced) ||
		errors.Is(err, ErrStaleEpoch) ||
		errors.Is(err, objstore.ErrPreconditionFailed) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}

func isTransientObjStoreErr(err error) bool {
	if err == nil || isHardRangeObjStoreErr(err) || errors.Is(err, objstore.ErrNotFound) || errors.Is(err, ErrWALPruned) {
		return false
	}
	return true
}

func shouldFallbackToP2P(err error) bool {
	if err == nil || isHardRangeObjStoreErr(err) {
		return false
	}
	return errors.Is(err, objstore.ErrNotFound) || errors.Is(err, ErrWALPruned) || isTransientObjStoreErr(err)
}

func retryObjStoreOp(
	ctx context.Context,
	world *dst.World,
	maxRetries int,
	baseDelay time.Duration,
	op func() error,
) error {
	if maxRetries <= 0 {
		maxRetries = defaultObjStoreMaxRetries
	}
	if baseDelay <= 0 {
		baseDelay = defaultObjStoreRetryBase
	}
	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := op()
		if err == nil {
			return nil
		}
		lastErr = err
		if !isTransientObjStoreErr(err) || attempt == maxRetries {
			return err
		}
		delay := baseDelay << attempt
		if delay > maxObjStoreRetryDelay {
			delay = maxObjStoreRetryDelay
		}
		if err := sleepWithWorld(ctx, world, delay); err != nil {
			return err
		}
	}
	return lastErr
}

func sleepWithWorld(ctx context.Context, world *dst.World, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	w := dst.Or(world)
	timer := w.NewTimer(d)
	defer timer.Stop()
	var canceled bool
	dst.Select(w,
		dst.OnRecv(timer.C, func(time.Time, bool) {}),
		dst.OnDone(ctx, func() {
			canceled = true
		}),
	)
	if canceled {
		return ctx.Err()
	}
	return nil
}

type assembledRangeStream struct {
	mem  []byte
	file *os.File
	path string
}

func (a *assembledRangeStream) reader() (io.Reader, error) {
	if a.file != nil {
		if _, err := a.file.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		return a.file, nil
	}
	return bytes.NewReader(a.mem), nil
}

func (a *assembledRangeStream) close() {
	if a.file != nil {
		_ = a.file.Close()
		a.file = nil
	}
	if a.path != "" {
		_ = os.Remove(a.path)
		a.path = ""
	}
	a.mem = nil
}

func fetchAndVerifyRangeSnapshot(
	ctx context.Context,
	backend objstore.Backend,
	prefix string,
	rangeID string,
	wantPartitionID string,
	wantBounds replication.RangeBounds,
	expectedRangeEpoch uint64,
	minWM replication.Watermark,
	maxEpoch uint64,
	safekeeperFirstIdx uint64,
	requireStrictAdvance bool,
	concurrency int,
	maxRetries int,
	retryBase time.Duration,
	world *dst.World,
) (*assembledRangeStream, *objstore.SnapshotManifest, *RangeSnapshotMetadata, int, int64, error) {
	cleanPrefix, err := normalizeRangeObjPrefix(prefix)
	if err != nil {
		return nil, nil, nil, 0, 0, err
	}
	if concurrency <= 0 {
		concurrency = defaultHydrateConcurrency
	}
	world = dst.Or(world)

	var (
		manifest *objstore.SnapshotManifest
		meta     *RangeSnapshotMetadata
	)
	if err := retryObjStoreOp(ctx, world, maxRetries, retryBase, func() error {
		m, md, _, ferr := FetchRangeSnapshotManifest(ctx, backend, cleanPrefix, rangeID)
		if ferr != nil {
			return ferr
		}
		manifest = m
		meta = md
		return nil
	}); err != nil {
		return nil, nil, nil, 0, 0, err
	}

	// Verify manifest and metadata integrity, partition, bounds, epoch, and watermark
	// BEFORE downloading chunks or mutating SharedDB.
	if manifest.PartitionID != wantPartitionID || meta.PartitionID != wantPartitionID {
		return nil, nil, nil, 0, 0, fmt.Errorf("%w: range snapshot partition (%q/%q) != host %q",
			ErrInvalidConfig, manifest.PartitionID, meta.PartitionID, wantPartitionID)
	}
	if !bytes.Equal(meta.StartKey, wantBounds.StartKey) || !bytes.Equal(meta.EndKey, wantBounds.EndKey) {
		return nil, nil, nil, 0, 0, fmt.Errorf("%w: range snapshot bounds [%x,%x) != host [%x,%x)",
			replication.ErrOutOfRangeBounds, meta.StartKey, meta.EndKey, wantBounds.StartKey, wantBounds.EndKey)
	}
	if meta.Watermark.PartitionID != wantPartitionID ||
		meta.Watermark.Epoch != manifest.ConsensusEpoch ||
		meta.Watermark.Term != manifest.ConsensusTerm ||
		meta.Watermark.Index != manifest.ConsensusIndex {
		return nil, nil, nil, 0, 0, fmt.Errorf("%w: range snapshot metadata watermark %+v != manifest (e=%d,t=%d,i=%d)",
			replication.ErrCorruptEnvelope, meta.Watermark, manifest.ConsensusEpoch, manifest.ConsensusTerm, manifest.ConsensusIndex)
	}
	if expectedRangeEpoch > 0 && meta.RangeEpoch != expectedRangeEpoch {
		return nil, nil, nil, 0, 0, fmt.Errorf("%w: range snapshot range_epoch %d != expected %d",
			ErrFenced, meta.RangeEpoch, expectedRangeEpoch)
	}
	if maxEpoch > 0 && meta.Watermark.Epoch > maxEpoch {
		return nil, nil, nil, 0, 0, fmt.Errorf("%w: range snapshot epoch %d > max_epoch %d",
			ErrStaleEpoch, meta.Watermark.Epoch, maxEpoch)
	}
	// A snapshot at index W followed by WAL tail replay starting at W+1 bridges
	// a Safekeeper WAL whose earliest uncompacted entry is safekeeperFirstIdx
	// whenever W >= safekeeperFirstIdx-1 (subtraction avoids uint64 overflow).
	if safekeeperFirstIdx > 1 && meta.Watermark.Index < safekeeperFirstIdx-1 {
		return nil, nil, nil, 0, 0, fmt.Errorf("%w: range snapshot index %d cannot bridge safekeeper first index %d",
			ErrWALPruned, meta.Watermark.Index, safekeeperFirstIdx)
	}
	if minWM.Index > 0 {
		if requireStrictAdvance && !watermarkStrictlyAfter(meta.Watermark, minWM) {
			return nil, nil, nil, 0, 0, fmt.Errorf("%w: range snapshot watermark %+v is not ahead of local %+v",
				ErrWALPruned, meta.Watermark, minWM)
		}
		if watermarkStrictlyAfter(minWM, meta.Watermark) {
			return nil, nil, nil, 0, 0, fmt.Errorf("%w: range snapshot watermark %+v regresses local %+v",
				ErrStaleEpoch, meta.Watermark, minWM)
		}
	}
	if len(meta.HeaderBytes) < rangeSnapFixedHeaderBytes || len(meta.HeaderBytes) > maxRangeSnapHeaderBytes || len(meta.TrailerBytes) != rangeSnapTrailerTotalBytes {
		return nil, nil, nil, 0, 0, fmt.Errorf("%w: invalid range snapshot header/trailer lengths (%d/%d)",
			replication.ErrCorruptEnvelope, len(meta.HeaderBytes), len(meta.TrailerBytes))
	}
	if len(meta.Chunks) > maxHydrateChunks {
		return nil, nil, nil, 0, 0, fmt.Errorf("%w: range snapshot chunk count %d exceeds limit %d",
			replication.ErrCorruptEnvelope, len(meta.Chunks), maxHydrateChunks)
	}

	var expectedChunkOffset int64
	for i, ch := range meta.Chunks {
		shaLower := strings.ToLower(strings.TrimSpace(ch.SHA256))
		if !isValidSHA256HexLower(shaLower) {
			return nil, nil, nil, 0, 0, fmt.Errorf("%w: chunk %d invalid sha256 %q", replication.ErrCorruptEnvelope, i, ch.SHA256)
		}
		wantRelKey := path.Join("objects", shaLower)
		if ch.ObjectKey != wantRelKey {
			return nil, nil, nil, 0, 0, fmt.Errorf("%w: chunk %d object_key %q != %q", replication.ErrCorruptEnvelope, i, ch.ObjectKey, wantRelKey)
		}
		if ch.Bytes <= 0 || ch.Bytes > maxHydrateChunkBytes || ch.Offset != expectedChunkOffset {
			return nil, nil, nil, 0, 0, fmt.Errorf("%w: chunk %d invalid size/offset (%d/%d, want offset %d)",
				replication.ErrCorruptEnvelope, i, ch.Bytes, ch.Offset, expectedChunkOffset)
		}
		if ch.Bytes > math.MaxInt64-expectedChunkOffset {
			return nil, nil, nil, 0, 0, fmt.Errorf("%w: chunk %d offset/size overflow", replication.ErrCorruptEnvelope, i)
		}
		expectedChunkOffset += ch.Bytes
	}
	headerLen := int64(len(meta.HeaderBytes))
	trailerLen := int64(len(meta.TrailerBytes))
	if expectedChunkOffset > math.MaxInt64-headerLen-trailerLen {
		return nil, nil, nil, 0, 0, fmt.Errorf("%w: range snapshot total stream size overflows int64", replication.ErrCorruptEnvelope)
	}
	totalStream := uint64(headerLen + expectedChunkOffset + trailerLen)
	if totalStream != meta.TotalStreamBytes {
		return nil, nil, nil, 0, 0, fmt.Errorf("%w: range snapshot stream size %d != metadata total %d",
			replication.ErrCorruptEnvelope, totalStream, meta.TotalStreamBytes)
	}

	assembled := &assembledRangeStream{}
	cleanup := true
	defer func() {
		if cleanup {
			assembled.close()
		}
	}()

	if totalStream <= maxRangeStageInMemBytes {
		assembled.mem = make([]byte, totalStream)
		copy(assembled.mem[0:headerLen], meta.HeaderBytes)
		copy(assembled.mem[headerLen+expectedChunkOffset:], meta.TrailerBytes)
	} else {
		f, ferr := os.CreateTemp("", "treedb-range-hydrate-*")
		if ferr != nil {
			return nil, nil, nil, 0, 0, fmt.Errorf("virtuallog: create range hydrate temp file: %w", ferr)
		}
		assembled.file = f
		assembled.path = f.Name()
		if _, werr := f.WriteAt(meta.HeaderBytes, 0); werr != nil {
			return nil, nil, nil, 0, 0, fmt.Errorf("virtuallog: write range hydrate header: %w", werr)
		}
		if _, werr := f.WriteAt(meta.TrailerBytes, headerLen+expectedChunkOffset); werr != nil {
			return nil, nil, nil, 0, 0, fmt.Errorf("virtuallog: write range hydrate trailer: %w", werr)
		}
	}

	var (
		totalBytesDown atomic.Int64
		chunksVerified atomic.Int64
	)
	if len(meta.Chunks) > 0 {
		workers := concurrency
		if workers > len(meta.Chunks) {
			workers = len(meta.Chunks)
		}
		dlCtx, dlCancel := dst.WithCancel(world, ctx)
		defer dlCancel()

		jobs := dst.MakeChan[int](world, len(meta.Chunks))
		for i := range meta.Chunks {
			jobs.Send(i)
		}
		jobs.Close()

		var (
			errMu    dst.Mutex
			firstErr error
			wg       dst.WaitGroup
		)
		setErr := func(e error) {
			if e == nil {
				return
			}
			errMu.Lock()
			if firstErr == nil {
				firstErr = e
				dlCancel()
			}
			errMu.Unlock()
		}

		for wIdx := 0; wIdx < workers; wIdx++ {
			wg.Add(1)
			world.Go(func() {
				defer wg.Done()
				for {
					idx, ok := jobs.Recv()
					if !ok {
						return
					}
					if dlErr := dlCtx.Err(); dlErr != nil {
						setErr(dlErr)
						return
					}
					ch := meta.Chunks[idx]
					fullKey := joinRangeObjKey(cleanPrefix, ch.ObjectKey)
					dstOff := headerLen + ch.Offset
					var (
						data    []byte
						poolBuf *[]byte
					)
					if assembled.file == nil {
						// Disjoint verified slice inside pre-allocated assembled.mem:
						// zero intermediate chunk buffer allocation or extra copy.
						data = assembled.mem[dstOff : dstOff+ch.Bytes]
					} else {
						data, poolBuf = getRangeChunkBuf(int(ch.Bytes))
					}
					err := retryObjStoreOp(dlCtx, world, maxRetries, retryBase, func() error {
						return fetchRangeObjectInto(dlCtx, backend, fullKey, data)
					})
					if err != nil {
						putRangeChunkBuf(poolBuf)
						setErr(fmt.Errorf("virtuallog: fetch chunk %d (%s): %w", idx, fullKey, err))
						return
					}
					if gotSHA := sha256HexOf(data); !strings.EqualFold(gotSHA, ch.SHA256) {
						putRangeChunkBuf(poolBuf)
						setErr(fmt.Errorf("%w: chunk %d (%s) sha256 %s != %s",
							replication.ErrCorruptEnvelope, idx, fullKey, gotSHA, ch.SHA256))
						return
					}
					if gotCRC := crc32.Checksum(data, rangeCastagnoliTable); gotCRC != ch.CRC32C {
						putRangeChunkBuf(poolBuf)
						setErr(fmt.Errorf("%w: chunk %d (%s) crc32c %#x != %#x",
							replication.ErrCorruptEnvelope, idx, fullKey, gotCRC, ch.CRC32C))
						return
					}
					if assembled.file != nil {
						if _, werr := assembled.file.WriteAt(data, dstOff); werr != nil {
							putRangeChunkBuf(poolBuf)
							setErr(fmt.Errorf("virtuallog: write hydrated chunk %d: %w", idx, werr))
							return
						}
						putRangeChunkBuf(poolBuf)
					}
					totalBytesDown.Add(ch.Bytes)
					chunksVerified.Add(1)
				}
			})
		}
		wg.Wait()
		if firstErr != nil {
			return nil, nil, nil, 0, 0, firstErr
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, 0, 0, err
		}
		if chunksVerified.Load() != int64(len(meta.Chunks)) {
			return nil, nil, nil, 0, 0, fmt.Errorf("%w: verified %d of %d chunks",
				replication.ErrCorruptEnvelope, chunksVerified.Load(), len(meta.Chunks))
		}
	}

	cleanup = false
	return assembled, manifest, meta, len(meta.Chunks), totalBytesDown.Load(), nil
}

// --- Streaming Record-Aligned Content-Defined Chunker ---

type chunkerState uint8

const (
	chunkStateHeaderFixed chunkerState = iota
	chunkStateHeaderVar
	chunkStateTag
	chunkStateRecHeader
	chunkStateRecBody
	chunkStateTrailer
	chunkStateDone
)

type rangeStreamChunker struct {
	minChunk    int
	targetChunk int
	maxChunk    int
	span        uint64
	emit        func(chunk []byte, offset int64) error

	state        chunkerState
	need         int
	buf          []byte
	headerBytes  []byte
	trailerBytes []byte

	curRecSubspace uint8
	curRecKeyLen   int
	curRecValLen   int
	curRec         []byte

	curChunk   []byte
	nextOffset int64
}

func newRangeStreamChunker(minChunk, targetChunk, maxChunk int, emit func([]byte, int64) error) *rangeStreamChunker {
	span := targetChunk - minChunk
	if span < 1 {
		span = 1
	}
	return &rangeStreamChunker{
		minChunk:    minChunk,
		targetChunk: targetChunk,
		maxChunk:    maxChunk,
		span:        uint64(span),
		emit:        emit,
		state:       chunkStateHeaderFixed,
		need:        rangeSnapFixedHeaderBytes,
		buf:         make([]byte, 0, rangeSnapFixedHeaderBytes),
		curChunk:    make([]byte, 0, targetChunk),
	}
}

func (c *rangeStreamChunker) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		switch c.state {
		case chunkStateHeaderFixed:
			take := min(len(p), c.need-len(c.buf))
			c.buf = append(c.buf, p[:take]...)
			p = p[take:]
			if len(c.buf) == c.need {
				if string(c.buf[0:4]) != rangeSnapHeaderMagic || c.buf[4] != rangeSnapHeaderVersionV1 {
					return total - len(p), fmt.Errorf("%w: invalid range snapshot stream header", replication.ErrCorruptEnvelope)
				}
				partLen := binary.BigEndian.Uint32(c.buf[30:34])
				startLen := binary.BigEndian.Uint32(c.buf[34:38])
				endLen := binary.BigEndian.Uint32(c.buf[38:42])
				if partLen == 0 || partLen > replication.MaxPartitionIDBytes || startLen > maxRangeSnapKeyBytes || endLen > maxRangeSnapKeyBytes {
					return total - len(p), fmt.Errorf("%w: invalid range snapshot header lengths", replication.ErrCorruptEnvelope)
				}
				c.headerBytes = append([]byte(nil), c.buf...)
				c.buf = c.buf[:0]
				c.need = int(partLen) + int(startLen) + int(endLen) + 4
				c.state = chunkStateHeaderVar
			}

		case chunkStateHeaderVar:
			take := min(len(p), c.need-len(c.buf))
			c.buf = append(c.buf, p[:take]...)
			p = p[take:]
			if len(c.buf) == c.need {
				c.headerBytes = append(c.headerBytes, c.buf...)
				c.buf = c.buf[:0]
				c.state = chunkStateTag
			}

		case chunkStateTag:
			tag := p[0]
			p = p[1:]
			switch tag {
			case rangeSnapTagRecordByte:
				c.curRec = c.curRec[:0]
				c.curRec = append(c.curRec, tag)
				c.buf = c.buf[:0]
				c.need = 9 // subspace(1) + keyLen(4) + valLen(4)
				c.state = chunkStateRecHeader
			case rangeSnapTagTrailerByte:
				if err := c.flushChunk(); err != nil {
					return total - len(p), err
				}
				c.trailerBytes = make([]byte, 0, rangeSnapTrailerTotalBytes)
				c.trailerBytes = append(c.trailerBytes, tag)
				c.buf = c.buf[:0]
				c.need = rangeSnapTrailerTotalBytes - 1
				c.state = chunkStateTrailer
			default:
				return total - len(p), fmt.Errorf("%w: unknown range snapshot record tag %d", replication.ErrCorruptEnvelope, tag)
			}

		case chunkStateRecHeader:
			take := min(len(p), c.need-len(c.buf))
			c.buf = append(c.buf, p[:take]...)
			p = p[take:]
			if len(c.buf) == c.need {
				c.curRecSubspace = c.buf[0]
				c.curRecKeyLen = int(binary.BigEndian.Uint32(c.buf[1:5]))
				c.curRecValLen = int(binary.BigEndian.Uint32(c.buf[5:9]))
				c.curRec = append(c.curRec, c.buf...)
				c.buf = c.buf[:0]
				c.need = c.curRecKeyLen + c.curRecValLen + 4
				c.state = chunkStateRecBody
			}

		case chunkStateRecBody:
			take := min(len(p), c.need-len(c.buf))
			c.buf = append(c.buf, p[:take]...)
			p = p[take:]
			if len(c.buf) == c.need {
				c.curRec = append(c.curRec, c.buf...)
				key := c.curRec[10 : 10+c.curRecKeyLen]
				if err := c.appendRecord(c.curRecSubspace, key, c.curRec); err != nil {
					return total - len(p), err
				}
				c.buf = c.buf[:0]
				c.state = chunkStateTag
			}

		case chunkStateTrailer:
			take := min(len(p), c.need-len(c.buf))
			c.buf = append(c.buf, p[:take]...)
			p = p[take:]
			if len(c.buf) == c.need {
				c.trailerBytes = append(c.trailerBytes, c.buf...)
				c.buf = c.buf[:0]
				c.state = chunkStateDone
			}

		case chunkStateDone:
			return total - len(p), fmt.Errorf("%w: unexpected trailing bytes after range snapshot trailer", replication.ErrCorruptEnvelope)
		}
	}
	return total, nil
}

func (c *rangeStreamChunker) appendRecord(subspace uint8, key, fullRecord []byte) error {
	if len(c.curChunk) > 0 && len(c.curChunk)+len(fullRecord) > c.maxChunk {
		if err := c.flushChunk(); err != nil {
			return err
		}
	}
	c.curChunk = append(c.curChunk, fullRecord...)
	if len(c.curChunk) >= c.maxChunk {
		return c.flushChunk()
	}
	if len(c.curChunk) >= c.minChunk && shouldCutRecordCDC(subspace, key, len(fullRecord), c.span) {
		return c.flushChunk()
	}
	return nil
}

// shouldCutRecordCDC makes a content-defined cutpoint decision that depends
// strictly on (subspace, key, recLen) so insertions/deletions in earlier chunks
// never shift boundaries for subsequent unchanged spans.
func shouldCutRecordCDC(subspace uint8, key []byte, recLen int, span uint64) bool {
	if recLen <= 0 || span <= 1 {
		return true
	}
	h := fnv.New64a()
	var sub [1]byte
	sub[0] = subspace
	_, _ = h.Write(sub[:])
	_, _ = h.Write(key)
	v := h.Sum64()
	if uint64(recLen) >= span {
		return true
	}
	return (v % span) < uint64(recLen)
}

func (c *rangeStreamChunker) flushChunk() error {
	if len(c.curChunk) == 0 {
		return nil
	}
	off := c.nextOffset
	c.nextOffset += int64(len(c.curChunk))
	err := c.emit(c.curChunk, off)
	c.curChunk = c.curChunk[:0]
	return err
}

func (c *rangeStreamChunker) Finish() error {
	if c.state != chunkStateDone {
		return fmt.Errorf("%w: truncated range snapshot stream (state=%d)", replication.ErrCorruptEnvelope, c.state)
	}
	return nil
}

// --- Bounded Async Chunk Upload Pool with Dedup & Optional Rate Pacing ---

type uploadTask struct {
	fullKey string
	data    []byte
	poolBuf *[]byte
}

type rangeChunkUploadPool struct {
	ctx        context.Context
	cancel     context.CancelFunc
	world      *dst.World
	backend    objstore.ConditionalBackend
	prefix     string
	maxBPS     int64
	jobs       dst.Chan[uploadTask]
	wg         dst.WaitGroup
	knownSHAs  map[string]struct{}
	chunks     []RangeChunkRef
	paceMu     dst.Mutex
	nextSendAt time.Time

	errMu           dst.Mutex
	firstErr        error
	expectedUploads int64

	chunksUploaded atomic.Int64
	chunksReused   atomic.Int64
	chunksDedupRem atomic.Int64
	bytesUploaded  atomic.Int64
	bytesReused    atomic.Int64
}

func newRangeChunkUploadPool(
	ctx context.Context,
	cancel context.CancelFunc,
	world *dst.World,
	backend objstore.ConditionalBackend,
	cleanPrefix string,
	workers int,
	maxBPS int64,
	priorSHAs map[string]struct{},
) *rangeChunkUploadPool {
	known := make(map[string]struct{}, len(priorSHAs)+32)
	for k := range priorSHAs {
		known[k] = struct{}{}
	}
	p := &rangeChunkUploadPool{
		ctx:       ctx,
		cancel:    cancel,
		world:     world,
		backend:   backend,
		prefix:    cleanPrefix,
		maxBPS:    maxBPS,
		jobs:      dst.MakeChan[uploadTask](world, workers*2),
		knownSHAs: known,
	}
	for i := 0; i < workers; i++ {
		p.wg.Add(1)
		world.Go(func() {
			defer p.wg.Done()
			p.worker()
		})
	}
	return p
}

func (p *rangeChunkUploadPool) recordErr(err error) {
	if err == nil {
		return
	}
	p.errMu.Lock()
	if p.firstErr == nil {
		p.firstErr = err
		p.cancel()
	}
	p.errMu.Unlock()
}

func (p *rangeChunkUploadPool) pace(nBytes int) error {
	if p.maxBPS <= 0 || nBytes <= 0 {
		return nil
	}
	dur := time.Duration(float64(nBytes) / float64(p.maxBPS) * float64(time.Second))
	p.paceMu.Lock()
	now := p.world.Now()
	slot := p.nextSendAt
	if slot.Before(now) {
		slot = now
	}
	p.nextSendAt = slot.Add(dur)
	wait := slot.Sub(now)
	p.paceMu.Unlock()
	if wait > 0 {
		return sleepWithWorld(p.ctx, p.world, wait)
	}
	return nil
}

func (p *rangeChunkUploadPool) worker() {
	for {
		task, ok := p.jobs.Recv()
		if !ok {
			return
		}
		if ctxErr := p.ctx.Err(); ctxErr != nil {
			putRangeChunkBuf(task.poolBuf)
			p.recordErr(ctxErr)
			continue
		}
		if err := p.pace(len(task.data)); err != nil {
			putRangeChunkBuf(task.poolBuf)
			p.recordErr(err)
			continue
		}
		_, err := p.backend.PutIfAbsent(p.ctx, task.fullKey, task.data, "application/octet-stream")
		dataLen := int64(len(task.data))
		putRangeChunkBuf(task.poolBuf)
		if err == nil {
			p.chunksUploaded.Add(1)
			p.bytesUploaded.Add(dataLen)
			continue
		}
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			p.chunksDedupRem.Add(1)
			continue
		}
		p.recordErr(fmt.Errorf("virtuallog: upload range chunk %q: %w", task.fullKey, err))
	}
}

func (p *rangeChunkUploadPool) Submit(chunk []byte, offset int64) error {
	if err := p.ctx.Err(); err != nil {
		p.errMu.Lock()
		fe := p.firstErr
		p.errMu.Unlock()
		if fe != nil {
			return fe
		}
		return err
	}
	shaHex := sha256HexOf(chunk)
	crc := crc32.Checksum(chunk, rangeCastagnoliTable)
	relKey := path.Join("objects", shaHex)
	p.chunks = append(p.chunks, RangeChunkRef{
		ObjectKey: relKey,
		SHA256:    shaHex,
		CRC32C:    crc,
		Bytes:     int64(len(chunk)),
		Offset:    offset,
	})
	if _, exists := p.knownSHAs[shaHex]; exists {
		p.chunksReused.Add(1)
		p.bytesReused.Add(int64(len(chunk)))
		return nil
	}
	p.knownSHAs[shaHex] = struct{}{}
	fullKey := joinRangeObjKey(p.prefix, relKey)
	buf, poolBuf := getRangeChunkBuf(len(chunk))
	copy(buf, chunk)
	p.expectedUploads++
	p.jobs.Send(uploadTask{fullKey: fullKey, data: buf, poolBuf: poolBuf})
	return nil
}

func (p *rangeChunkUploadPool) CloseAndWait() error {
	p.jobs.Close()
	p.wg.Wait()
	p.errMu.Lock()
	err := p.firstErr
	p.errMu.Unlock()
	if err != nil {
		return err
	}
	if ctxErr := p.ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if completed := p.chunksUploaded.Load() + p.chunksDedupRem.Load(); completed != p.expectedUploads {
		return fmt.Errorf("virtuallog: incomplete chunk uploads (%d of %d completed)", completed, p.expectedUploads)
	}
	return nil
}

func (p *rangeChunkUploadPool) Chunks() []RangeChunkRef {
	return p.chunks
}

func (p *rangeChunkUploadPool) Stats() StageRangeSnapshotStats {
	return StageRangeSnapshotStats{
		ChunksUploaded:           int(p.chunksUploaded.Load()),
		ChunksReused:             int(p.chunksReused.Load()),
		ChunksDeduplicatedRemote: int(p.chunksDedupRem.Load()),
		BytesUploaded:            p.bytesUploaded.Load(),
		BytesReused:              p.bytesReused.Load(),
	}
}
