package node

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	// DefaultColdRAMCacheBytes is the default node-wide RAM budget shared across
	// all cold-mounted ranges (64 MiB).
	DefaultColdRAMCacheBytes int64 = objstore.DefaultRAMCacheBytes

	// DefaultColdDiskCacheBytes is the default node-wide NVMe disk cache budget
	// shared across all cold-mounted ranges (512 MiB).
	DefaultColdDiskCacheBytes int64 = 512 << 20

	diskBlockHeaderBytes = 8 // 4-byte magic + 4-byte CRC32C in DiskRangeBlockCache
	tinyLFURows          = 4
	tinyLFUWidth         = 4096 // 4096 4-bit counters per row (2 KiB/row, 8 KiB total)
	tinyLFUWidthMask     = tinyLFUWidth - 1
	tinyLFUResetSamples  = 32768
	evictTailScanWindow  = 4
	staleTempFileAge     = 5 * time.Minute
)

// NodeColdCacheConfig configures the node-wide shared cold-range block cache
// wrapping objstore.SharedRangeBlockCache (RAM) and objstore.DiskRangeBlockCache
// (NVMe disk) with strict byte budgets and TinyLFU/LRU eviction.
type NodeColdCacheConfig struct {
	// RAMBudgetBytes bounds the shared in-memory block cache (default 64 MiB).
	RAMBudgetBytes int64
	// DiskDir is the optional persistent local NVMe directory for DiskRangeBlockCache.
	// When empty, only the bounded RAM cache is enabled.
	DiskDir string
	// DiskBudgetBytes bounds total on-disk bytes stored under DiskDir (default
	// 512 MiB when DiskDir is non-empty; set <= 0 with DiskDir != "" to use default).
	DiskBudgetBytes int64
	// BlockSize overrides the aligned Range GET block size (default objstore.DefaultBlockSize).
	BlockSize int64
	// PrefetchBlocks configures sequential coalesced prefetch blocks for
	// OpenHybridSnapshot handles sharing this cache.
	PrefetchBlocks int
	// SweepInterval optionally runs periodic background disk-budget enforcement
	// to bound files written directly by OpenHybridSnapshot readers. Zero disables
	// the background goroutine (callers may still invoke EnforceDiskBudget directly).
	SweepInterval time.Duration
	// World optionally supplies a go-dst-kit simulation World.
	World *dst.World
}

// NodeColdCacheStats reports current utilization and hit/eviction counters for
// a NodeColdCache.
type NodeColdCacheStats struct {
	RAMBytes        int64
	RAMMaxBytes     int64
	RAMEntries      int
	DiskBytes       int64
	DiskMaxBytes    int64
	DiskEntries     int
	DiskEvictions   uint64
	RAMHits         uint64
	DiskHits        uint64
	Misses          uint64
	TinyLFUAdmitted uint64
	TinyLFURejected uint64
}

// tinyLFUSketch is a compact, lock-light 4-row 4-bit Count-Min Sketch with
// periodic halving for scan-resistant cold block admission and eviction.
type tinyLFUSketch struct {
	mu      sync.Mutex
	rows    [tinyLFURows][tinyLFUWidth / 2]byte
	samples uint32
}

func (s *tinyLFUSketch) increment(h uint64) {
	s.mu.Lock()
	for r := 0; r < tinyLFURows; r++ {
		idx := sketchIndex(h, r)
		byteIdx := idx >> 1
		if (idx & 1) == 0 {
			v := s.rows[r][byteIdx] & 0x0f
			if v < 15 {
				s.rows[r][byteIdx] = (s.rows[r][byteIdx] & 0xf0) | (v + 1)
			}
		} else {
			v := (s.rows[r][byteIdx] >> 4) & 0x0f
			if v < 15 {
				s.rows[r][byteIdx] = (s.rows[r][byteIdx] & 0x0f) | ((v + 1) << 4)
			}
		}
	}
	s.samples++
	if s.samples >= tinyLFUResetSamples {
		s.halveLocked()
		s.samples = 0
	}
	s.mu.Unlock()
}

func (s *tinyLFUSketch) estimate(h uint64) uint8 {
	s.mu.Lock()
	minVal := uint8(15)
	for r := 0; r < tinyLFURows; r++ {
		idx := sketchIndex(h, r)
		b := s.rows[r][idx>>1]
		var v uint8
		if (idx & 1) == 0 {
			v = b & 0x0f
		} else {
			v = (b >> 4) & 0x0f
		}
		if v < minVal {
			minVal = v
		}
	}
	s.mu.Unlock()
	return minVal
}

func (s *tinyLFUSketch) halveLocked() {
	for r := 0; r < tinyLFURows; r++ {
		for i := range s.rows[r] {
			lo := (s.rows[r][i] & 0x0f) >> 1
			hi := ((s.rows[r][i] >> 4) & 0x0f) >> 1
			s.rows[r][i] = (hi << 4) | lo
		}
	}
}

func sketchIndex(h uint64, row int) uint32 {
	x := h + uint64(row)*0x9e3779b97f4a7c15
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return uint32(x) & tinyLFUWidthMask
}

func hashBlockKey(key objstore.BlockKey) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(strings.ToLower(strings.TrimSpace(key.SegmentSHA256))))
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(key.BlockSize))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(key.BlockIdx))
	_, _ = h.Write(buf[:])
	return h.Sum64()
}

func hashPath(relPath string) uint64 {
	if key, ok := parseDiskBlockKey(relPath); ok {
		return hashBlockKey(key)
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(relPath))
	return h.Sum64()
}

// parseDiskBlockKey parses the canonical objstore.DiskRangeBlockCache relative
// layout (<sha[:2]>/<sha>/b<blockSize>/blk-<idx>.bin) into an objstore.BlockKey
// so externally written OpenHybridSnapshot blocks share the exact same TinyLFU
// sketch hash as GetBlock/PutBlock.
func parseDiskBlockKey(relPath string) (objstore.BlockKey, bool) {
	parts := strings.Split(filepath.ToSlash(relPath), "/")
	if len(parts) != 4 {
		return objstore.BlockKey{}, false
	}
	sha := strings.ToLower(parts[1])
	if len(sha) != 64 || parts[0] != sha[:2] {
		return objstore.BlockKey{}, false
	}
	if !strings.HasPrefix(parts[2], "b") {
		return objstore.BlockKey{}, false
	}
	blockSize, err := strconv.ParseInt(parts[2][1:], 10, 64)
	if err != nil || blockSize <= 0 {
		return objstore.BlockKey{}, false
	}
	file := parts[3]
	if !strings.HasPrefix(file, "blk-") || !strings.HasSuffix(file, ".bin") {
		return objstore.BlockKey{}, false
	}
	idxStr := file[len("blk-") : len(file)-len(".bin")]
	blockIdx, err := strconv.ParseInt(idxStr, 10, 64)
	if err != nil || blockIdx < 0 {
		return objstore.BlockKey{}, false
	}
	return objstore.BlockKey{
		SegmentSHA256: sha,
		BlockSize:     blockSize,
		BlockIdx:      blockIdx,
	}, true
}

type diskCacheEntry struct {
	path  string
	hash  uint64
	size  int64
	mtime int64
	prev  *diskCacheEntry
	next  *diskCacheEntry
}

// NodeColdCache manages one node-wide bounded SharedRangeBlockCache (RAM) and
// bounded DiskRangeBlockCache (NVMe) shared across ALL cold-mounted ranges on
// the node. Hot SharedDB ranges never acquire any NodeColdCache lock.
type NodeColdCache struct {
	world          *dst.World
	ramCache       *objstore.SharedRangeBlockCache
	diskCache      *objstore.DiskRangeBlockCache
	ramBudget      int64
	diskBudget     int64
	blockSize      int64
	prefetchBlocks int

	sketch tinyLFUSketch

	// diskMu guards only the cold-disk LRU index and eviction sweep.
	// Hot ranges never touch NodeColdCache.
	diskMu      sync.Mutex
	diskEntries map[string]*diskCacheEntry
	head        *diskCacheEntry // MRU
	tail        *diskCacheEntry // LRU
	diskBytes   int64

	ramHits         atomic.Uint64
	diskHits        atomic.Uint64
	misses          atomic.Uint64
	diskEvictions   atomic.Uint64
	tinyLFUAdmitted atomic.Uint64
	tinyLFURejected atomic.Uint64

	closeMu sync.Mutex
	closed  bool
	cancel  context.CancelFunc
	wg      dst.WaitGroup
}

var _ virtuallog.ColdBlockCacheProvider = (*NodeColdCache)(nil)

// NewNodeColdCache constructs a bounded node-wide cold block cache.
func NewNodeColdCache(cfg NodeColdCacheConfig) (*NodeColdCache, error) {
	ramBudget := cfg.RAMBudgetBytes
	if ramBudget <= 0 {
		ramBudget = DefaultColdRAMCacheBytes
	}
	blockSize := cfg.BlockSize
	if blockSize <= 0 {
		blockSize = objstore.DefaultBlockSize
	}
	if cfg.SweepInterval < 0 {
		return nil, fmt.Errorf("%w: NodeColdCacheConfig.SweepInterval must be >= 0", virtuallog.ErrInvalidConfig)
	}

	ramCache := objstore.NewSharedRangeBlockCache(ramBudget)
	var (
		diskCache  *objstore.DiskRangeBlockCache
		diskBudget int64
	)
	if trimmedDir := strings.TrimSpace(cfg.DiskDir); trimmedDir != "" {
		diskBudget = cfg.DiskBudgetBytes
		if diskBudget <= 0 {
			diskBudget = DefaultColdDiskCacheBytes
		}
		var err error
		diskCache, err = objstore.NewDiskRangeBlockCache(trimmedDir)
		if err != nil {
			return nil, fmt.Errorf("node cold cache: init disk cache %q: %w", trimmedDir, err)
		}
	}

	w := dst.Or(cfg.World)
	c := &NodeColdCache{
		world:          w,
		ramCache:       ramCache,
		diskCache:      diskCache,
		ramBudget:      ramBudget,
		diskBudget:     diskBudget,
		blockSize:      blockSize,
		prefetchBlocks: cfg.PrefetchBlocks,
		diskEntries:    make(map[string]*diskCacheEntry),
	}

	if diskCache != nil {
		if _, err := c.EnforceDiskBudget(); err != nil {
			return nil, err
		}
		if cfg.SweepInterval > 0 {
			sweepCtx, cancel := dst.WithCancel(w, context.Background())
			c.cancel = cancel
			c.wg.Add(1)
			w.Go(func() {
				defer c.wg.Done()
				ticker := w.NewTicker(cfg.SweepInterval)
				defer ticker.Stop()
				for {
					stopped := false
					dst.Select2(w,
						dst.OnDone(sweepCtx, func() { stopped = true }),
						dst.OnRecv(ticker.C, func(time.Time, bool) {}),
					)
					if stopped {
						return
					}
					_, _ = c.EnforceDiskBudget()
				}
			})
		}
	}

	return c, nil
}

// RAMCache returns the shared bounded in-memory range block cache.
func (c *NodeColdCache) RAMCache() *objstore.SharedRangeBlockCache {
	if c == nil {
		return nil
	}
	return c.ramCache
}

// DiskCache returns the shared CRC32C-verified NVMe disk block cache (or nil
// when disk caching is not configured).
func (c *NodeColdCache) DiskCache() *objstore.DiskRangeBlockCache {
	if c == nil {
		return nil
	}
	return c.diskCache
}

// BlockSize returns the configured aligned Range GET block size.
func (c *NodeColdCache) BlockSize() int64 {
	if c == nil {
		return objstore.DefaultBlockSize
	}
	return c.blockSize
}

// OpenOptions returns objstore.OpenOptions wired to this node-wide shared RAM
// and Disk block cache (inheriting any non-cache fields from base).
func (c *NodeColdCache) OpenOptions(base *objstore.OpenOptions) objstore.OpenOptions {
	var opts objstore.OpenOptions
	if base != nil {
		opts = *base
	}
	if c == nil {
		return opts
	}
	opts.RAMCache = c.ramCache
	opts.DiskCache = c.diskCache
	if opts.BlockSize <= 0 {
		opts.BlockSize = c.blockSize
	}
	if opts.PrefetchBlocks == 0 && c.prefetchBlocks > 0 {
		opts.PrefetchBlocks = c.prefetchBlocks
	}
	return opts
}

// GetBlock looks up key in the shared RAM cache first, then the shared CRC32C
// NVMe disk cache, updating TinyLFU frequency and LRU recency.
func (c *NodeColdCache) GetBlock(key objstore.BlockKey) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	h := hashBlockKey(key)
	c.sketch.increment(h)

	if data, ok := c.ramCache.Get(key); ok {
		c.ramHits.Add(1)
		return data, true
	}
	if c.diskCache != nil {
		if data, ok := c.diskCache.Get(key); ok {
			c.diskHits.Add(1)
			c.ramCache.Put(key, data)
			if p, err := c.diskCache.BlockPath(key); err == nil {
				c.diskMu.Lock()
				if e, exists := c.diskEntries[p]; exists {
					e.hash = h
					c.moveToFrontLocked(e)
				}
				c.diskMu.Unlock()
			}
			return data, true
		}
	}
	c.misses.Add(1)
	return nil, false
}

// PutBlock inserts an immutable range block into the shared RAM cache and (if
// configured and admitted by TinyLFU within DiskBudgetBytes) into the shared
// NVMe disk cache, evicting lowest-frequency/LRU victims strictly within budget.
func (c *NodeColdCache) PutBlock(key objstore.BlockKey, data []byte) error {
	if c == nil || len(data) == 0 {
		return nil
	}
	h := hashBlockKey(key)
	c.sketch.increment(h)
	c.ramCache.Put(key, data)

	if c.diskCache == nil || c.diskBudget <= 0 {
		return nil
	}
	entrySize := int64(len(data)) + diskBlockHeaderBytes
	if entrySize > c.diskBudget {
		return nil
	}
	p, err := c.diskCache.BlockPath(key)
	if err != nil {
		return err
	}

	c.diskMu.Lock()
	defer c.diskMu.Unlock()

	if existing, ok := c.diskEntries[p]; ok {
		if err := c.diskCache.Put(key, data); err != nil {
			return err
		}
		c.diskBytes -= existing.size
		existing.size = entrySize
		existing.hash = h
		existing.mtime = c.world.Now().UnixNano()
		c.diskBytes += entrySize
		c.moveToFrontLocked(existing)
		c.evictDiskLocked()
		return nil
	}

	// TinyLFU scan-resistant admission gate when disk budget is full.
	if c.diskBytes+entrySize > c.diskBudget && c.tail != nil {
		victim := c.pickTailVictimLocked()
		if victim != nil {
			candFreq := c.sketch.estimate(h)
			victimFreq := c.sketch.estimate(victim.hash)
			if victimFreq > 0 && candFreq < victimFreq {
				c.tinyLFURejected.Add(1)
				return nil
			}
		}
		// Pre-evict before writing so on-disk usage stays strictly <= DiskBudgetBytes.
		c.evictDiskToLocked(c.diskBudget - entrySize)
	}
	c.tinyLFUAdmitted.Add(1)

	if err := c.diskCache.Put(key, data); err != nil {
		return err
	}
	e := &diskCacheEntry{
		path:  p,
		hash:  h,
		size:  entrySize,
		mtime: c.world.Now().UnixNano(),
	}
	c.diskEntries[p] = e
	c.pushFrontLocked(e)
	c.diskBytes += entrySize
	c.evictDiskLocked()
	return nil
}

// EnforceDiskBudget reconciles all block files under DiskCache().Dir()
// (including files written directly by objstore.OpenHybridSnapshot readers)
// and evicts lowest-TinyLFU/LRU entries until on-disk usage <= DiskBudgetBytes.
func (c *NodeColdCache) EnforceDiskBudget() (int64, error) {
	if c == nil || c.diskCache == nil || c.diskBudget <= 0 {
		return 0, nil
	}
	root := c.diskCache.Dir()

	c.diskMu.Lock()
	defer c.diskMu.Unlock()

	type diskFile struct {
		path  string
		size  int64
		mtime int64
	}
	found := make(map[string]diskFile)
	now := c.world.Now()
	walkErr := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".blk-") && strings.HasSuffix(name, ".tmp") {
			if info, serr := d.Info(); serr == nil && now.Sub(info.ModTime()) >= staleTempFileAge {
				_ = os.Remove(p)
			}
			return nil
		}
		if !strings.HasPrefix(name, "blk-") || !strings.HasSuffix(name, ".bin") {
			return nil
		}
		info, serr := d.Info()
		if serr != nil {
			if errors.Is(serr, os.ErrNotExist) {
				return nil
			}
			return serr
		}
		found[p] = diskFile{
			path:  p,
			size:  info.Size(),
			mtime: info.ModTime().UnixNano(),
		}
		return nil
	})
	if walkErr != nil {
		return 0, fmt.Errorf("node cold cache: scan %q: %w", root, walkErr)
	}

	// Remove vanished entries from LRU index.
	for p, e := range c.diskEntries {
		df, ok := found[p]
		if !ok {
			c.removeLocked(e)
			delete(c.diskEntries, p)
			c.diskBytes -= e.size
			continue
		}
		if e.size != df.size {
			c.diskBytes += df.size - e.size
			e.size = df.size
		}
		delete(found, p)
	}

	// Add newly discovered external block files ordered oldest->newest so oldest
	// sit near the LRU tail for eviction first.
	if len(found) > 0 {
		added := make([]diskFile, 0, len(found))
		for _, df := range found {
			added = append(added, df)
		}
		sort.Slice(added, func(i, j int) bool {
			if added[i].mtime != added[j].mtime {
				return added[i].mtime < added[j].mtime
			}
			return added[i].path < added[j].path
		})
		for _, df := range added {
			rel, _ := filepath.Rel(root, df.path)
			e := &diskCacheEntry{
				path:  df.path,
				hash:  hashPath(rel),
				size:  df.size,
				mtime: df.mtime,
			}
			c.diskEntries[df.path] = e
			c.pushFrontLocked(e)
			c.diskBytes += df.size
		}
	}

	evicted := c.evictDiskLocked()
	return evicted, nil
}

// Stats returns a point-in-time snapshot of NodeColdCache budgets, occupancy,
// hits, misses, and TinyLFU admission/eviction counters.
func (c *NodeColdCache) Stats() NodeColdCacheStats {
	if c == nil {
		return NodeColdCacheStats{}
	}
	c.diskMu.Lock()
	diskBytes := c.diskBytes
	diskEntries := len(c.diskEntries)
	c.diskMu.Unlock()

	return NodeColdCacheStats{
		RAMBytes:        c.ramCache.Bytes(),
		RAMMaxBytes:     c.ramCache.MaxBytes(),
		RAMEntries:      c.ramCache.Len(),
		DiskBytes:       diskBytes,
		DiskMaxBytes:    c.diskBudget,
		DiskEntries:     diskEntries,
		DiskEvictions:   c.diskEvictions.Load(),
		RAMHits:         c.ramHits.Load(),
		DiskHits:        c.diskHits.Load(),
		Misses:          c.misses.Load(),
		TinyLFUAdmitted: c.tinyLFUAdmitted.Load(),
		TinyLFURejected: c.tinyLFURejected.Load(),
	}
}

// Close stops any background disk-budget sweep goroutine cleanly.
func (c *NodeColdCache) Close() error {
	if c == nil {
		return nil
	}
	c.closeMu.Lock()
	if c.closed {
		c.closeMu.Unlock()
		return nil
	}
	c.closed = true
	cancel := c.cancel
	c.cancel = nil
	c.closeMu.Unlock()

	if cancel != nil {
		cancel()
	}
	c.wg.Wait()
	return nil
}

func (c *NodeColdCache) pickTailVictimLocked() *diskCacheEntry {
	if c.tail == nil {
		return nil
	}
	best := c.tail
	bestFreq := c.sketch.estimate(best.hash)
	cur := best.prev
	for i := 1; i < evictTailScanWindow && cur != nil; i++ {
		f := c.sketch.estimate(cur.hash)
		if f < bestFreq {
			best = cur
			bestFreq = f
		}
		cur = cur.prev
	}
	return best
}

func (c *NodeColdCache) evictDiskLocked() int64 {
	return c.evictDiskToLocked(c.diskBudget)
}

func (c *NodeColdCache) evictDiskToLocked(targetBytes int64) int64 {
	if targetBytes < 0 {
		targetBytes = 0
	}
	var evicted int64
	for c.diskBytes > targetBytes && c.tail != nil {
		victim := c.pickTailVictimLocked()
		if victim == nil {
			break
		}
		c.removeLocked(victim)
		delete(c.diskEntries, victim.path)
		c.diskBytes -= victim.size
		if c.diskBytes < 0 {
			c.diskBytes = 0
		}
		if err := os.Remove(victim.path); err == nil || errors.Is(err, os.ErrNotExist) {
			evicted += victim.size
			c.diskEvictions.Add(1)
		}
	}
	return evicted
}

func (c *NodeColdCache) pushFrontLocked(e *diskCacheEntry) {
	e.prev = nil
	e.next = c.head
	if c.head != nil {
		c.head.prev = e
	} else {
		c.tail = e
	}
	c.head = e
}

func (c *NodeColdCache) removeLocked(e *diskCacheEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		c.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (c *NodeColdCache) moveToFrontLocked(e *diskCacheEntry) {
	if c.head == e {
		return
	}
	c.removeLocked(e)
	c.pushFrontLocked(e)
}
