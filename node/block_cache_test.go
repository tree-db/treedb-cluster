package node_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/node"
)

func dirTotalBytes(t *testing.T, root string) int64 {
	t.Helper()
	var total int64
	err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return total
}

func testBlockKey(rangeTag string, blockIdx int64, blockSize int64) objstore.BlockKey {
	sum := sha256.Sum256([]byte(rangeTag))
	return objstore.BlockKey{
		SegmentSHA256: hex.EncodeToString(sum[:]),
		BlockSize:     blockSize,
		BlockIdx:      blockIdx,
	}
}

func TestNodeColdCache_BudgetEnforcement(t *testing.T) {
	t.Parallel()

	diskDir := filepath.Join(t.TempDir(), "cold-cache")
	const (
		blockSize  int64 = 4096
		ramBudget  int64 = 32 * 1024 // 8 blocks max in RAM
		diskBudget int64 = 64 * 1024 // ~15 blocks max on disk (including 8B CRC header)
	)

	cache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  ramBudget,
		DiskDir:         diskDir,
		DiskBudgetBytes: diskBudget,
		BlockSize:       blockSize,
		PrefetchBlocks:  1,
	})
	if err != nil {
		t.Fatalf("NewNodeColdCache: %v", err)
	}
	defer func() {
		if cerr := cache.Close(); cerr != nil {
			t.Fatalf("cache.Close: %v", cerr)
		}
	}()

	// Verify OpenOptions wires the exact shared node-wide RAM + Disk caches.
	openOpts := cache.OpenOptions(nil)
	if openOpts.RAMCache != cache.RAMCache() {
		t.Fatalf("OpenOptions RAMCache pointer mismatch")
	}
	if openOpts.DiskCache != cache.DiskCache() {
		t.Fatalf("OpenOptions DiskCache pointer mismatch")
	}
	if openOpts.BlockSize != blockSize {
		t.Fatalf("OpenOptions BlockSize = %d, want %d", openOpts.BlockSize, blockSize)
	}

	// 1. Seed 6 frequently-accessed ("hot cold") blocks from range-A so TinyLFU
	//    assigns them high frequency scores.
	hotKeys := make([]objstore.BlockKey, 6)
	hotPayloads := make([][]byte, 6)
	for i := range hotKeys {
		hotKeys[i] = testBlockKey("range-A", int64(i), blockSize)
		hotPayloads[i] = bytes.Repeat([]byte{byte('A' + i)}, int(blockSize))
		if err := cache.PutBlock(hotKeys[i], hotPayloads[i]); err != nil {
			t.Fatalf("PutBlock hot %d: %v", i, err)
		}
		for hit := 0; hit < 6; hit++ {
			got, ok := cache.GetBlock(hotKeys[i])
			if !ok || !bytes.Equal(got, hotPayloads[i]) {
				t.Fatalf("GetBlock hot %d hit %d mismatch (ok=%v)", i, hit, ok)
			}
		}
	}

	// 2. Stream 40 one-hit-wonder scan blocks across multiple sibling cold ranges
	//    (exceeding BOTH RAM and Disk budgets by >2.5x).
	for r := 0; r < 4; r++ {
		for idx := 0; idx < 10; idx++ {
			k := testBlockKey(fmt.Sprintf("scan-range-%d", r), int64(idx), blockSize)
			payload := bytes.Repeat([]byte{byte(r*16 + idx + 1)}, int(blockSize))
			if err := cache.PutBlock(k, payload); err != nil {
				t.Fatalf("PutBlock scan r=%d idx=%d: %v", r, idx, err)
			}
		}
	}

	stats := cache.Stats()
	if stats.RAMBytes > ramBudget {
		t.Fatalf("RAM budget exceeded: got %d > max %d", stats.RAMBytes, ramBudget)
	}
	if stats.DiskBytes > diskBudget {
		t.Fatalf("tracked Disk budget exceeded: got %d > max %d", stats.DiskBytes, diskBudget)
	}
	if actualDisk := dirTotalBytes(t, diskDir); actualDisk > diskBudget {
		t.Fatalf("on-disk bytes exceeded budget: got %d > max %d", actualDisk, diskBudget)
	}

	// TinyLFU must preserve the high-frequency blocks on disk/RAM despite the scan storm.
	preserved := 0
	for i, k := range hotKeys {
		if got, ok := cache.GetBlock(k); ok && bytes.Equal(got, hotPayloads[i]) {
			preserved++
		}
	}
	if preserved < 4 {
		t.Fatalf("expected TinyLFU to retain >= 4/6 hot blocks across scan storm, retained %d (stats=%+v)", preserved, cache.Stats())
	}

	// 3. Simulate direct writes into objstore.DiskRangeBlockCache by
	//    OpenHybridSnapshot / CachedRangeReaderAt bypassing PutBlock, then verify
	//    EnforceDiskBudget() strictly bounds real on-disk usage <= diskBudget.
	for i := 0; i < 25; i++ {
		k := testBlockKey("hybrid-direct", int64(i), blockSize)
		payload := bytes.Repeat([]byte{byte(0x80 + i)}, int(blockSize))
		if err := cache.DiskCache().Put(k, payload); err != nil {
			t.Fatalf("direct DiskCache.Put %d: %v", i, err)
		}
	}
	if before := dirTotalBytes(t, diskDir); before <= diskBudget {
		t.Fatalf("expected direct disk writes to exceed budget before sweep, got %d <= %d", before, diskBudget)
	}
	evicted, err := cache.EnforceDiskBudget()
	if err != nil {
		t.Fatalf("EnforceDiskBudget: %v", err)
	}
	if evicted <= 0 {
		t.Fatalf("expected EnforceDiskBudget to evict > 0 bytes, got %d", evicted)
	}
	if after := dirTotalBytes(t, diskDir); after > diskBudget {
		t.Fatalf("on-disk bytes still exceed budget after EnforceDiskBudget: %d > %d", after, diskBudget)
	}

	// 4. Concurrent multi-range access + background sweeper under -race.
	bgDir := filepath.Join(t.TempDir(), "bg-cache")
	bgCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  ramBudget,
		DiskDir:         bgDir,
		DiskBudgetBytes: diskBudget,
		BlockSize:       blockSize,
		SweepInterval:   15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewNodeColdCache bg: %v", err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				k := testBlockKey(fmt.Sprintf("concurrent-%d", g), int64(i), blockSize)
				data := bytes.Repeat([]byte{byte(g*31 + i)}, int(blockSize))
				_ = bgCache.PutBlock(k, data)
				_, _ = bgCache.GetBlock(k)
			}
		}()
	}
	wg.Wait()
	if _, err := bgCache.EnforceDiskBudget(); err != nil {
		t.Fatalf("bg EnforceDiskBudget: %v", err)
	}
	if after := dirTotalBytes(t, bgDir); after > diskBudget {
		t.Fatalf("bg on-disk bytes exceed budget: %d > %d", after, diskBudget)
	}
	if err := bgCache.Close(); err != nil {
		t.Fatalf("bgCache.Close: %v", err)
	}
}

func TestNodeColdCache_ExternalHybridBlocksTinyLFUAndStaleTmpReap(t *testing.T) {
	t.Parallel()

	diskDir := filepath.Join(t.TempDir(), "ext-cold-cache")
	const (
		blockSize  int64 = 4096
		diskBudget int64 = 24 * 1024 // ~5 blocks max on disk
	)
	cache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  8 * 1024, // small RAM so reads also exercise disk
		DiskDir:         diskDir,
		DiskBudgetBytes: diskBudget,
		BlockSize:       blockSize,
	})
	if err != nil {
		t.Fatalf("NewNodeColdCache: %v", err)
	}
	defer func() { _ = cache.Close() }()

	// Write 3 hot blocks directly through DiskCache (simulating OpenHybridSnapshot
	// CachedRangeReaderAt) and record TinyLFU frequency via GetBlock.
	hotKeys := make([]objstore.BlockKey, 3)
	hotVals := make([][]byte, 3)
	for i := range hotKeys {
		hotKeys[i] = testBlockKey("hybrid-hot", int64(i), blockSize)
		hotVals[i] = bytes.Repeat([]byte{byte('H' + i)}, int(blockSize))
		if err := cache.DiskCache().Put(hotKeys[i], hotVals[i]); err != nil {
			t.Fatalf("direct DiskCache.Put hot %d: %v", i, err)
		}
		for hit := 0; hit < 8; hit++ {
			got, ok := cache.GetBlock(hotKeys[i])
			if !ok || !bytes.Equal(got, hotVals[i]) {
				t.Fatalf("GetBlock hot %d hit %d failed (ok=%v)", i, hit, ok)
			}
		}
	}

	// Plant a stale crash-orphaned .blk-*.tmp file and backdate its mtime.
	staleTmp := filepath.Join(diskDir, ".blk-orphan.tmp")
	if err := os.WriteFile(staleTmp, bytes.Repeat([]byte("z"), 4096), 0o644); err != nil {
		t.Fatalf("write stale tmp: %v", err)
	}
	oldTime := time.Now().Add(-10 * time.Minute)
	if err := os.Chtimes(staleTmp, oldTime, oldTime); err != nil {
		t.Fatalf("chtimes stale tmp: %v", err)
	}

	// Flood with 10 cold one-hit blocks written directly through DiskCache.
	for i := 0; i < 10; i++ {
		k := testBlockKey("hybrid-cold-scan", int64(i), blockSize)
		if err := cache.DiskCache().Put(k, bytes.Repeat([]byte{byte(i + 1)}, int(blockSize))); err != nil {
			t.Fatalf("direct DiskCache.Put cold %d: %v", i, err)
		}
	}

	if _, err := cache.EnforceDiskBudget(); err != nil {
		t.Fatalf("EnforceDiskBudget: %v", err)
	}
	if _, err := os.Stat(staleTmp); !os.IsNotExist(err) {
		t.Fatalf("expected stale orphan .blk-*.tmp to be reaped, stat err=%v", err)
	}
	if actual := dirTotalBytes(t, diskDir); actual > diskBudget {
		t.Fatalf("on-disk bytes %d > budget %d", actual, diskBudget)
	}

	// Because EnforceDiskBudget parses canonical paths into BlockKey hashes,
	// TinyLFU MUST preserve the 3 frequently-accessed OpenHybridSnapshot blocks!
	for i, k := range hotKeys {
		if _, ok := cache.DiskCache().Get(k); !ok {
			t.Fatalf("expected hot externally-written block %d to survive TinyLFU disk eviction", i)
		}
	}
}
