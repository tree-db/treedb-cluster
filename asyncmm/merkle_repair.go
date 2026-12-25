package asyncmm

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/bits"
	"sort"
	"time"

	"github.com/prince776/go-dst-kit/dst"
)

const (
	NumMerkleBuckets  = 256
	NumMerkleBranches = 16
	BucketsPerBranch  = NumMerkleBuckets / NumMerkleBranches

	sipBucketKey0 uint64 = 0x747265656462626b
	sipBucketKey1 uint64 = 0x6d65726b6c653235
	sipEntryKey0  uint64 = 0x7472656564626b76
	sipEntryKey1  uint64 = 0x6173796e636d6d31
	sipNodeKey0   uint64 = 0x7472656564626e64
	sipNodeKey1   uint64 = 0x6869657261726368
)

// Digest is a canonical 128-bit deterministic Merkle hash digest.
type Digest [16]byte

// KVEntry is a single key-value pair carrying canonical CRDT/LWW bytes.
type KVEntry struct{ Key, Value []byte }

// MerkleDigest snapshots a 3-level 256-bucket RangeMerkleTree (root -> 16 branches -> 256 buckets).
type MerkleDigest struct {
	Root         Digest
	Branches     [NumMerkleBranches]Digest
	BucketHashes [NumMerkleBuckets]Digest
	BucketCounts [NumMerkleBuckets]uint64
	TotalKeys    uint64
}

// RangeMerkleTree maintains an order-independent, O(1)-updatable 256-bucket
// hierarchical Merkle digest tree over canonical CRDT/LWW key-value state.
type RangeMerkleTree struct {
	bucketLo, bucketHi, bucketCounts [NumMerkleBuckets]uint64
	branches                         [NumMerkleBranches]Digest
	root                             Digest
	totalKeys                        uint64
}

// NewRangeMerkleTree constructs an empty RangeMerkleTree.
func NewRangeMerkleTree() *RangeMerkleTree {
	t := &RangeMerkleTree{}
	t.recomputeAll()
	return t
}

// BucketForKey deterministically maps key to one of 256 leaf buckets.
func BucketForKey(key []byte) uint8 {
	lo, _ := sipHash128(sipBucketKey0, sipBucketKey1, key)
	return uint8(lo ^ (lo >> 8) ^ (lo >> 32))
}

// BuildRangeMerkleTree builds a RangeMerkleTree from entries in a single pass with zero per-key heap allocs.
func BuildRangeMerkleTree(entries []KVEntry) *RangeMerkleTree {
	t := &RangeMerkleTree{}
	for i := range entries {
		k, v := entries[i].Key, entries[i].Value
		b := BucketForKey(k)
		hLo, hHi := hashEntry128(k, v)
		t.bucketLo[b], t.bucketHi[b] = add128(t.bucketLo[b], t.bucketHi[b], hLo, hHi)
		t.bucketCounts[b]++
		t.totalKeys++
	}
	t.recomputeAll()
	return t
}

// Insert records a newly added (key, val) entry in O(1).
func (t *RangeMerkleTree) Insert(key, val []byte) { t.Update(key, nil, false, val, true) }

// Update incrementally updates t for a key transition, recomputing only 1 branch and the root.
func (t *RangeMerkleTree) Update(key, oldVal []byte, hadOld bool, newVal []byte, hasNew bool) {
	if hadOld && hasNew && bytes.Equal(oldVal, newVal) {
		return
	}
	b := BucketForKey(key)
	if hadOld {
		oLo, oHi := hashEntry128(key, oldVal)
		t.bucketLo[b], t.bucketHi[b] = sub128(t.bucketLo[b], t.bucketHi[b], oLo, oHi)
		if t.bucketCounts[b] > 0 {
			t.bucketCounts[b]--
		}
		if t.totalKeys > 0 {
			t.totalKeys--
		}
	}
	if hasNew {
		nLo, nHi := hashEntry128(key, newVal)
		t.bucketLo[b], t.bucketHi[b] = add128(t.bucketLo[b], t.bucketHi[b], nLo, nHi)
		t.bucketCounts[b]++
		t.totalKeys++
	}
	t.recomputeBranch(int(b) / BucketsPerBranch)
	t.recomputeRoot()
}

// Digest returns a value-copy snapshot of the hierarchical digests.
func (t *RangeMerkleTree) Digest() MerkleDigest {
	d := MerkleDigest{Root: t.root, Branches: t.branches, BucketCounts: t.bucketCounts, TotalKeys: t.totalKeys}
	for i := 0; i < NumMerkleBuckets; i++ {
		binary.LittleEndian.PutUint64(d.BucketHashes[i][0:8], t.bucketLo[i])
		binary.LittleEndian.PutUint64(d.BucketHashes[i][8:16], t.bucketHi[i])
	}
	return d
}

// Clone returns an independent copy of t.
func (t *RangeMerkleTree) Clone() *RangeMerkleTree {
	if t == nil {
		return NewRangeMerkleTree()
	}
	cp := *t
	return &cp
}

func (t *RangeMerkleTree) recomputeAll() {
	for br := 0; br < NumMerkleBranches; br++ {
		t.recomputeBranch(br)
	}
	t.recomputeRoot()
}

func (t *RangeMerkleTree) recomputeBranch(br int) {
	var buf [BucketsPerBranch * 24]byte
	for i := 0; i < BucketsPerBranch; i++ {
		b, off := br*BucketsPerBranch+i, i*24
		binary.LittleEndian.PutUint64(buf[off:off+8], t.bucketLo[b])
		binary.LittleEndian.PutUint64(buf[off+8:off+16], t.bucketHi[b])
		binary.LittleEndian.PutUint64(buf[off+16:off+24], t.bucketCounts[b])
	}
	lo, hi := sipHash128(sipNodeKey0^uint64(br), sipNodeKey1, buf[:])
	binary.LittleEndian.PutUint64(t.branches[br][0:8], lo)
	binary.LittleEndian.PutUint64(t.branches[br][8:16], hi)
}

func (t *RangeMerkleTree) recomputeRoot() {
	var buf [NumMerkleBranches*16 + 8]byte
	for br := 0; br < NumMerkleBranches; br++ {
		copy(buf[br*16:(br+1)*16], t.branches[br][:])
	}
	binary.LittleEndian.PutUint64(buf[NumMerkleBranches*16:], t.totalKeys)
	lo, hi := sipHash128(sipNodeKey0^0xff00, sipNodeKey1^0x00ff, buf[:])
	binary.LittleEndian.PutUint64(t.root[0:8], lo)
	binary.LittleEndian.PutUint64(t.root[8:16], hi)
}

// DiffMerkleDigests compares two MerkleDigests top-down (Root -> 16 Branches -> 256 Buckets).
func DiffMerkleDigests(local, remote MerkleDigest) (divergedBranches int, divergedBuckets []uint8) {
	if local.Root == remote.Root && local.TotalKeys == remote.TotalKeys {
		return 0, nil
	}
	for br := 0; br < NumMerkleBranches; br++ {
		if local.Branches[br] == remote.Branches[br] {
			continue
		}
		divergedBranches++
		for i := 0; i < BucketsPerBranch; i++ {
			b := br*BucketsPerBranch + i
			if local.BucketHashes[b] != remote.BucketHashes[b] || local.BucketCounts[b] != remote.BucketCounts[b] {
				divergedBuckets = append(divergedBuckets, uint8(b))
			}
		}
	}
	return divergedBranches, divergedBuckets
}

// MerklePeer is the anti-entropy endpoint contract implemented by *PeerReplicationShipper.
type MerklePeer interface {
	RegionID() string
	MerkleDigest() MerkleDigest
	BucketEntries(buckets []uint8) []KVEntry
	ApplyMerkleRepairEntries(ctx context.Context, entries []KVEntry) (merged int, conflicts int, err error)
}

// MerkleRepairResult summarizes one DiffAndRepairBuckets anti-entropy round.
type MerkleRepairResult struct {
	InSyncBefore                                                              bool
	DivergedBranches                                                          int
	DivergedBuckets                                                           []uint8
	KeysPulled, KeysPushed, KeysMergedLocal, KeysMergedRemote, BytesExchanged int
	Duration                                                                  time.Duration
}

type worldProvider interface{ World() *dst.World }
type merkleSyncMarker interface{ MarkPeerSynced(peerRegion string) }

func resolveMerkleWorld(local, remote MerklePeer) *dst.World {
	if wp, ok := local.(worldProvider); ok {
		if w := wp.World(); w != nil {
			return w
		}
	}
	if wp, ok := remote.(worldProvider); ok {
		if w := wp.World(); w != nil {
			return w
		}
	}
	return dst.Or(nil)
}

func markPeersSynced(local, remote MerklePeer) {
	if m, ok := local.(merkleSyncMarker); ok {
		m.MarkPeerSynced(remote.RegionID())
	}
	if m, ok := remote.(merkleSyncMarker); ok {
		m.MarkPeerSynced(local.RegionID())
	}
}

// DiffAndRepairBuckets exchanges hierarchical 256-bucket digests, transfers ONLY
// diverged bucket keys (O(diverged-buckets)), and applies idempotent CRDT merges
// bidirectionally without echoing mutations to outbound WALs.
func DiffAndRepairBuckets(ctx context.Context, local, remote MerklePeer, pacer BulkPacer) (MerkleRepairResult, error) {
	if local == nil || remote == nil {
		return MerkleRepairResult{}, fmt.Errorf("%w: nil MerklePeer", ErrInvalidConfig)
	}
	world := resolveMerkleWorld(local, remote)
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), world)
	}
	if err := ctx.Err(); err != nil {
		return MerkleRepairResult{}, err
	}
	start := world.Now()
	divBranches, divBuckets := DiffMerkleDigests(local.MerkleDigest(), remote.MerkleDigest())
	if len(divBuckets) == 0 {
		markPeersSynced(local, remote)
		return MerkleRepairResult{InSyncBefore: true, Duration: world.Since(start)}, nil
	}
	remoteEntries, localEntries := remote.BucketEntries(divBuckets), local.BucketEntries(divBuckets)
	sortKVEntries(remoteEntries)
	sortKVEntries(localEntries)
	bytesExchanged := kvEntriesBytes(remoteEntries) + kvEntriesBytes(localEntries)
	if pacer != nil && bytesExchanged > 0 {
		if err := pacer.Wait(ctx, bytesExchanged); err != nil {
			return MerkleRepairResult{}, err
		}
	}
	mergedLocal, _, err := local.ApplyMerkleRepairEntries(ctx, remoteEntries)
	if err != nil {
		return MerkleRepairResult{}, fmt.Errorf("asyncmm: merkle apply to %s: %w", local.RegionID(), err)
	}
	mergedRemote, _, err := remote.ApplyMerkleRepairEntries(ctx, localEntries)
	if err != nil {
		return MerkleRepairResult{}, fmt.Errorf("asyncmm: merkle apply to %s: %w", remote.RegionID(), err)
	}
	markPeersSynced(local, remote)
	return MerkleRepairResult{
		DivergedBranches: divBranches, DivergedBuckets: divBuckets,
		KeysPulled: len(remoteEntries), KeysPushed: len(localEntries),
		KeysMergedLocal: mergedLocal, KeysMergedRemote: mergedRemote,
		BytesExchanged: bytesExchanged, Duration: world.Since(start),
	}, nil
}

func sortKVEntries(entries []KVEntry) {
	sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].Key, entries[j].Key) < 0 })
}

func kvEntriesBytes(entries []KVEntry) int {
	n := 0
	for i := range entries {
		n += len(entries[i].Key) + len(entries[i].Value)
	}
	return n
}

func add128(aLo, aHi, bLo, bHi uint64) (uint64, uint64) {
	lo, c := bits.Add64(aLo, bLo, 0)
	hi, _ := bits.Add64(aHi, bHi, c)
	return lo, hi
}

func sub128(aLo, aHi, bLo, bHi uint64) (uint64, uint64) {
	lo, b := bits.Sub64(aLo, bLo, 0)
	hi, _ := bits.Sub64(aHi, bHi, b)
	return lo, hi
}

func hashEntry128(key, val []byte) (uint64, uint64) {
	v0, v1, v2, v3 := sipEntryKey0^0x736f6d6570736575, sipEntryKey1^0x646f72616e646f6d^0xee, sipEntryKey0^0x6c7967656e657261, sipEntryKey1^0x7465646279746573
	v0, v1, v2, v3 = sipCompress(v0, v1, v2, v3, uint64(len(key)))
	v0, v1, v2, v3 = sipFeedBytes(v0, v1, v2, v3, key)
	v0, v1, v2, v3 = sipCompress(v0, v1, v2, v3, uint64(len(val)))
	v0, v1, v2, v3 = sipFeedBytes(v0, v1, v2, v3, val)
	return sipFinish128(v0, v1, v2, v3, uint64(len(key)+len(val)))
}

func sipHash128(k0, k1 uint64, msg []byte) (uint64, uint64) {
	v0, v1, v2, v3 := k0^0x736f6d6570736575, k1^0x646f72616e646f6d^0xee, k0^0x6c7967656e657261, k1^0x7465646279746573
	v0, v1, v2, v3 = sipFeedBytes(v0, v1, v2, v3, msg)
	return sipFinish128(v0, v1, v2, v3, uint64(len(msg)))
}

func sipFeedBytes(v0, v1, v2, v3 uint64, p []byte) (uint64, uint64, uint64, uint64) {
	for len(p) >= 8 {
		v0, v1, v2, v3 = sipCompress(v0, v1, v2, v3, binary.LittleEndian.Uint64(p[:8]))
		p = p[8:]
	}
	if len(p) > 0 {
		var m uint64
		for i := range p {
			m |= uint64(p[i]) << (8 * uint(i))
		}
		v0, v1, v2, v3 = sipCompress(v0, v1, v2, v3, m|(uint64(len(p))<<56))
	}
	return v0, v1, v2, v3
}

func sipFinish128(v0, v1, v2, v3, totalLen uint64) (uint64, uint64) {
	v0, v1, v2, v3 = sipCompress(v0, v1, v2, v3, totalLen<<56)
	v2 ^= 0xee
	for i := 0; i < 4; i++ {
		v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	}
	h0 := v0 ^ v1 ^ v2 ^ v3
	v1 ^= 0xdd
	for i := 0; i < 4; i++ {
		v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	}
	return h0, v0 ^ v1 ^ v2 ^ v3
}

func sipCompress(v0, v1, v2, v3, m uint64) (uint64, uint64, uint64, uint64) {
	v3 ^= m
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	return v0 ^ m, v1, v2, v3
}

func sipRound(v0, v1, v2, v3 uint64) (uint64, uint64, uint64, uint64) {
	v0 += v1
	v1 = bits.RotateLeft64(v1, 13) ^ v0
	v0 = bits.RotateLeft64(v0, 32)
	v2 += v3
	v3 = bits.RotateLeft64(v3, 16) ^ v2
	v0 += v3
	v3 = bits.RotateLeft64(v3, 21) ^ v0
	v2 += v1
	v1 = bits.RotateLeft64(v1, 17) ^ v2
	v2 = bits.RotateLeft64(v2, 32)
	return v0, v1, v2, v3
}
