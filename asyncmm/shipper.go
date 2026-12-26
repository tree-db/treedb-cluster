// Package asyncmm implements opt-in Async Multi-Region Active-Active mutation
// shipping, loop-free CRDT convergence, Range Merkle repair, and lag telemetry.
package asyncmm

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/tree-db/treedb-distributed/crdt"
	"github.com/tree-db/treedb-distributed/hlc"
)

const (
	codecMagicWholeRow  byte = 0x01
	codecMagicFieldLWW  byte = 0x02
	codecMagicPNCounter byte = 0x03
	codecMagicORSet     byte = 0x04
	codecMagicComposite byte = 0x05
	codecVersion1       byte = 0x01

	defaultMaxBatchMutations = 64
	defaultMaxBatchBytes     = 256 << 10
	defaultShipInterval      = 10 * time.Millisecond
)

var (
	ErrInvalidConfig   = errors.New("asyncmm: invalid configuration")
	ErrInvalidPolicy   = errors.New("asyncmm: invalid conflict policy")
	ErrInvalidMutation = errors.New("asyncmm: invalid mutation")
	ErrInvalidPayload  = errors.New("asyncmm: invalid CRDT payload")
	ErrPartialBatchAck = errors.New("asyncmm: peer acknowledged fewer mutations than sent")
	ErrClosed          = errors.New("asyncmm: shipper closed")
)

// ConflictPolicy declares opt-in async active-active merge semantics.
type ConflictPolicy string

const (
	ConflictPolicyLWWRow   ConflictPolicy = "LWW_ROW"
	ConflictPolicyLWWField ConflictPolicy = "LWW_FIELD"
	ConflictPolicyCRDT     ConflictPolicy = "CRDT"
)

// Valid reports whether p is a recognized ConflictPolicy.
func (p ConflictPolicy) Valid() bool {
	return p == ConflictPolicyLWWRow || p == ConflictPolicyLWWField || p == ConflictPolicyCRDT
}

// ParseConflictPolicy parses SQL/Mongo/Native conflict policy names case-insensitively.
func ParseConflictPolicy(raw string) (ConflictPolicy, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case string(ConflictPolicyLWWRow):
		return ConflictPolicyLWWRow, nil
	case string(ConflictPolicyLWWField):
		return ConflictPolicyLWWField, nil
	case string(ConflictPolicyCRDT):
		return ConflictPolicyCRDT, nil
	default:
		return "", fmt.Errorf("%w: unsupported conflict policy %q (expected LWW_ROW, LWW_FIELD, or CRDT)", ErrInvalidPolicy, raw)
	}
}

// CompositeCRDT combines a FieldLWWEnvelope with named PN-Counter and OR-Set columns on one key.
type CompositeCRDT struct {
	Fields   crdt.FieldLWWEnvelope
	Counters map[string]crdt.PNCounter
	Sets     map[string]crdt.ORSet
}

func isNonEmptyCounter(c crdt.PNCounter) bool {
	for i := range c.Slots {
		if c.Slots[i].Pos != 0 || c.Slots[i].Neg != 0 {
			return true
		}
	}
	return false
}

func isNonEmptyORSet(s crdt.ORSet) bool {
	if len(s.Removed) > 0 {
		return true
	}
	for i := range s.Entries {
		if len(s.Entries[i].Tags) > 0 {
			return true
		}
	}
	return false
}

func mergeCRDTMap[T any](a, b map[string]T, cloneFn func(T) T, mergeFn func(T, T) T, nonEmpty func(T) bool) map[string]T {
	if len(a)+len(b) == 0 {
		return nil
	}
	out := make(map[string]T, max(len(a), len(b)))
	for k, va := range a {
		if vb, ok := b[k]; ok {
			if m := mergeFn(va, vb); nonEmpty(m) {
				out[k] = m
			}
		} else if nonEmpty(va) {
			if cl := cloneFn(va); nonEmpty(cl) {
				out[k] = cl
			}
		}
	}
	for k, vb := range b {
		if _, ok := a[k]; ok {
			continue
		}
		if nonEmpty(vb) {
			if cl := cloneFn(vb); nonEmpty(cl) {
				out[k] = cl
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// MergeCompositeCRDT computes the canonical join-semilattice merge of a and b.
func MergeCompositeCRDT(a, b CompositeCRDT) CompositeCRDT {
	return CompositeCRDT{
		Fields:   crdt.MergeFieldLWW(a.Fields, b.Fields),
		Counters: mergeCRDTMap(a.Counters, b.Counters, crdt.PNCounter.Clone, crdt.MergePNCounter, isNonEmptyCounter),
		Sets:     mergeCRDTMap(a.Sets, b.Sets, crdt.ORSet.Clone, crdt.MergeORSet, isNonEmptyORSet),
	}
}

func appendCRDTMap[T any](dst, scratch []byte, m map[string]T, nonEmpty func(T) bool, appendEnc func([]byte, T) []byte) ([]byte, []byte) {
	if len(m) == 0 {
		return binary.AppendUvarint(dst, 0), scratch
	}
	var stackNames [8]string
	var names []string
	if len(m) <= len(stackNames) {
		names = stackNames[:0]
	} else {
		names = make([]string, 0, len(m))
	}
	for k, v := range m {
		if nonEmpty(v) {
			names = append(names, k)
		}
	}
	if len(names) > 1 {
		sort.Strings(names)
	}
	dst = binary.AppendUvarint(dst, uint64(len(names)))
	for _, name := range names {
		scratch = appendEnc(scratch[:0], m[name])
		dst = appendLenBytes(appendLenBytes(dst, []byte(name)), scratch)
	}
	return dst, scratch
}

func appendMergedCRDTMap[T any](dst, scratch []byte, a, b map[string]T, mergeFn func(T, T) T, nonEmpty func(T) bool, appendEnc func([]byte, T) []byte) ([]byte, []byte) {
	total := len(a) + len(b)
	if total == 0 {
		return binary.AppendUvarint(dst, 0), scratch
	}
	var stackNames [8]string
	var names []string
	if total <= len(stackNames) {
		names = stackNames[:0]
	} else {
		names = make([]string, 0, total)
	}
	for k := range a {
		names = append(names, k)
	}
	for k := range b {
		if _, exists := a[k]; !exists {
			names = append(names, k)
		}
	}
	if len(names) > 1 {
		sort.Strings(names)
	}
	// Reserve count position only if needed; check non-empty in-place and stream-encode.
	// Since nonEmpty(merge(va,vb)) is true whenever nonEmpty(va) || nonEmpty(vb) for
	// PNCounter and ORSet, filter empty entries upfront without cloning.
	live := names[:0]
	for _, name := range names {
		va, oka := a[name]
		vb, okb := b[name]
		if (oka && nonEmpty(va)) || (okb && nonEmpty(vb)) {
			live = append(live, name)
		}
	}
	dst = binary.AppendUvarint(dst, uint64(len(live)))
	for _, name := range live {
		va, oka := a[name]
		vb, okb := b[name]
		var merged T
		switch {
		case oka && okb:
			merged = mergeFn(va, vb)
		case oka:
			merged = va
		default:
			merged = vb
		}
		scratch = appendEnc(scratch[:0], merged)
		dst = appendLenBytes(appendLenBytes(dst, []byte(name)), scratch)
	}
	return dst, scratch
}

func decodeCRDTMap[T any](rem []byte, decFn func([]byte) (T, error), nonEmpty func(T) bool) (map[string]T, []byte, error) {
	count, rem, err := readCount(rem)
	if err != nil || count == 0 {
		return nil, rem, err
	}
	out := make(map[string]T, count)
	for i := 0; i < count; i++ {
		var nameB, enc []byte
		if nameB, rem, err = readLenBytes(rem); err != nil {
			return nil, nil, err
		}
		if enc, rem, err = readLenBytes(rem); err != nil {
			return nil, nil, err
		}
		v, err := decFn(enc)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
		}
		if nonEmpty(v) {
			out[string(nameB)] = v
		}
	}
	if len(out) == 0 {
		return nil, rem, nil
	}
	return out, rem, nil
}

// EncodeCompositeCRDT returns the canonical deterministic binary encoding of c.
func EncodeCompositeCRDT(c CompositeCRDT) []byte {
	scratch := crdt.AppendEncodeFieldLWW(make([]byte, 0, 64+len(c.Fields.Fields)*48), c.Fields)
	dst := appendLenBytes(append(make([]byte, 0, 16+len(scratch)+(len(c.Counters)+len(c.Sets))*32), codecMagicComposite, codecVersion1), scratch)
	dst, scratch = appendCRDTMap(dst, scratch, c.Counters, isNonEmptyCounter, crdt.AppendEncodePNCounter)
	dst, _ = appendCRDTMap(dst, scratch, c.Sets, isNonEmptyORSet, crdt.AppendEncodeORSet)
	return dst
}

// DecodeCompositeCRDT decodes a CompositeCRDT encoded by EncodeCompositeCRDT.
func DecodeCompositeCRDT(raw []byte) (CompositeCRDT, error) {
	if len(raw) < 2 || raw[0] != codecMagicComposite || raw[1] != codecVersion1 {
		return CompositeCRDT{}, fmt.Errorf("%w: bad composite header", ErrInvalidPayload)
	}
	fb, rem, err := readLenBytes(raw[2:])
	if err != nil {
		return CompositeCRDT{}, err
	}
	fields, err := crdt.DecodeFieldLWW(fb)
	if err != nil {
		return CompositeCRDT{}, fmt.Errorf("%w: composite fields: %v", ErrInvalidPayload, err)
	}
	ctrs, rem, err := decodeCRDTMap(rem, crdt.DecodePNCounter, isNonEmptyCounter)
	if err != nil {
		return CompositeCRDT{}, err
	}
	sets, rem, err := decodeCRDTMap(rem, crdt.DecodeORSet, isNonEmptyORSet)
	if err != nil {
		return CompositeCRDT{}, err
	}
	if len(rem) != 0 {
		return CompositeCRDT{}, fmt.Errorf("%w: trailing composite bytes", ErrInvalidPayload)
	}
	return CompositeCRDT{Fields: fields, Counters: ctrs, Sets: sets}, nil
}

// MergeEncoded validates policy compatibility and idempotently merges canonical CRDT payloads.
func MergeEncoded(policy ConflictPolicy, localRaw, remoteRaw []byte, scratch *crdt.MergeScratch) (merged []byte, changed bool, conflictMerged bool, err error) {
	if !policy.Valid() {
		return nil, false, false, fmt.Errorf("%w: %q", ErrInvalidPolicy, policy)
	}
	if len(remoteRaw) < 2 || remoteRaw[1] != codecVersion1 || !policyAllowsMagic(policy, remoteRaw[0]) {
		return nil, false, false, fmt.Errorf("%w: payload incompatible with policy %s", ErrInvalidPayload, policy)
	}
	magic := remoteRaw[0]
	if len(localRaw) > 0 {
		if len(localRaw) < 2 || localRaw[0] != magic || localRaw[1] != codecVersion1 {
			return nil, false, false, fmt.Errorf("%w: mismatched payload kinds 0x%02x vs 0x%02x", ErrInvalidPayload, localRaw[0], magic)
		}
		if bytes.Equal(localRaw, remoteRaw) {
			return cloneBytes(localRaw), false, false, nil
		}
	}
	merged, err = mergeByMagic(magic, localRaw, remoteRaw, scratch)
	if err != nil {
		return nil, false, false, err
	}
	if len(localRaw) == 0 {
		return merged, true, false, nil
	}
	return merged, !bytes.Equal(merged, localRaw), true, nil
}

func policyAllowsMagic(policy ConflictPolicy, magic byte) bool {
	switch policy {
	case ConflictPolicyLWWRow:
		return magic == codecMagicWholeRow
	case ConflictPolicyLWWField:
		return magic == codecMagicFieldLWW
	case ConflictPolicyCRDT:
		return magic >= codecMagicWholeRow && magic <= codecMagicComposite
	default:
		return false
	}
}

func mergeCodec[T any](localRaw, remoteRaw []byte, dec func([]byte) (T, error), enc func(T) []byte, merge func(T, T) T) ([]byte, error) {
	rb, err := dec(remoteRaw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	if len(localRaw) == 0 {
		return enc(rb), nil
	}
	la, err := dec(localRaw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	return enc(merge(la, rb)), nil
}

func mergeByMagic(magic byte, localRaw, remoteRaw []byte, sc *crdt.MergeScratch) ([]byte, error) {
	switch magic {
	case codecMagicWholeRow:
		return mergeCodec(localRaw, remoteRaw, crdt.DecodeWholeRow, crdt.EncodeWholeRow, crdt.MergeWholeRow)
	case codecMagicFieldLWW:
		fn := crdt.MergeFieldLWW
		if sc != nil {
			fn = sc.MergeFieldLWW
		}
		return mergeCodec(localRaw, remoteRaw, crdt.DecodeFieldLWW, crdt.EncodeFieldLWW, fn)
	case codecMagicPNCounter:
		fn := crdt.MergePNCounter
		if sc != nil {
			fn = sc.MergePNCounter
		}
		return mergeCodec(localRaw, remoteRaw, crdt.DecodePNCounter, crdt.EncodePNCounter, fn)
	case codecMagicORSet:
		fn := crdt.MergeORSet
		if sc != nil {
			fn = sc.MergeORSet
		}
		return mergeCodec(localRaw, remoteRaw, crdt.DecodeORSet, crdt.EncodeORSet, fn)
	case codecMagicComposite:
		return mergeCompositeEncoded(localRaw, remoteRaw, sc)
	default:
		return nil, fmt.Errorf("%w: unknown magic 0x%02x", ErrInvalidPayload, magic)
	}
}

// mergeCompositeEncoded merges and encodes two CompositeCRDT payloads directly
// using sc's double-buffered scratch banks without allocating intermediate
// counter/set maps or redundant clones.
func mergeCompositeEncoded(localRaw, remoteRaw []byte, sc *crdt.MergeScratch) ([]byte, error) {
	rb, err := DecodeCompositeCRDT(remoteRaw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	if len(localRaw) == 0 {
		return EncodeCompositeCRDT(rb), nil
	}
	la, err := DecodeCompositeCRDT(localRaw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	mergeField := crdt.MergeFieldLWW
	mergeCounter := crdt.MergePNCounter
	mergeSet := crdt.MergeORSet
	if sc != nil {
		mergeField = sc.MergeFieldLWW
		mergeCounter = sc.MergePNCounter
		mergeSet = sc.MergeORSet
	}
	fields := mergeField(la.Fields, rb.Fields)
	scratch := crdt.AppendEncodeFieldLWW(make([]byte, 0, 64+len(fields.Fields)*48), fields)
	estCap := len(scratch) + 24 + (len(la.Counters)+len(rb.Counters))*48 + (len(la.Sets)+len(rb.Sets))*64
	if inputBound := len(localRaw) + len(remoteRaw) + 16; estCap < inputBound {
		estCap = inputBound
	}
	dst := appendLenBytes(append(make([]byte, 0, estCap), codecMagicComposite, codecVersion1), scratch)
	dst, scratch = appendMergedCRDTMap(dst, scratch, la.Counters, rb.Counters, mergeCounter, isNonEmptyCounter, crdt.AppendEncodePNCounter)
	dst, _ = appendMergedCRDTMap(dst, scratch, la.Sets, rb.Sets, mergeSet, isNonEmptyORSet, crdt.AppendEncodeORSet)
	return dst, nil
}

// BulkPacer rate-limits outbound ClassBulk WAN streams (*tcp.BulkPacer satisfies it directly).
type BulkPacer interface {
	Wait(ctx context.Context, n int) error
}

// IdempotentMergeEnvelope wraps a CRDT mutation for local regional Raft commitment.
type IdempotentMergeEnvelope struct {
	Table, OriginRegion string
	OriginNodeID        uint64
	Key, Value          []byte
	HLC                 hlc.Timestamp
	IsRemote            bool
}

// CommitHook persists an IdempotentMergeEnvelope locally (0 WAN hops).
type CommitHook func(ctx context.Context, env IdempotentMergeEnvelope) error

// Mutation is one locally committed CRDT mutation tailed from the region WAL.
type Mutation struct {
	Seq, OriginNodeID uint64
	OriginRegion      string
	Key, Value        []byte
	HLC               hlc.Timestamp
	CommittedAt       time.Time
}

// ReplicationBatch carries local-origin mutations to a peer region over ClassBulk WAN.
type ReplicationBatch struct {
	Table, OriginRegion string
	OriginNodeID        uint64
	Policy              ConflictPolicy
	MinSeq, MaxSeq      uint64
	Mutations           []Mutation
}

// BatchAck acknowledges application of a ReplicationBatch at a peer region.
type BatchAck struct {
	ReceiverRegion              string
	AppliedMaxSeq               uint64
	MergedCount, ConflictsCount int
	AppliedAt                   time.Time
}

// PeerTransport sends ClassBulk replication batches to remote peer regions.
type PeerTransport interface {
	SendBatch(ctx context.Context, peerRegion string, batch ReplicationBatch) (BatchAck, error)
}

// ShipperConfig configures a regional PeerReplicationShipper.
type ShipperConfig struct {
	Table, LocalRegion               string
	LocalNodeID                      uint64
	Policy                           ConflictPolicy
	Peers                            []string
	Transport                        PeerTransport
	Pacer                            BulkPacer
	Clock                            *hlc.Clock
	World                            *dst.World
	CommitHook                       CommitHook
	WALCommitHook                    func(ctx context.Context, mut Mutation) error
	MaxBatchMutations, MaxBatchBytes int
	ShipInterval                     time.Duration
}

// PeerLagStats reports replication progress and lag telemetry for one peer region.
type PeerLagStats struct {
	PeerRegion                 string
	LastAckedSeq, LocalHeadSeq uint64
	PendingMutations           uint64
	ReplicationLagMs           float64
	LastDeliveryLagMs          float64
	BatchesSent, MutationsSent uint64
	BytesSent, SendErrors      uint64
	WALGapDetected             bool
	WALGapsTotal               uint64
	LastAckAt                  time.Time
}

// ReplicationLagStats snapshots watermarks, lag, and conflict telemetry.
type ReplicationLagStats struct {
	LocalRegion            string
	Policy                 ConflictPolicy
	LocalHeadSeq           uint64
	WALFirstSeq            uint64
	PeerAppliedWatermark   map[string]uint64
	Peers                  map[string]PeerLagStats
	ConflictsMergedTotal   uint64
	RemoteMutationsApplied uint64
	EchoesSuppressedTotal  uint64
	LocalWritesTotal       uint64
	MerkleSyncsTotal       uint64
	MerkleKeysRepaired     uint64
}

type peerShipState struct {
	shipMu                                                          dst.Mutex
	lastAckedSeq, batchesSent, mutationsSent, bytesSent, sendErrors uint64
	walGapReportedSeq, walGapsTotal                                 uint64
	lastDeliveryLagMs                                               float64
	walGapDetected                                                  bool
	lastAckAt                                                       time.Time
	notifyCh                                                        dst.Chan[struct{}]
}

// PeerReplicationShipper manages local-only fast commits, loop-free cross-region
// shipping, idempotent remote CRDT merges, incremental Merkle trees, and lag telemetry.
type PeerReplicationShipper struct {
	table, localRegion               string
	localNodeID                      uint64
	policy                           ConflictPolicy
	peers                            []string
	transport                        PeerTransport
	pacer                            BulkPacer
	clock                            *hlc.Clock
	world                            *dst.World
	commitHook                       CommitHook
	walCommitHook                    func(ctx context.Context, mut Mutation) error
	maxBatchMutations, maxBatchBytes int
	shipInterval                     time.Duration

	localWriteMu                                 dst.Mutex
	mu                                           dst.Mutex
	closed                                       bool
	kv                                           map[string][]byte
	merkle                                       *RangeMerkleTree
	scratch                                      crdt.MergeScratch
	wal                                          []Mutation
	localHeadSeq, walFirstSeq                    uint64
	peerStates                                   map[string]*peerShipState
	peerAppliedWatermark                         map[string]uint64
	conflictsMergedTotal, remoteMutationsApplied uint64
	echoesSuppressedTotal, localWritesTotal      uint64
	merkleSyncsTotal, merkleKeysRepaired         uint64

	startMu dst.Mutex
	started bool
	cancel  context.CancelFunc
	wg      dst.WaitGroup
}

// NewPeerReplicationShipper constructs a validated regional shipper.
func NewPeerReplicationShipper(cfg ShipperConfig) (*PeerReplicationShipper, error) {
	table := strings.TrimSpace(cfg.Table)
	localRegion := strings.TrimSpace(cfg.LocalRegion)
	if table == "" || localRegion == "" {
		return nil, fmt.Errorf("%w: table and local region are required", ErrInvalidConfig)
	}
	if !cfg.Policy.Valid() {
		return nil, fmt.Errorf("%w: %q", ErrInvalidPolicy, cfg.Policy)
	}
	maxMut, maxBytes, interval := cfg.MaxBatchMutations, cfg.MaxBatchBytes, cfg.ShipInterval
	if maxMut <= 0 {
		maxMut = defaultMaxBatchMutations
	}
	if maxBytes <= 0 {
		maxBytes = defaultMaxBatchBytes
	}
	if interval <= 0 {
		interval = defaultShipInterval
	}
	world := dst.Or(cfg.World)
	seen := make(map[string]struct{}, len(cfg.Peers))
	peers := make([]string, 0, len(cfg.Peers))
	peerStates := make(map[string]*peerShipState, len(cfg.Peers))
	for _, p := range cfg.Peers {
		if p = strings.TrimSpace(p); p == "" || p == localRegion {
			continue
		}
		if _, dup := seen[p]; !dup {
			seen[p] = struct{}{}
			peers = append(peers, p)
			peerStates[p] = &peerShipState{notifyCh: dst.MakeChan[struct{}](world, 1)}
		}
	}
	sort.Strings(peers)
	clk := cfg.Clock
	if clk == nil {
		var err error
		if clk, err = hlc.NewClock(hlc.Config{Source: hlc.NewDSTClockSource(world, hlc.DefaultMaxOffset)}); err != nil {
			return nil, fmt.Errorf("%w: hlc clock: %v", ErrInvalidConfig, err)
		}
	}
	return &PeerReplicationShipper{
		table: table, localRegion: localRegion,
		localNodeID: cfg.LocalNodeID, policy: cfg.Policy, peers: peers,
		transport: cfg.Transport, pacer: cfg.Pacer, clock: clk, world: world,
		commitHook: cfg.CommitHook, walCommitHook: cfg.WALCommitHook,
		maxBatchMutations: maxMut, maxBatchBytes: maxBytes,
		shipInterval: interval, kv: make(map[string][]byte), merkle: NewRangeMerkleTree(),
		walFirstSeq: 1, peerStates: peerStates, peerAppliedWatermark: make(map[string]uint64),
	}, nil
}

// RegionID returns the local region identifier.
func (s *PeerReplicationShipper) RegionID() string { return s.localRegion }

// World returns the go-dst-kit World used for virtual clocks and timers.
func (s *PeerReplicationShipper) World() *dst.World { return s.world }

// MarkPeerSynced clears the active WAL-gap flag for peerRegion and increments
// MerkleSyncsTotal once a full bidirectional Merkle anti-entropy round succeeds.
func (s *PeerReplicationShipper) MarkPeerSynced(peerRegion string) {
	s.MarkPeerSyncedUpTo(peerRegion, 0)
}

// MarkPeerSyncedUpTo advances peerRegion's acked floor at most up to
// min(s.walFirstSeq-1, s.localHeadSeq, syncedThroughSeq) (when syncedThroughSeq > 0)
// so a converged Merkle repair closes an already-pruned WAL gap without ever
// skipping newer writes that arrived after the pre-repair digest snapshot.
func (s *PeerReplicationShipper) MarkPeerSyncedUpTo(peerRegion string, syncedThroughSeq uint64) {
	peerRegion = strings.TrimSpace(peerRegion)
	s.mu.Lock()
	if ps, ok := s.peerStates[peerRegion]; ok {
		if syncedThroughSeq > 0 && s.walFirstSeq > 1 && ps.lastAckedSeq < s.walFirstSeq-1 {
			floor := min(s.walFirstSeq-1, min(s.localHeadSeq, syncedThroughSeq))
			if floor > ps.lastAckedSeq {
				ps.lastAckedSeq = floor
			}
		}
		if syncedThroughSeq == 0 || ps.lastAckedSeq+1 >= s.walFirstSeq {
			ps.walGapDetected = false
		}
	}
	s.merkleSyncsTotal++
	s.mu.Unlock()
}

// RestoreDurableState hydrates persisted KV state, local sequence, outbound WAL,
// and per-peer watermarks prior to Start() without invoking CommitHook or
// echoing mutations.
func (s *PeerReplicationShipper) RestoreDurableState(
	entries []KVEntry,
	headSeq uint64,
	outboundWAL []Mutation,
	peerAppliedWatermark map[string]uint64,
	peerAckedSeq map[string]uint64,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	for _, ent := range entries {
		if len(ent.Key) == 0 {
			continue
		}
		if _, _, _, err := s.applyKVLocked(ent.Key, ent.Value); err != nil {
			return err
		}
	}
	if len(outboundWAL) > 0 {
		cp := make([]Mutation, len(outboundWAL))
		copy(cp, outboundWAL)
		sort.Slice(cp, func(i, j int) bool { return cp[i].Seq < cp[j].Seq })
		s.wal = cp
		s.walFirstSeq = cp[0].Seq
		if last := cp[len(cp)-1].Seq; last > headSeq {
			headSeq = last
		}
	} else {
		s.wal = nil
		s.walFirstSeq = headSeq + 1
	}
	s.localHeadSeq = headSeq
	for reg, wm := range peerAppliedWatermark {
		if wm > s.peerAppliedWatermark[reg] {
			s.peerAppliedWatermark[reg] = wm
		}
	}
	for peer, ack := range peerAckedSeq {
		if ps, ok := s.peerStates[peer]; ok && ack > ps.lastAckedSeq {
			ps.lastAckedSeq = ack
		}
	}
	return nil
}

// Start launches background per-peer shipping goroutines. Calling Start
// concurrently with or after Close is a safe no-op with zero goroutine leaks.
func (s *PeerReplicationShipper) Start(ctx context.Context) {
	s.startMu.Lock()
	defer s.startMu.Unlock()
	s.mu.Lock()
	if s.closed || s.started {
		s.mu.Unlock()
		return
	}
	s.started = true
	s.mu.Unlock()
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), s.world)
	}
	runCtx, cancel := dst.WithCancel(s.world, ctx)
	s.cancel = cancel
	for _, peer := range s.peers {
		p := peer
		s.wg.Add(1)
		s.world.Go(func() { defer s.wg.Done(); s.shipLoop(runCtx, p) })
	}
}

// Close stops background shippers and marks the shipper closed.
func (s *PeerReplicationShipper) Close() error {
	s.startMu.Lock()
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	cancel := s.cancel
	s.startMu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.wg.Wait()
	return nil
}

func (s *PeerReplicationShipper) shipLoop(ctx context.Context, peerRegion string) {
	notifyCh := s.peerStates[peerRegion].notifyCh
	for ctx.Err() == nil {
		for {
			if sent, err := s.ShipOnce(ctx, peerRegion); err != nil || sent == 0 {
				break
			}
		}
		timer := s.world.NewTimer(s.shipInterval)
		var stop bool
		dst.Select3(s.world,
			dst.OnRecv(timer.C, nil),
			dst.OnRecv(notifyCh, func(_ struct{}, _ bool) { timer.Stop() }),
			dst.OnDone(ctx, func() { timer.Stop(); stop = true }),
		)
		if stop {
			return
		}
	}
}

func (s *PeerReplicationShipper) applyKVLocked(key, raw []byte) (merged []byte, changed, conflict bool, err error) {
	if s.closed {
		return nil, false, false, ErrClosed
	}
	kStr := string(key)
	oldVal, existed := s.kv[kStr]
	merged, changed, conflict, err = MergeEncoded(s.policy, oldVal, raw, &s.scratch)
	if err != nil {
		return nil, false, false, err
	}
	if changed || !existed {
		s.kv[kStr] = merged
		s.merkle.Update(key, oldVal, existed, merged, true)
	}
	return merged, changed || !existed, conflict, nil
}

// ApplyLocalWrite commits strictly locally (0 WAN hops, 0 cross-region locks),
// merges into local KV + Merkle tree, and appends to the outbound local WAL.
func (s *PeerReplicationShipper) ApplyLocalWrite(ctx context.Context, key, encodedCRDT []byte) (Mutation, error) {
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), s.world)
	}
	if err := ctx.Err(); err != nil {
		return Mutation{}, err
	}
	if len(key) == 0 {
		return Mutation{}, fmt.Errorf("%w: empty key", ErrInvalidMutation)
	}
	canon, _, _, err := MergeEncoded(s.policy, nil, encodedCRDT, nil)
	if err != nil {
		return Mutation{}, err
	}
	s.localWriteMu.Lock()
	defer s.localWriteMu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return Mutation{}, ErrClosed
	}
	existing := cloneBytes(s.kv[string(key)])
	nextSeq := s.localHeadSeq + 1
	s.mu.Unlock()

	mergedPreview, _, _, err := MergeEncoded(s.policy, existing, canon, nil)
	if err != nil {
		return Mutation{}, err
	}
	ts := s.clock.Now()
	if s.commitHook != nil {
		if err := s.commitHook(ctx, IdempotentMergeEnvelope{
			Table: s.table, OriginRegion: s.localRegion, OriginNodeID: s.localNodeID,
			Key: cloneBytes(key), Value: cloneBytes(canon), HLC: ts,
		}); err != nil {
			return Mutation{}, err
		}
	}
	committedAt := s.world.Now()
	mut := Mutation{
		Seq: nextSeq, OriginRegion: s.localRegion, OriginNodeID: s.localNodeID,
		Key: cloneBytes(key), Value: cloneBytes(mergedPreview), HLC: ts, CommittedAt: committedAt,
	}
	if s.walCommitHook != nil {
		if err := s.walCommitHook(ctx, mut); err != nil {
			return Mutation{}, err
		}
	}
	s.mu.Lock()
	if _, _, _, err := s.applyKVLocked(key, canon); err != nil {
		s.mu.Unlock()
		return Mutation{}, err
	}
	s.localHeadSeq = nextSeq
	s.wal = append(s.wal, mut)
	s.localWritesTotal++
	s.mu.Unlock()
	for _, peer := range s.peers {
		s.peerStates[peer].notifyCh.TrySend(struct{}{})
	}
	return mut, nil
}

// ApplyRemoteMergeBatch applies an inbound remote batch idempotently without
// appending to the outbound WAL (guaranteeing 0 echo loops).
func (s *PeerReplicationShipper) ApplyRemoteMergeBatch(ctx context.Context, batch ReplicationBatch) (BatchAck, error) {
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), s.world)
	}
	if err := ctx.Err(); err != nil {
		return BatchAck{}, err
	}
	origin := strings.TrimSpace(batch.OriginRegion)
	if origin == "" {
		return BatchAck{}, fmt.Errorf("%w: empty OriginRegion", ErrInvalidMutation)
	}
	if tbl := strings.TrimSpace(batch.Table); tbl != "" && tbl != s.table {
		return BatchAck{}, fmt.Errorf("%w: batch table %q does not match shipper table %q", ErrInvalidMutation, tbl, s.table)
	}
	if batch.Policy != "" && batch.Policy != s.policy {
		return BatchAck{}, fmt.Errorf("%w: batch policy %q does not match shipper policy %q", ErrInvalidPolicy, batch.Policy, s.policy)
	}
	if origin == s.localRegion {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return BatchAck{}, ErrClosed
		}
		s.echoesSuppressedTotal++
		s.mu.Unlock()
		return BatchAck{ReceiverRegion: s.localRegion, AppliedAt: s.world.Now()}, nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return BatchAck{}, ErrClosed
	}
	prevWM := s.peerAppliedWatermark[origin]
	s.mu.Unlock()

	var mergedCount, conflictsCount int
	var maxAppliedSeq uint64
	for _, mut := range batch.Mutations {
		if err := ctx.Err(); err != nil {
			return BatchAck{}, err
		}
		mutOrigin := strings.TrimSpace(mut.OriginRegion)
		if mutOrigin == s.localRegion {
			s.mu.Lock()
			s.echoesSuppressedTotal++
			s.mu.Unlock()
			continue
		}
		if mutOrigin != "" && mutOrigin != origin {
			return BatchAck{}, fmt.Errorf("%w: mutation origin %q mismatches batch origin %q", ErrInvalidMutation, mutOrigin, origin)
		}
		if len(mut.Key) == 0 {
			return BatchAck{}, fmt.Errorf("%w: empty mutation key", ErrInvalidMutation)
		}
		if !mut.HLC.IsZero() {
			_, _ = s.clock.Update(mut.HLC)
		}
		if s.commitHook != nil {
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				return BatchAck{}, ErrClosed
			}
			s.mu.Unlock()
			if err := s.commitHook(ctx, IdempotentMergeEnvelope{
				Table: s.table, OriginRegion: origin, OriginNodeID: mut.OriginNodeID,
				Key: cloneBytes(mut.Key), Value: cloneBytes(mut.Value), HLC: mut.HLC, IsRemote: true,
			}); err != nil {
				return BatchAck{}, err
			}
		}
		s.mu.Lock()
		_, changed, conflict, err := s.applyKVLocked(mut.Key, mut.Value)
		if err != nil {
			s.mu.Unlock()
			return BatchAck{}, err
		}
		mergedCount++
		s.remoteMutationsApplied++
		if conflict && (changed || mut.Seq > prevWM) {
			conflictsCount++
			s.conflictsMergedTotal++
		}
		if mut.Seq > maxAppliedSeq {
			maxAppliedSeq = mut.Seq
		}
		s.mu.Unlock()
	}
	now := s.world.Now()
	s.mu.Lock()
	if maxAppliedSeq > s.peerAppliedWatermark[origin] {
		s.peerAppliedWatermark[origin] = maxAppliedSeq
	}
	applied := s.peerAppliedWatermark[origin]
	s.mu.Unlock()
	return BatchAck{ReceiverRegion: s.localRegion, AppliedMaxSeq: applied, MergedCount: mergedCount, ConflictsCount: conflictsCount, AppliedAt: now}, nil
}

// ShipOnce ships the next pending local-origin batch to peerRegion via ClassBulk WAN.
func (s *PeerReplicationShipper) ShipOnce(ctx context.Context, peerRegion string) (int, error) {
	if s.transport == nil {
		return 0, nil
	}
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), s.world)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	peerRegion = strings.TrimSpace(peerRegion)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, ErrClosed
	}
	ps, ok := s.peerStates[peerRegion]
	s.mu.Unlock()
	if !ok {
		return 0, fmt.Errorf("%w: unknown peer %q", ErrInvalidConfig, peerRegion)
	}

	// Serialize concurrent ShipOnce calls for the same peer without blocking
	// other peers or local foreground writers.
	ps.shipMu.Lock()
	defer ps.shipMu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, ErrClosed
	}
	nextSeq := ps.lastAckedSeq + 1
	if nextSeq > s.localHeadSeq {
		s.mu.Unlock()
		return 0, nil
	}
	if len(s.wal) == 0 || nextSeq < s.wal[0].Seq {
		ps.walGapDetected = true
		if s.walFirstSeq > ps.walGapReportedSeq {
			ps.walGapsTotal++
			ps.walGapReportedSeq = s.walFirstSeq
		}
		if len(s.wal) == 0 {
			s.mu.Unlock()
			return 0, nil
		}
		nextSeq = s.wal[0].Seq
	}
	startIdx := sort.Search(len(s.wal), func(i int) bool { return s.wal[i].Seq >= nextSeq })
	if startIdx >= len(s.wal) {
		s.mu.Unlock()
		return 0, nil
	}
	muts := make([]Mutation, 0, min(s.maxBatchMutations, len(s.wal)-startIdx))
	batchBytes := 0
	for i := startIdx; i < len(s.wal) && len(muts) < s.maxBatchMutations; i++ {
		m := s.wal[i]
		if m.OriginRegion != s.localRegion {
			continue
		}
		sz := len(m.Key) + len(m.Value) + 32
		if len(muts) > 0 && batchBytes+sz > s.maxBatchBytes {
			break
		}
		muts = append(muts, Mutation{
			Seq: m.Seq, OriginRegion: m.OriginRegion, OriginNodeID: m.OriginNodeID,
			Key: cloneBytes(m.Key), Value: cloneBytes(m.Value), HLC: m.HLC, CommittedAt: m.CommittedAt,
		})
		batchBytes += sz
	}
	if len(muts) == 0 {
		s.mu.Unlock()
		return 0, nil
	}
	batch := ReplicationBatch{
		Table: s.table, OriginRegion: s.localRegion, OriginNodeID: s.localNodeID,
		Policy: s.policy, MinSeq: muts[0].Seq, MaxSeq: muts[len(muts)-1].Seq, Mutations: muts,
	}
	s.mu.Unlock()

	if s.pacer != nil && batchBytes > 0 {
		if err := s.pacer.Wait(ctx, batchBytes); err != nil {
			return 0, err
		}
	}
	ack, err := s.transport.SendBatch(ctx, peerRegion, batch)
	now := s.world.Now()

	s.mu.Lock()
	if err != nil {
		ps.sendErrors++
		s.mu.Unlock()
		return 0, err
	}
	appliedSeq := min(batch.MaxSeq, ack.AppliedMaxSeq)
	if appliedSeq > ps.lastAckedSeq {
		ps.lastAckedSeq = appliedSeq
	}
	if ack.AppliedMaxSeq < batch.MaxSeq {
		ps.sendErrors++
		s.mu.Unlock()
		ackedCount := 0
		for _, m := range batch.Mutations {
			if m.Seq <= appliedSeq {
				ackedCount++
			}
		}
		return ackedCount, fmt.Errorf("%w: peer %s acked seq %d < batch max %d", ErrPartialBatchAck, peerRegion, ack.AppliedMaxSeq, batch.MaxSeq)
	}
	ps.batchesSent++
	ps.mutationsSent += uint64(len(batch.Mutations))
	ps.bytesSent += uint64(batchBytes)
	ps.lastAckAt = now
	appliedAt := ack.AppliedAt
	if appliedAt.IsZero() {
		appliedAt = now
	}
	if !batch.Mutations[0].CommittedAt.IsZero() && appliedAt.After(batch.Mutations[0].CommittedAt) {
		ps.lastDeliveryLagMs = float64(appliedAt.Sub(batch.Mutations[0].CommittedAt)) / float64(time.Millisecond)
	}
	s.mu.Unlock()
	return len(batch.Mutations), nil
}

// ShipAllOnce runs one ShipOnce round for every configured peer region.
func (s *PeerReplicationShipper) ShipAllOnce(ctx context.Context) error {
	var firstErr error
	for _, peer := range s.peers {
		if _, err := s.ShipOnce(ctx, peer); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// PruneLocalWAL truncates retained local outbound WAL entries with Seq <= upToSeq.
func (s *PeerReplicationShipper) PruneLocalWAL(upToSeq uint64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if upToSeq >= s.localHeadSeq {
		pruned := len(s.wal)
		s.wal, s.walFirstSeq = nil, s.localHeadSeq+1
		return pruned
	}
	cut := sort.Search(len(s.wal), func(i int) bool { return s.wal[i].Seq > upToSeq })
	if cut == 0 {
		return 0
	}
	rem := make([]Mutation, len(s.wal)-cut)
	copy(rem, s.wal[cut:])
	s.wal, s.walFirstSeq = rem, upToSeq+1
	return cut
}

// TruncateAllLocalWAL prunes the entire local outbound WAL up to LocalHeadSeq.
func (s *PeerReplicationShipper) TruncateAllLocalWAL() int {
	s.mu.Lock()
	head := s.localHeadSeq
	s.mu.Unlock()
	return s.PruneLocalWAL(head)
}

// Get returns a defensive copy of the canonical CRDT bytes stored for key.
func (s *PeerReplicationShipper) Get(key []byte) ([]byte, bool) {
	s.mu.Lock()
	val, ok := s.kv[string(key)]
	out := cloneBytes(val)
	s.mu.Unlock()
	return out, ok
}

// SnapshotState returns a defensive copy of all stored key-value pairs.
func (s *PeerReplicationShipper) SnapshotState() map[string][]byte {
	s.mu.Lock()
	out := make(map[string][]byte, len(s.kv))
	for k, v := range s.kv {
		out[k] = cloneBytes(v)
	}
	s.mu.Unlock()
	return out
}

// MerkleDigest returns an O(1) snapshot of the incremental 256-bucket Merkle tree.
func (s *PeerReplicationShipper) MerkleDigest() MerkleDigest {
	s.mu.Lock()
	d := s.merkle.Digest()
	s.mu.Unlock()
	return d
}

// MerkleTree returns a cloned RangeMerkleTree snapshot.
func (s *PeerReplicationShipper) MerkleTree() *RangeMerkleTree {
	s.mu.Lock()
	cp := s.merkle.Clone()
	s.mu.Unlock()
	return cp
}

// BucketEntries returns sorted KVEntry copies belonging ONLY to buckets.
func (s *PeerReplicationShipper) BucketEntries(buckets []uint8) []KVEntry {
	var wanted [NumMerkleBuckets]bool
	for _, b := range buckets {
		wanted[b] = true
	}
	s.mu.Lock()
	out := make([]KVEntry, 0, len(buckets)*4)
	for k, v := range s.kv {
		if kb := []byte(k); wanted[BucketForKey(kb)] {
			out = append(out, KVEntry{Key: kb, Value: cloneBytes(v)})
		}
	}
	s.mu.Unlock()
	sortKVEntries(out)
	return out
}

// ApplyMerkleRepairEntries idempotently merges repaired bucket entries without
// appending to the outbound replication WAL.
func (s *PeerReplicationShipper) ApplyMerkleRepairEntries(ctx context.Context, entries []KVEntry) (mergedCount, conflictsCount int, err error) {
	if ctx == nil {
		ctx = dst.WithWorld(context.Background(), s.world)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, 0, ErrClosed
	}
	s.mu.Unlock()
	for _, ent := range entries {
		if err := ctx.Err(); err != nil {
			return mergedCount, conflictsCount, err
		}
		if len(ent.Key) == 0 {
			continue
		}
		if s.commitHook != nil {
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				return mergedCount, conflictsCount, ErrClosed
			}
			s.mu.Unlock()
			if err := s.commitHook(ctx, IdempotentMergeEnvelope{
				Table: s.table, OriginRegion: "merkle-repair", Key: cloneBytes(ent.Key), Value: cloneBytes(ent.Value), IsRemote: true,
			}); err != nil {
				return mergedCount, conflictsCount, err
			}
		}
		s.mu.Lock()
		_, changed, conflict, mErr := s.applyKVLocked(ent.Key, ent.Value)
		if mErr != nil {
			s.mu.Unlock()
			return mergedCount, conflictsCount, mErr
		}
		if changed {
			mergedCount++
			s.merkleKeysRepaired++
			if conflict {
				conflictsCount++
				s.conflictsMergedTotal++
			}
		}
		s.mu.Unlock()
	}
	return mergedCount, conflictsCount, nil
}

// LagStats returns a thread-safe snapshot of per-peer lag and merge telemetry.
func (s *PeerReplicationShipper) LagStats() ReplicationLagStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	wm := make(map[string]uint64, len(s.peerAppliedWatermark))
	for k, v := range s.peerAppliedWatermark {
		wm[k] = v
	}
	peers := make(map[string]PeerLagStats, len(s.peerStates))
	for peer, ps := range s.peerStates {
		var pending uint64
		if s.localHeadSeq > ps.lastAckedSeq {
			pending = s.localHeadSeq - ps.lastAckedSeq
		}
		lagMs := ps.lastDeliveryLagMs
		if pending > 0 && len(s.wal) > 0 {
			idx := sort.Search(len(s.wal), func(i int) bool { return s.wal[i].Seq >= ps.lastAckedSeq+1 })
			if idx < len(s.wal) {
				if d := s.world.Since(s.wal[idx].CommittedAt); d > 0 {
					lagMs = float64(d) / float64(time.Millisecond)
				}
			}
		}
		peers[peer] = PeerLagStats{
			PeerRegion: peer, LastAckedSeq: ps.lastAckedSeq, LocalHeadSeq: s.localHeadSeq,
			PendingMutations: pending, ReplicationLagMs: lagMs, LastDeliveryLagMs: ps.lastDeliveryLagMs,
			BatchesSent: ps.batchesSent, MutationsSent: ps.mutationsSent, BytesSent: ps.bytesSent,
			SendErrors: ps.sendErrors, WALGapDetected: ps.walGapDetected, WALGapsTotal: ps.walGapsTotal, LastAckAt: ps.lastAckAt,
		}
	}
	return ReplicationLagStats{
		LocalRegion: s.localRegion, Policy: s.policy, LocalHeadSeq: s.localHeadSeq, WALFirstSeq: s.walFirstSeq,
		PeerAppliedWatermark: wm, Peers: peers, ConflictsMergedTotal: s.conflictsMergedTotal,
		RemoteMutationsApplied: s.remoteMutationsApplied, EchoesSuppressedTotal: s.echoesSuppressedTotal,
		LocalWritesTotal: s.localWritesTotal, MerkleSyncsTotal: s.merkleSyncsTotal, MerkleKeysRepaired: s.merkleKeysRepaired,
	}
}

func cloneBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func appendLenBytes(dst, b []byte) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(b))), b...)
}

func readCount(src []byte) (int, []byte, error) {
	v, n := binary.Uvarint(src)
	if n <= 0 || v > uint64(len(src)-n) {
		return 0, nil, fmt.Errorf("%w: invalid count varint", ErrInvalidPayload)
	}
	return int(v), src[n:], nil
}

func readLenBytes(src []byte) ([]byte, []byte, error) {
	n, rem, err := readCount(src)
	if err != nil {
		return nil, nil, err
	}
	return rem[:n], rem[n:], nil
}
