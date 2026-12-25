package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	// DefaultMetaRaftPartitionID is the Raft partition identifier for the
	// control-plane metadata quorum.
	DefaultMetaRaftPartitionID = "_meta_cp"

	// DefaultMetaRaftEpoch is the Safekeeper epoch used by MetaRaftStore.
	DefaultMetaRaftEpoch uint64 = 1

	// DefaultMetaRaftCompactThreshold is the default number of applied entries
	// between automatic local Raft log compactions.
	DefaultMetaRaftCompactThreshold uint64 = 256

	metaRaftReadBatchSize = 256
	metaRaftMaxOutcomes   = 4096
	metaCmdVersionV1      = 1
	metaStateDBKey        = "_meta_cp/state"
	metaTokenDBKey        = "_meta_cp/token"
	metaExistsDBKey       = "_meta_cp/exists"
)

// ErrNotLeader indicates that a leader-fenced Meta-Raft operation was invoked
// on a follower, a deposed leader, or a quorum with no elected leader.
var ErrNotLeader = errors.New("controlplane: not leader")

// LeaderAwareStore is an optional interface implemented by replicated
// MetadataStore backends (such as MetaRaftStore) that elect a single active
// control-plane leader. HTTP servers use it for transparent proxying / 307
// forwarding, and Controller uses it for leader-term fencing on ReconcileOnce.
type LeaderAwareStore interface {
	// IsLeader reports whether this store instance is currently the active
	// Raft leader for the control-plane metadata quorum.
	IsLeader() bool

	// LeaderID returns the currently known Raft leader node ID (0 if unknown).
	LeaderID() uint64

	// LeaderURL returns the HTTP base URL of the currently known Raft leader
	// (empty if unknown or unconfigured).
	LeaderURL() string

	// LeaderTerm verifies active quorum leadership via LinearizableWatermark
	// and returns a monotonic leadership tenure/term token. Returns
	// ErrNotLeader when this node is not the active quorum leader.
	LeaderTerm(ctx context.Context) (uint64, error)
}

// MetaRaftConfig configures a MetaRaftStore backed by an embedded 3- or 5-node
// loglet/safekeeper Raft quorum and local *treedb.DB state projection (zero
// object-store dependency).
type MetaRaftConfig struct {
	// PartitionID identifies the Meta-Raft Safekeeper group.
	// Defaults to DefaultMetaRaftPartitionID ("_meta_cp").
	PartitionID string

	// LocalNodeID selects this node's Raft voter ID in multi-node clusters.
	// When 0, all NodeIDs run locally in-process inside this store.
	LocalNodeID uint64

	// NodeIDs lists the voting Raft member IDs (e.g., 3 or 5 voters).
	// Defaults to []uint64{1, 2, 3}.
	NodeIDs []uint64

	// DataDir is the local directory where MetaRaftStore persists its local
	// *treedb.DB state projection (DataDir/state) and Safekeeper DiskWALStore
	// (DataDir/wal) with zero object-store dependency.
	// When empty (and DB is nil), MetaRaftStore runs with an in-memory state
	// projection and MemoryWALStore (unless WALFactory is set).
	DataDir string

	// DB optionally injects a caller-owned *treedb.DB for local state
	// projection. When non-nil, MetaRaftStore does NOT close DB on Close().
	DB *treedb.DB

	// DBOptions optionally customizes the local *treedb.DB opened under DataDir.
	DBOptions *treedb.Options

	// Transport routes Raft messages between Meta-Raft peers (e.g., TCPTransport,
	// MemoryTransport, or a fault-injecting DST transport).
	Transport safekeeper.Transport

	// WALFactory optionally overrides WALStore creation per nodeID.
	WALFactory func(nodeID uint64) safekeeper.WALStore

	// PeerAddrs optionally maps Raft node IDs to Raft TCP addresses.
	PeerAddrs map[uint64]string

	// PeerHTTPAddrs optionally maps Raft node IDs to HTTP control-plane base
	// URLs (e.g., "http://10.0.0.1:7300") for LeaderURL() and HTTP forwarding.
	PeerHTTPAddrs map[uint64]string

	// TickInterval, ElectionTick, HeartbeatTick tune the underlying Safekeeper
	// Raft group (defaults match safekeeper defaults when zero).
	TickInterval  time.Duration
	ElectionTick  int
	HeartbeatTick int

	// CompactThreshold controls how many newly applied Raft entries trigger a
	// checkpoint-carry CompactBefore call. Defaults to
	// DefaultMetaRaftCompactThreshold (256); set < 0 to disable auto-compaction.
	CompactThreshold int64

	// DisableWALSync disables fsync on the local DiskWALStore (testing/benchmarks
	// only). Defaults to false (full Raft MustSync durability).
	DisableWALSync bool

	// AllowNoSnapshotBackend documents zero object-store dependency (always
	// satisfied by MetaRaftStore; no S3/object-store backend is used).
	AllowNoSnapshotBackend bool

	// World optionally supplies a go-dst-kit simulation World.
	World *dst.World
}

type metaCmdKind string

const (
	metaCmdCAS        metaCmdKind = "cas"
	metaCmdCheckpoint metaCmdKind = "checkpoint"
)

type metaCommand struct {
	Version       uint32        `json:"v"`
	Kind          metaCmdKind   `json:"kind"`
	ExpectedToken string        `json:"expected_token,omitempty"`
	Token         string        `json:"token,omitempty"`
	NextState     *ClusterState `json:"next_state,omitempty"`
}

// metaSnapshot is an immutable committed state projection published via
// atomic.Pointer for lock-free local Load after LinearizableWatermark.
type metaSnapshot struct {
	exists       bool
	token        string
	state        *ClusterState
	appliedIndex uint64
	appliedTerm  uint64
}

type casOutcome struct {
	won             bool
	conflict        bool
	checkpointValid bool
	newToken        string
	currentToken    string
}

// MetaRaftStore implements MetadataStore and LeaderAwareStore over an embedded
// 3- or 5-node Safekeeper Raft quorum + local *treedb.DB state projection with
// zero object-store dependency.
//
// Concurrency contract: CompareAndSwap NEVER holds an outer Go mutex across
// Loglet.Append. Deterministic CAS commands are appended concurrently into Raft
// and evaluated atomically inside the single-threaded local apply pipeline
// (StateApplier.Apply), publishing immutable snapshots to atomic.Pointer for
// lock-free Load reads after LinearizableWatermark verification.
type MetaRaftStore struct {
	world            *dst.World
	partitionID      string
	localNodeID      uint64
	peerHTTPAddrs    map[uint64]string
	compactThreshold uint64
	instanceID       uint64

	loglet  *safekeeper.Loglet
	db      *treedb.DB
	ownsDB  bool
	applier *replication.StateApplier

	// snap publishes the latest committed & applied ClusterState lock-free.
	snap atomic.Pointer[metaSnapshot]

	// applyMu serializes local sequential ReadRange + StateApplier.Apply
	// execution (NEVER held across Loglet.Append!).
	applyMu  dst.Mutex
	outcomes map[uint64]casOutcome

	// leaderMu tracks local leadership tenure and cancels leaderCtx on step-down.
	leaderMu        dst.Mutex
	inTenure        bool
	tenure          uint64
	tenureCommitted bool
	tenureTerm      uint64
	leaderCtx       context.Context
	leaderCancel    context.CancelFunc

	propSeq         atomic.Uint64
	lastCompacted   atomic.Uint64
	compactInFlight atomic.Bool

	rootCtx    context.Context
	rootCancel context.CancelFunc
	closed     atomic.Bool
	closedCh   dst.Chan[struct{}]
	closeOnce  dst.Once
	wg         dst.WaitGroup
}

var (
	_ MetadataStore    = (*MetaRaftStore)(nil)
	_ LeaderAwareStore = (*MetaRaftStore)(nil)
)

// NewMetaRaftStore boots or rejoins a Meta-Raft Safekeeper Loglet quorum and
// initializes its local *treedb.DB state projection (zero S3/object-store
// dependency).
func NewMetaRaftStore(ctx context.Context, cfg MetaRaftConfig) (*MetaRaftStore, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	world := dst.Or(cfg.World)
	partID := strings.TrimSpace(cfg.PartitionID)
	if partID == "" {
		partID = DefaultMetaRaftPartitionID
	}

	nodeIDs := append([]uint64(nil), cfg.NodeIDs...)
	if len(nodeIDs) == 0 {
		nodeIDs = []uint64{1, 2, 3}
	}
	if cfg.LocalNodeID != 0 {
		found := false
		for _, id := range nodeIDs {
			if id == cfg.LocalNodeID {
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("%w: local_node_id %d not in node_ids %v", ErrInvalidArgument, cfg.LocalNodeID, nodeIDs)
		}
	}

	var compactThreshold uint64
	switch {
	case cfg.CompactThreshold < 0:
		compactThreshold = 0
	case cfg.CompactThreshold == 0:
		compactThreshold = DefaultMetaRaftCompactThreshold
	default:
		compactThreshold = uint64(cfg.CompactThreshold)
	}

	var (
		db      *treedb.DB
		ownsDB  bool
		applier *replication.StateApplier
		err     error
	)

	dataDir := strings.TrimSpace(cfg.DataDir)
	if cfg.DB != nil {
		db = cfg.DB
	} else if dataDir != "" {
		stateDir := filepath.Join(dataDir, "state")
		if err := os.MkdirAll(stateDir, 0o755); err != nil {
			return nil, fmt.Errorf("controlplane: create metaraft state dir %q: %w", stateDir, err)
		}
		var dbOpts treedb.Options
		if cfg.DBOptions != nil {
			dbOpts = *cfg.DBOptions
		}
		dbOpts.Dir = stateDir
		db, err = treedb.Open(dbOpts)
		if err != nil {
			return nil, fmt.Errorf("controlplane: open metaraft state db %q: %w", stateDir, err)
		}
		ownsDB = true
	}

	cleanupDB := func() {
		if ownsDB && db != nil {
			_ = db.Close()
		}
	}

	initSnap := &metaSnapshot{}
	if db != nil {
		applier, err = replication.NewStateApplier(db, replication.Options{})
		if err != nil {
			cleanupDB()
			return nil, fmt.Errorf("controlplane: init metaraft state applier: %w", err)
		}
		restored, rerr := loadPersistedMetaSnapshot(db, applier, partID)
		if rerr != nil {
			cleanupDB()
			return nil, fmt.Errorf("controlplane: restore metaraft state projection: %w", rerr)
		}
		initSnap = restored
	}

	walFactory := cfg.WALFactory
	var preopenedWALs map[uint64]safekeeper.WALStore
	closePreopenedWALs := func() {
		for _, w := range preopenedWALs {
			_ = w.Close()
		}
	}
	if walFactory == nil && dataDir != "" {
		walRoot := filepath.Join(dataDir, "wal")
		if err := os.MkdirAll(walRoot, 0o755); err != nil {
			cleanupDB()
			return nil, fmt.Errorf("controlplane: create metaraft wal dir %q: %w", walRoot, err)
		}
		openIDs := nodeIDs
		if cfg.LocalNodeID != 0 {
			openIDs = []uint64{cfg.LocalNodeID}
		}
		preopenedWALs = make(map[uint64]safekeeper.WALStore, len(openIDs))
		for _, nid := range openIDs {
			dir := filepath.Join(walRoot, "node-"+strconv.FormatUint(nid, 10))
			if err := os.MkdirAll(dir, 0o755); err != nil {
				closePreopenedWALs()
				cleanupDB()
				return nil, fmt.Errorf("controlplane: create metaraft node wal dir %q: %w", dir, err)
			}
			w, err := safekeeper.OpenDiskWALStore(dir, safekeeper.DiskWALOptions{
				DisableSync: cfg.DisableWALSync,
				World:       world,
			})
			if err != nil {
				closePreopenedWALs()
				cleanupDB()
				return nil, fmt.Errorf("controlplane: open metaraft disk wal %q: %w", dir, err)
			}
			preopenedWALs[nid] = w
		}
		walFactory = func(nodeID uint64) safekeeper.WALStore {
			w := preopenedWALs[nodeID]
			delete(preopenedWALs, nodeID)
			return w
		}
	}

	peerHTTP := make(map[uint64]string, len(cfg.PeerHTTPAddrs))
	for id, u := range cfg.PeerHTTPAddrs {
		trimmed := strings.TrimRight(strings.TrimSpace(u), "/")
		if trimmed == "" {
			continue
		}
		parsed, perr := validateLeaderBaseURL(trimmed)
		if perr != nil {
			closePreopenedWALs()
			cleanupDB()
			return nil, fmt.Errorf("controlplane: invalid peer HTTP URL for node %d (%q): %w", id, trimmed, perr)
		}
		peerHTTP[id] = strings.TrimRight(parsed.String(), "/")
	}

	skCfg := safekeeper.Config{
		PartitionID:      partID,
		Epoch:            DefaultMetaRaftEpoch,
		NodeIDs:          nodeIDs,
		LocalNodeID:      cfg.LocalNodeID,
		TickInterval:     cfg.TickInterval,
		ElectionTick:     cfg.ElectionTick,
		HeartbeatTick:    cfg.HeartbeatTick,
		QuiesceIdleTicks: -1, // Meta-Raft is a single control-plane group and must never quiesce and miss leader death.
		Transport:        cfg.Transport,
		WALFactory:       walFactory,
		PeerAddrs:        cfg.PeerAddrs,
		World:            world,
	}
	loglet, err := safekeeper.NewClusterLoglet(skCfg)
	if err != nil {
		closePreopenedWALs()
		cleanupDB()
		return nil, fmt.Errorf("controlplane: start metaraft safekeeper loglet: %w", err)
	}
	// Close any unused pre-opened WALs (defensive).
	closePreopenedWALs()

	rootCtx, rootCancel := dst.WithCancel(world, context.Background())
	s := &MetaRaftStore{
		world:            world,
		partitionID:      partID,
		localNodeID:      cfg.LocalNodeID,
		peerHTTPAddrs:    peerHTTP,
		compactThreshold: compactThreshold,
		instanceID:       world.Rand().Uint64(),
		loglet:           loglet,
		db:               db,
		ownsDB:           ownsDB,
		applier:          applier,
		outcomes:         make(map[uint64]casOutcome, 64),
		rootCtx:          rootCtx,
		rootCancel:       rootCancel,
		closedCh:         dst.MakeChan[struct{}](world, 0),
	}
	s.snap.Store(initSnap)
	s.lastCompacted.Store(initSnap.appliedIndex)

	// Start single lightweight leadership watcher when running in per-node mode
	// so step-down cancels leaderCtx immediately with zero per-call overhead.
	if cfg.LocalNodeID != 0 {
		watchInterval := cfg.TickInterval
		if watchInterval <= 0 {
			watchInterval = 10 * time.Millisecond
		}
		watchInterval *= 2
		s.wg.Add(1)
		world.Go(func() {
			defer s.wg.Done()
			s.watchLeadershipLoop(watchInterval)
		})
	}

	return s, nil
}

func loadPersistedMetaSnapshot(db *treedb.DB, applier *replication.StateApplier, partitionID string) (*metaSnapshot, error) {
	wm, err := applier.AppliedWatermark(partitionID)
	if err != nil {
		return nil, err
	}
	snap := &metaSnapshot{
		appliedIndex: wm.Index,
		appliedTerm:  wm.Term,
	}

	existsRaw, err := db.Get([]byte(metaExistsDBKey))
	if err != nil {
		if errors.Is(err, treedb.ErrKeyNotFound) {
			return snap, nil
		}
		return nil, err
	}
	if string(existsRaw) != "1" {
		return snap, nil
	}

	tokRaw, err := db.Get([]byte(metaTokenDBKey))
	if err != nil {
		return nil, err
	}
	stateRaw, err := db.Get([]byte(metaStateDBKey))
	if err != nil {
		return nil, err
	}
	var st ClusterState
	if err := json.Unmarshal(stateRaw, &st); err != nil {
		return nil, err
	}
	snap.exists = true
	snap.token = string(tokRaw)
	snap.state = ensureStateMaps(&st)
	return snap, nil
}

func (s *MetaRaftStore) watchLeadershipLoop(interval time.Duration) {
	ticker := s.world.NewTicker(interval)
	defer ticker.Stop()
	for {
		var stop bool
		dst.Select2(s.world,
			dst.OnRecv(s.closedCh, func(_ struct{}, _ bool) { stop = true }),
			dst.OnRecv(ticker.C, func(_ time.Time, _ bool) {
				s.refreshLeadershipState()
			}),
		)
		if stop {
			return
		}
	}
}

func (s *MetaRaftStore) refreshLeadershipState() {
	isLead := s.IsLeader()
	s.leaderMu.Lock()
	defer s.leaderMu.Unlock()
	if isLead {
		if !s.inTenure {
			s.inTenure = true
			s.tenure++
			s.tenureCommitted = false
			s.tenureTerm = 0
			s.leaderCtx, s.leaderCancel = dst.WithCancel(s.world, s.rootCtx)
		}
		return
	}
	if s.inTenure {
		s.inTenure = false
		s.tenureCommitted = false
		s.tenureTerm = 0
		if s.leaderCancel != nil {
			s.leaderCancel()
			s.leaderCancel = nil
			s.leaderCtx = nil
		}
	}
}

// acquireLeaderCtx returns the active leadership tenure context if this node
// is currently the leader (or nil, ErrNotLeader if not leader).
func (s *MetaRaftStore) acquireLeaderCtx() (context.Context, error) {
	if s.closed.Load() {
		return nil, virtuallog.ErrClosed
	}
	if s.localNodeID == 0 {
		return s.rootCtx, nil
	}
	if !s.IsLeader() {
		s.refreshLeadershipState()
		return nil, ErrNotLeader
	}
	s.leaderMu.Lock()
	defer s.leaderMu.Unlock()
	if !s.IsLeader() {
		if s.inTenure {
			s.inTenure = false
			s.tenureCommitted = false
			s.tenureTerm = 0
			if s.leaderCancel != nil {
				s.leaderCancel()
				s.leaderCancel = nil
				s.leaderCtx = nil
			}
		}
		return nil, ErrNotLeader
	}
	if !s.inTenure || s.leaderCtx == nil {
		s.inTenure = true
		s.tenure++
		s.tenureCommitted = false
		s.tenureTerm = 0
		s.leaderCtx, s.leaderCancel = dst.WithCancel(s.world, s.rootCtx)
	}
	return s.leaderCtx, nil
}

// IsLeader reports whether this MetaRaftStore instance currently holds Raft
// leadership for the control-plane metadata quorum.
func (s *MetaRaftStore) IsLeader() bool {
	if s.closed.Load() {
		return false
	}
	lead := s.loglet.LeaderID()
	if lead == 0 {
		return false
	}
	if s.localNodeID == 0 {
		return true
	}
	return lead == s.localNodeID
}

// LeaderID returns the currently known Raft leader node ID (0 if unknown).
func (s *MetaRaftStore) LeaderID() uint64 {
	if s.closed.Load() {
		return 0
	}
	return s.loglet.LeaderID()
}

// LeaderURL returns the configured HTTP base URL of the current Raft leader,
// or "" if no leader is known or PeerHTTPAddrs does not contain the leader.
func (s *MetaRaftStore) LeaderURL() string {
	lead := s.LeaderID()
	if lead == 0 {
		return ""
	}
	return s.peerHTTPAddrs[lead]
}

// WaitLeader blocks until a Meta-Raft quorum leader is elected or ctx expires.
func (s *MetaRaftStore) WaitLeader(ctx context.Context) (uint64, error) {
	if s.closed.Load() {
		return 0, virtuallog.ErrClosed
	}
	return s.loglet.WaitLeader(ctx)
}

// AppliedIndex returns the latest Raft log index applied to the local state
// projection.
func (s *MetaRaftStore) AppliedIndex() uint64 {
	if snap := s.snap.Load(); snap != nil {
		return snap.appliedIndex
	}
	return 0
}

// LeaderTerm verifies active quorum leadership via LinearizableWatermark and
// returns a monotonic leadership tenure token. Fails closed with ErrNotLeader
// if this node is not the active quorum leader or loses quorum.
func (s *MetaRaftStore) LeaderTerm(ctx context.Context) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.closed.Load() {
		return 0, virtuallog.ErrClosed
	}
	if !s.IsLeader() {
		s.refreshLeadershipState()
		return 0, ErrNotLeader
	}

	wm, err := s.loglet.LinearizableWatermark(ctx)
	if err != nil {
		if !s.IsLeader() {
			s.refreshLeadershipState()
			return 0, ErrNotLeader
		}
		return 0, err
	}
	if !s.IsLeader() {
		s.refreshLeadershipState()
		return 0, ErrNotLeader
	}

	s.leaderMu.Lock()
	defer s.leaderMu.Unlock()
	if !s.IsLeader() {
		if s.inTenure {
			s.inTenure = false
			s.tenureCommitted = false
			s.tenureTerm = 0
			if s.leaderCancel != nil {
				s.leaderCancel()
				s.leaderCancel = nil
				s.leaderCtx = nil
			}
		}
		return 0, ErrNotLeader
	}
	if !s.inTenure {
		s.inTenure = true
		s.tenure++
		s.tenureCommitted = false
		s.tenureTerm = wm.Term
		s.leaderCtx, s.leaderCancel = dst.WithCancel(s.world, s.rootCtx)
	} else if s.tenureTerm == 0 && wm.Term > 0 {
		s.tenureTerm = wm.Term
	} else if wm.Term > s.tenureTerm {
		// A higher Raft term committed entries since our tenure began, proving
		// leadership changed hands across a term boundary even if no local CAS
		// committed during the prior tenure. Rotate leaderCtx and bump tenure.
		if s.leaderCancel != nil {
			s.leaderCancel()
		}
		s.tenure++
		s.tenureCommitted = false
		s.tenureTerm = wm.Term
		s.leaderCtx, s.leaderCancel = dst.WithCancel(s.world, s.rootCtx)
	}
	return s.tenure, nil
}

// Load verifies quorum freshness via LinearizableWatermark and returns a deep
// copy of the latest committed ClusterState and its CAS token from the
// lock-free atomic.Pointer projection (catching up local state first if behind).
// Returns (nil, "", ErrNotFound) before the initial bootstrap CAS commits.
func (s *MetaRaftStore) Load(ctx context.Context) (*ClusterState, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if s.closed.Load() {
		return nil, "", virtuallog.ErrClosed
	}

	wm, err := s.loglet.LinearizableWatermark(ctx)
	if err != nil {
		return nil, "", err
	}

	// Lock-free fast path when local state projection is already at or ahead of wm.Index.
	snap := s.snap.Load()
	if snap == nil || snap.appliedIndex < wm.Index {
		if err := s.catchUpTo(ctx, wm.Index); err != nil {
			return nil, "", err
		}
		snap = s.snap.Load()
	}

	if snap == nil || !snap.exists || snap.state == nil {
		return nil, "", ErrNotFound
	}
	return ensureStateMaps(snap.state.Clone()), snap.token, nil
}

// CompareAndSwap encodes {expectedToken, next} into a deterministic Raft
// command envelope and proposes it through Safekeeper Raft WITHOUT holding any
// outer mutex across Loglet.Append. CAS evaluation executes atomically inside
// the single-threaded local apply pipeline (StateApplier.Apply).
func (s *MetaRaftStore) CompareAndSwap(ctx context.Context, expectedToken string, next *ClusterState) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if next == nil {
		return "", fmt.Errorf("%w: next cluster state is nil", ErrInvalidArgument)
	}
	if s.closed.Load() {
		return "", virtuallog.ErrClosed
	}

	leaderCtx, err := s.acquireLeaderCtx()
	if err != nil {
		return "", err
	}

	payload, err := json.Marshal(metaCommand{
		Version:       metaCmdVersionV1,
		Kind:          metaCmdCAS,
		ExpectedToken: expectedToken,
		NextState:     ensureStateMaps(next.Clone()),
	})
	if err != nil {
		return "", fmt.Errorf("controlplane: encode metaraft cas command: %w", err)
	}

	env := replication.CommandEnvelope{
		Version: replication.EnvelopeVersionV1,
		Watermark: replication.Watermark{
			PartitionID: s.partitionID,
			Epoch:       DefaultMetaRaftEpoch,
		},
		IdempotencyKey: s.nextIdempotencyKey("cas"),
		Payload:        payload,
	}

	// Tie proposal cancellation to both caller ctx and active leaderCtx so a
	// deposed leader aborts promptly without spawning goroutines on steady state.
	wm, err := s.appendWithLeaderCtx(ctx, leaderCtx, env)
	if err != nil {
		if s.localNodeID != 0 && !s.IsLeader() {
			s.refreshLeadershipState()
			return "", ErrNotLeader
		}
		return "", err
	}

	if s.localNodeID != 0 {
		s.leaderMu.Lock()
		if s.inTenure {
			s.tenureCommitted = true
			if wm.Term > s.tenureTerm {
				s.tenureTerm = wm.Term
			}
		}
		s.leaderMu.Unlock()
	}

	outcome, err := s.applyAndLookupOutcome(ctx, wm)
	if err != nil {
		return "", err
	}

	s.maybeAutoCompact(ctx, wm.Index)

	if outcome.conflict {
		return "", fmt.Errorf("%w: expected token %q != current token %q", ErrConflict, expectedToken, outcome.currentToken)
	}
	return outcome.newToken, nil
}

func (s *MetaRaftStore) appendWithLeaderCtx(ctx, leaderCtx context.Context, env replication.CommandEnvelope) (replication.Watermark, error) {
	if s.localNodeID == 0 || leaderCtx == nil {
		return s.loglet.Append(ctx, env)
	}
	if ctx.Done() == nil {
		return s.loglet.Append(leaderCtx, env)
	}
	if !dst.Simulated(s.world) {
		propCtx, cancelProp := context.WithCancel(ctx)
		stop := context.AfterFunc(leaderCtx, cancelProp)
		wm, err := s.loglet.Append(propCtx, env)
		stop()
		cancelProp()
		return wm, err
	}
	// Under go-dst-kit simulated World, avoid stdlib context.AfterFunc OS
	// goroutines; join a deterministic dst.World watcher cleanly before return.
	propCtx, cancelProp := dst.WithCancel(s.world, ctx)
	doneWatch := dst.MakeChan[struct{}](s.world, 0)
	watchExited := dst.MakeChan[struct{}](s.world, 1)
	s.world.Go(func() {
		defer watchExited.Send(struct{}{})
		dst.Select2(s.world,
			dst.OnRecv(doneWatch, nil),
			dst.OnDone(leaderCtx, func() { cancelProp() }),
		)
	})
	wm, err := s.loglet.Append(propCtx, env)
	doneWatch.Close()
	watchExited.Recv()
	cancelProp()
	return wm, err
}

func (s *MetaRaftStore) nextIdempotencyKey(prefix string) string {
	seq := s.propSeq.Add(1)
	return prefix + "-" + strconv.FormatUint(s.instanceID, 16) + "-" + strconv.FormatUint(seq, 10)
}

func formatMetaToken(wm replication.Watermark) string {
	return "meta-term-" + strconv.FormatUint(wm.Term, 10) + "-idx-" + strconv.FormatUint(wm.Index, 10)
}

func (s *MetaRaftStore) catchUpTo(ctx context.Context, targetIndex uint64) error {
	if targetIndex == 0 {
		return nil
	}
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	return s.catchUpLocked(ctx, targetIndex)
}

func (s *MetaRaftStore) applyAndLookupOutcome(ctx context.Context, wm replication.Watermark) (casOutcome, error) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()

	if err := s.catchUpLocked(ctx, wm.Index); err != nil {
		return casOutcome{}, err
	}
	if out, ok := s.outcomes[wm.Index]; ok {
		return out, nil
	}
	// Outcome was skipped by a compacted checkpoint or pruned after >4096 entries.
	// If the current committed token equals formatMetaToken(wm), this CAS
	// provably won. Otherwise we MUST NOT fabricate ErrConflict (the CAS may
	// have won and later been superseded prior to the checkpoint); fail closed
	// with an indeterminate error (or ErrNotLeader if deposed) to preserve
	// linearizability.
	wantToken := formatMetaToken(wm)
	snap := s.snap.Load()
	if snap != nil && snap.exists && snap.token == wantToken {
		return casOutcome{won: true, newToken: wantToken}, nil
	}
	if s.localNodeID != 0 && !s.IsLeader() {
		return casOutcome{}, ErrNotLeader
	}
	return casOutcome{}, fmt.Errorf("controlplane: metaraft cas outcome at index %d compacted before local observation", wm.Index)
}

func (s *MetaRaftStore) catchUpLocked(ctx context.Context, targetIndex uint64) error {
	for {
		if s.closed.Load() {
			return virtuallog.ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		cur := s.snap.Load()
		var applied uint64
		if cur != nil {
			applied = cur.appliedIndex
		}
		if applied >= targetIndex {
			return nil
		}

		fromCompactedGap := false
		recs, err := s.loglet.ReadRange(ctx, applied+1, metaRaftReadBatchSize)
		if err != nil {
			if errors.Is(err, safekeeper.ErrCompacted) {
				// Local state lags behind a compacted prefix; read from the
				// first retained entry (checkpoint-carry record) and recover.
				recs, err = s.loglet.ReadRange(ctx, 0, metaRaftReadBatchSize)
				if err != nil {
					return fmt.Errorf("controlplane: metaraft read compacted recovery range: %w", err)
				}
				fromCompactedGap = true
			} else {
				return fmt.Errorf("controlplane: metaraft read range from %d: %w", applied+1, err)
			}
		}

		if len(recs) == 0 {
			// Wait briefly for Raft to apply committed entries locally if
			// targetIndex was obtained from a remote/quorum ReadIndex.
			w := s.world
			t := w.NewTimer(2 * time.Millisecond)
			var waitErr error
			dst.Select3(w,
				dst.OnRecv(t.C, nil),
				dst.OnRecv(s.closedCh, func(_ struct{}, _ bool) { waitErr = virtuallog.ErrClosed }),
				dst.OnDone(ctx, func() { waitErr = ctx.Err() }),
			)
			t.Stop()
			if waitErr != nil {
				return waitErr
			}
			continue
		}

		advanced := false
		for _, rec := range recs {
			if rec.Watermark.Index <= applied {
				continue
			}
			if err := s.applyRecordLocked(ctx, rec, fromCompactedGap); err != nil {
				return err
			}
			fromCompactedGap = false
			applied = rec.Watermark.Index
			advanced = true
		}

		if !advanced && applied < targetIndex {
			w := s.world
			t := w.NewTimer(2 * time.Millisecond)
			var waitErr error
			dst.Select3(w,
				dst.OnRecv(t.C, nil),
				dst.OnRecv(s.closedCh, func(_ struct{}, _ bool) { waitErr = virtuallog.ErrClosed }),
				dst.OnDone(ctx, func() { waitErr = ctx.Err() }),
			)
			t.Stop()
			if waitErr != nil {
				return waitErr
			}
		}
	}
}

func (s *MetaRaftStore) applyRecordLocked(ctx context.Context, rec virtuallog.Record, fromCompactedGap bool) error {
	var cmd metaCommand
	if err := json.Unmarshal(rec.Payload, &cmd); err != nil {
		return fmt.Errorf("controlplane: decode metaraft command at index %d: %w", rec.Watermark.Index, err)
	}

	cur := s.snap.Load()
	if cur == nil {
		cur = &metaSnapshot{}
	}

	env := replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      rec.Watermark,
		IdempotencyKey: rec.IdempotencyKey,
		Payload:        rec.Payload,
	}

	var (
		nextSnap *metaSnapshot
		outcome  casOutcome
	)

	switch cmd.Kind {
	case metaCmdCAS:
		if fromCompactedGap {
			return fmt.Errorf("controlplane: compacted metaraft log gap at index %d resumed on CAS command instead of checkpoint", rec.Watermark.Index)
		}
		matched := (cmd.ExpectedToken == "" && !cur.exists) ||
			(cmd.ExpectedToken != "" && cur.exists && cur.token == cmd.ExpectedToken)
		if matched {
			newToken := formatMetaToken(rec.Watermark)
			nextState := ensureStateMaps(cmd.NextState.Clone())
			if s.applier != nil {
				rawState, err := json.Marshal(nextState)
				if err != nil {
					return fmt.Errorf("controlplane: marshal metaraft state at index %d: %w", rec.Watermark.Index, err)
				}
				if _, err := s.applier.Apply(ctx, env, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
					if err := batch.Set([]byte(metaStateDBKey), rawState); err != nil {
						return nil, err
					}
					if err := batch.Set([]byte(metaTokenDBKey), []byte(newToken)); err != nil {
						return nil, err
					}
					if err := batch.Set([]byte(metaExistsDBKey), []byte("1")); err != nil {
						return nil, err
					}
					return []byte(newToken), nil
				}); err != nil {
					return fmt.Errorf("controlplane: apply metaraft cas at index %d: %w", rec.Watermark.Index, err)
				}
			}
			nextSnap = &metaSnapshot{
				exists:       true,
				token:        newToken,
				state:        nextState,
				appliedIndex: rec.Watermark.Index,
				appliedTerm:  rec.Watermark.Term,
			}
			outcome = casOutcome{
				won:      true,
				newToken: newToken,
			}
		} else {
			if s.applier != nil {
				if _, err := s.applier.Apply(ctx, env, func(_ treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
					return nil, nil
				}); err != nil {
					return fmt.Errorf("controlplane: apply metaraft conflict noop at index %d: %w", rec.Watermark.Index, err)
				}
			}
			nextSnap = &metaSnapshot{
				exists:       cur.exists,
				token:        cur.token,
				state:        cur.state,
				appliedIndex: rec.Watermark.Index,
				appliedTerm:  rec.Watermark.Term,
			}
			outcome = casOutcome{
				conflict:     true,
				currentToken: cur.token,
			}
		}

	case metaCmdCheckpoint:
		if fromCompactedGap {
			if cmd.NextState == nil || cmd.Token == "" {
				return fmt.Errorf("controlplane: compacted metaraft log gap at index %d has incomplete checkpoint", rec.Watermark.Index)
			}
			nextState := ensureStateMaps(cmd.NextState.Clone())
			if s.applier != nil {
				rawState, err := json.Marshal(nextState)
				if err != nil {
					return fmt.Errorf("controlplane: marshal metaraft checkpoint state at index %d: %w", rec.Watermark.Index, err)
				}
				if _, err := s.applier.Apply(ctx, env, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
					if err := batch.Set([]byte(metaStateDBKey), rawState); err != nil {
						return nil, err
					}
					if err := batch.Set([]byte(metaTokenDBKey), []byte(cmd.Token)); err != nil {
						return nil, err
					}
					if err := batch.Set([]byte(metaExistsDBKey), []byte("1")); err != nil {
						return nil, err
					}
					return []byte(cmd.Token), nil
				}); err != nil {
					return fmt.Errorf("controlplane: apply metaraft checkpoint install at index %d: %w", rec.Watermark.Index, err)
				}
			}
			nextSnap = &metaSnapshot{
				exists:       true,
				token:        cmd.Token,
				state:        nextState,
				appliedIndex: rec.Watermark.Index,
				appliedTerm:  rec.Watermark.Term,
			}
			outcome = casOutcome{checkpointValid: true}
		} else {
			valid := cur.exists && cur.token == cmd.Token
			if s.applier != nil {
				if _, err := s.applier.Apply(ctx, env, func(_ treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
					return nil, nil
				}); err != nil {
					return fmt.Errorf("controlplane: apply metaraft checkpoint noop at index %d: %w", rec.Watermark.Index, err)
				}
			}
			nextSnap = &metaSnapshot{
				exists:       cur.exists,
				token:        cur.token,
				state:        cur.state,
				appliedIndex: rec.Watermark.Index,
				appliedTerm:  rec.Watermark.Term,
			}
			outcome = casOutcome{checkpointValid: valid}
		}

	default:
		return fmt.Errorf("controlplane: unknown metaraft command kind %q at index %d", cmd.Kind, rec.Watermark.Index)
	}

	s.snap.Store(nextSnap)
	s.outcomes[rec.Watermark.Index] = outcome
	if len(s.outcomes) > metaRaftMaxOutcomes && rec.Watermark.Index > metaRaftMaxOutcomes {
		cutoff := rec.Watermark.Index - metaRaftMaxOutcomes
		for idx := range s.outcomes {
			if idx < cutoff {
				delete(s.outcomes, idx)
			}
		}
	}
	return nil
}

func (s *MetaRaftStore) maybeAutoCompact(ctx context.Context, appliedIdx uint64) {
	if s.compactThreshold == 0 || appliedIdx <= 1 {
		return
	}
	last := s.lastCompacted.Load()
	if appliedIdx <= last || appliedIdx-last < s.compactThreshold {
		return
	}
	if !s.IsLeader() {
		return
	}
	// Best-effort compaction; errors are non-fatal for the just-committed CAS.
	_ = s.Compact(ctx)
}

// Compact appends a full-state checkpoint-carry record into the Meta-Raft log
// and calls Loglet.CompactBefore strictly before the checkpoint entry so
// lagging or newly restarted followers can always catch up across the compacted
// prefix without an external object store.
func (s *MetaRaftStore) Compact(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return virtuallog.ErrClosed
	}
	if !s.compactInFlight.CompareAndSwap(false, true) {
		return nil
	}
	defer s.compactInFlight.Store(false)

	leaderCtx, err := s.acquireLeaderCtx()
	if err != nil {
		return err
	}

	snap := s.snap.Load()
	if snap == nil || !snap.exists || snap.state == nil || snap.appliedIndex <= 1 {
		return nil
	}

	payload, err := json.Marshal(metaCommand{
		Version:   metaCmdVersionV1,
		Kind:      metaCmdCheckpoint,
		Token:     snap.token,
		NextState: ensureStateMaps(snap.state.Clone()),
	})
	if err != nil {
		return fmt.Errorf("controlplane: encode metaraft checkpoint: %w", err)
	}

	env := replication.CommandEnvelope{
		Version: replication.EnvelopeVersionV1,
		Watermark: replication.Watermark{
			PartitionID: s.partitionID,
			Epoch:       DefaultMetaRaftEpoch,
		},
		IdempotencyKey: s.nextIdempotencyKey("ckpt"),
		Payload:        payload,
	}

	wm, err := s.appendWithLeaderCtx(ctx, leaderCtx, env)
	if err != nil {
		return err
	}

	outcome, err := s.applyAndLookupOutcome(ctx, wm)
	if err != nil {
		return err
	}
	if !outcome.checkpointValid || wm.Index <= 1 {
		// Another CAS landed concurrently before our checkpoint; skip truncating
		// at this stale checkpoint and let a subsequent compaction handle it.
		return nil
	}

	compactUpTo := wm.Index - 1
	if compactUpTo <= s.lastCompacted.Load() {
		return nil
	}
	if err := s.loglet.CompactBefore(ctx, compactUpTo); err != nil {
		if errors.Is(err, safekeeper.ErrCompacted) {
			s.lastCompacted.Store(compactUpTo)
			return nil
		}
		return fmt.Errorf("controlplane: metaraft compact before %d: %w", compactUpTo, err)
	}
	s.lastCompacted.Store(compactUpTo)
	return nil
}

// Close shuts down the leadership watcher, underlying Safekeeper Loglet, and
// owned local *treedb.DB cleanly with zero goroutine leaks.
func (s *MetaRaftStore) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		s.rootCancel()
		s.closedCh.Close()

		s.leaderMu.Lock()
		s.inTenure = false
		if s.leaderCancel != nil {
			s.leaderCancel()
			s.leaderCancel = nil
			s.leaderCtx = nil
		}
		s.leaderMu.Unlock()

		s.wg.Wait()

		var errs []error
		if s.loglet != nil {
			if err := s.loglet.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if s.ownsDB && s.db != nil {
			if err := s.db.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		closeErr = errors.Join(errs...)
	})
	return closeErr
}
