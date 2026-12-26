package node

import (
	"context"
	"crypto/rand"
	stdsql "database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/objstore"
	"treedb.dev/replication"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	kvKeyPrefix             = "kv/"
	followSealPollInterval  = 20 * time.Millisecond
	defaultFollowSealWait   = 15 * time.Second
	defaultObjDialTimeout   = 5 * time.Second
	defaultObjHeaderTimeout = 30 * time.Second
)

type managedPartition struct {
	mu                sync.Mutex
	partID            string
	tier              controlplane.Tier
	epoch             uint64
	role              virtuallog.Role
	dbDir             string
	prefix            string
	host              *virtuallog.PartitionHost
	safekeeperAddrs   []string
	safekeeperNodeIDs []string
	pendingNextLoglet virtuallog.Loglet
	pendingNextEpoch  uint64
	pendingCutEpoch   uint64
	pendingReplay     bool
	retiredLoglets    []virtuallog.Loglet

	// Heartbeat metrics are strictly isolated from mp.mu so long-running admin
	// operations (CheckpointCut, DemoteToCold, PromoteToHot) never stall node
	// heartbeats.
	writeCount        atomic.Uint64
	lastWriteUnixNano atomic.Int64
	metricsMu         sync.Mutex
	lastReportWrites  uint64
	lastReportTime    time.Time
}

func (mp *managedPartition) recordWrite() {
	if mp == nil {
		return
	}
	mp.writeCount.Add(1)
	mp.lastWriteUnixNano.Store(time.Now().UTC().UnixNano())
}

// KVWriteResponse is returned by PUT /kv/{key} and DELETE /kv/{key}.
type KVWriteResponse struct {
	Watermark replication.Watermark `json:"watermark"`
	Duplicate bool                  `json:"duplicate,omitempty"`
}

// NodeStatus is returned by GET /admin/status and epoch-transition endpoints.
type NodeStatus struct {
	NodeID         uint64                 `json:"node_id"`
	OwnerID        string                 `json:"owner_id"`
	Mode           Mode                   `json:"mode"`
	Role           virtuallog.Role        `json:"role"`
	PartitionID    string                 `json:"partition_id"`
	Epoch          uint64                 `json:"epoch"`
	Watermark      replication.Watermark  `json:"watermark"`
	HTTPAddr       string                 `json:"http_addr"`
	NativeAddr     string                 `json:"native_addr,omitempty"`
	PGAddr         string                 `json:"pg_addr,omitempty"`
	MongoAddr      string                 `json:"mongo_addr,omitempty"`
	RaftAddr       string                 `json:"raft_addr,omitempty"`
	P2PSnapshotURL string                 `json:"p2p_snapshot_url,omitempty"`
	P2PRestoredWM  *replication.Watermark `json:"p2p_restored_watermark,omitempty"`
}

// CheckpointResponse is returned by POST /admin/checkpoint.
type CheckpointResponse struct {
	Manifest  *objstore.SnapshotManifest `json:"manifest"`
	ETag      string                     `json:"etag"`
	Watermark replication.Watermark      `json:"watermark"`
}

type epochTransitionRequest struct {
	NextEpoch   uint64 `json:"next_epoch"`
	WaitForSeal *bool  `json:"wait_for_seal,omitempty"`
}

// ErrDataDirLocked is returned when another live Node already holds the
// exclusive data-directory lock (<data-dir>/NODE.LOCK).
var ErrDataDirLocked = errors.New("node: data directory is already locked")

// Node is a runnable TreeDB cluster daemon supporting ModeSelfHosted (zero S3),
// ModeCloudHot (disaggregated Safekeeper pool + S3), and ModeCloudCold (S3 CAS).
type Node struct {
	cfg              NodeConfig
	tls              *nodeTLSState
	locality         controlplane.Locality
	clock            *hlc.Clock
	clockSourceName  string
	clockCloser      io.Closer
	offsetMonitor    *hlc.OffsetMonitor
	clockFenced      *atomic.Bool
	peerClockMu      sync.Mutex
	peerClockStarted bool
	dbDir            string
	dataLock         *os.File
	bootNonce        string
	reqSeq           atomic.Uint64
	raftTransport    *tcp.TCPTransport
	p2pSrv           *tcp.P2PSnapshotServer
	objBackend       objstore.Backend
	host             *virtuallog.PartitionHost
	queryOnly        *QueryOnlyHostManager
	queryRangeCache  *rangedir.RangeCache
	branchMgr        *controlplane.PITRBranchManager
	asyncCRDT        *nodeAsyncCRDT
	p2pRestoredWM    *replication.Watermark

	cpClient            *controlplane.Client
	forwardClient       *http.Client
	maxForwardRespBytes int64
	routeMu             sync.RWMutex
	routeCache          map[string]cachedRoute
	peerHTTPAddrs       map[uint64]string

	collMu     sync.Mutex
	collStates map[*treedb.DB]*dbCollectionState
	protocols  *gateway.ProtocolServers

	partsMu    sync.RWMutex
	partitions map[string]*managedPartition
	mounting   map[string]bool

	httpLn     net.Listener
	httpSrv    *http.Server
	baseCtx    context.Context
	baseCancel context.CancelFunc
	bgWG       sync.WaitGroup

	adminMu        sync.Mutex
	closed         bool
	localSnapETag  string
	retiredLoglets []virtuallog.Loglet

	closeOnce sync.Once
	closeErr  error
}

// NewNode initializes storage, durability loglets, optional P2P snapshot
// server/bootstrap, PartitionHost, and the HTTP KV + Admin API.
func NewNode(ctx context.Context, cfg NodeConfig) (*Node, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	normCfg, err := cfg.withDefaultsAndValidate()
	if err != nil {
		return nil, err
	}
	locality, clockRes, err := initNodeLocalityAndClock(normCfg)
	if err != nil {
		return nil, err
	}
	closeClockOnErr := true
	defer func() {
		if closeClockOnErr && clockRes != nil {
			_ = clockRes.Close()
		}
	}()
	if err := os.MkdirAll(normCfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("node: create data dir %q: %w", normCfg.DataDir, err)
	}

	tlsState, err := initNodeTLS(normCfg)
	if err != nil {
		return nil, err
	}

	// Acquire an exclusive non-blocking lock on <data-dir>/NODE.LOCK BEFORE
	// inspecting or resetting <data-dir>/db so a second daemon started against
	// the same data directory fails immediately without touching live state.
	dataLock, err := lockDataDir(normCfg.DataDir)
	if err != nil {
		_ = tlsState.Close()
		return nil, err
	}

	var nonceBuf [8]byte
	if _, err := rand.Read(nonceBuf[:]); err != nil {
		_ = unlockDataDir(dataLock)
		_ = tlsState.Close()
		return nil, fmt.Errorf("node: generate boot nonce: %w", err)
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	var cpClient *controlplane.Client
	if normCfg.ControlPlaneURL != "" {
		cpClient, err = controlplane.NewClient(normCfg.ControlPlaneURL, controlplane.ClientConfig{
			HTTPClient: tlsState.controlPlaneHTTPClient(5 * time.Second),
			Timeout:    5 * time.Second,
		})
		if err != nil {
			baseCancel()
			_ = unlockDataDir(dataLock)
			_ = tlsState.Close()
			return nil, fmt.Errorf("node: init controlplane client: %w", err)
		}
	}

	peerHTTPInit := make(map[uint64]string, len(normCfg.PeerHTTPAddrs))
	for id, addr := range normCfg.PeerHTTPAddrs {
		peerHTTPInit[id] = addr
	}
	n := &Node{
		cfg:             normCfg,
		tls:             tlsState,
		locality:        locality,
		clock:           clockRes.clock,
		clockSourceName: clockRes.sourceName,
		clockCloser:     clockRes,
		offsetMonitor:   clockRes.offsetMonitor,
		clockFenced:     clockRes.clockFenced,
		dataLock:        dataLock,
		bootNonce:       hex.EncodeToString(nonceBuf[:]),
		cpClient:        cpClient,
		forwardClient:   tlsState.forwardHTTPClient(),
		routeCache:      make(map[string]cachedRoute),
		peerHTTPAddrs:   peerHTTPInit,
		collStates:      make(map[*treedb.DB]*dbCollectionState),
		partitions:      make(map[string]*managedPartition),
		mounting:        make(map[string]bool),
		baseCtx:         baseCtx,
		baseCancel:      baseCancel,
	}
	closeClockOnErr = false

	cleanup := true
	defer func() {
		if cleanup {
			baseCancel()
			if n.protocols != nil {
				_ = n.protocols.Close(context.Background())
			}
			if n.httpLn != nil {
				_ = n.httpLn.Close()
			}
			if n.p2pSrv != nil {
				_ = n.p2pSrv.Close(context.Background())
			}
			_ = n.closeAllCollectionStates()
			if n.asyncCRDT != nil {
				_ = n.asyncCRDT.Close()
			}
			if n.queryOnly != nil {
				_ = n.queryOnly.Close()
			}
			if n.host != nil {
				_ = n.host.Close()
			}
			if n.raftTransport != nil {
				_ = n.raftTransport.Close()
			}
			if n.clockCloser != nil {
				_ = n.clockCloser.Close()
				n.clockCloser = nil
			}
			if n.tls != nil {
				_ = n.tls.Close()
			}
			if n.dataLock != nil {
				_ = unlockDataDir(n.dataLock)
				n.dataLock = nil
			}
		}
	}()

	protoCfg := gateway.ProtocolConfig{
		NativeAddr: normCfg.NativeAddr,
		PGAddr:     normCfg.PGAddr,
		MongoAddr:  normCfg.MongoAddr,
		TLSConfig:  n.tls.protocolServerTLS(),
	}

	if normCfg.Role == RoleQueryOnly {
		if strings.TrimSpace(normCfg.QueryDatabase) != "" && normCfg.QueryPerRangePrefix {
			return nil, fmt.Errorf("%w: query_database cannot be combined with query_per_range_prefix", virtuallog.ErrInvalidConfig)
		}
		// Stateless --role=query-only worker: mounts S3/R2 manifests lazily via
		// QueryOnlyHostManager + NodeColdCache with ZERO Raft transport, ZERO
		// PartitionHost, and ZERO local WAL writes.
		backend, err := buildObjstoreBackend(normCfg.S3)
		if err != nil {
			return nil, err
		}
		n.objBackend = backend
		rc := rangedir.NewRangeCache(nil)
		if err := rc.ReplaceAll([]rangedir.RangeDescriptor{{RangeID: 1, RangeEpoch: 1}}); err != nil {
			return nil, fmt.Errorf("node: init query-only range cache: %w", err)
		}
		qo, err := NewQueryOnlyHostManager(ctx, QueryOnlyConfig{
			NodeID:         normCfg.ControlPlaneNodeID,
			Database:       normCfg.QueryDatabase,
			Backend:        backend,
			Prefix:         normCfg.S3.Prefix,
			PerRangePrefix: normCfg.QueryPerRangePrefix,
			LocalCacheDir:  filepath.Join(normCfg.DataDir, "query-only-cache"),
			RangeCache:     rc,
			MaxStaleness:   normCfg.QueryMaxStaleness,
		})
		if err != nil {
			return nil, fmt.Errorf("node: init query-only host manager: %w", err)
		}
		n.queryRangeCache = rc
		n.queryOnly = qo
	} else if normCfg.isDynamicControlPlane() {
		if normCfg.S3.Endpoint != "" || normCfg.S3.FSDir != "" {
			backend, err := buildObjstoreBackend(normCfg.S3)
			if err != nil {
				return nil, err
			}
			n.objBackend = backend
		}
	} else {
		dbDir := filepath.Join(normCfg.DataDir, "db")
		n.dbDir = dbDir

		switch normCfg.Mode {
		case ModeSelfHosted:
			transport, err := tcp.NewTCPTransport(tcp.TCPConfig{
				ListenAddr:         normCfg.RaftAddr,
				Peers:              filterRemotePeers(normCfg.NodeID, normCfg.Peers),
				TLSConfig:          n.tls.raftServerTLS(),
				GetClientTLSConfig: n.tls.raftClientTLSFactory(),
				PeerAuthorizer:     n.tls.raftAuthorizer(),
			})
			if err != nil {
				return nil, fmt.Errorf("node: start tcp raft transport: %w", err)
			}
			n.raftTransport = transport

			if !normCfg.DisableP2PSnapshot {
				fsBackend, err := objstore.NewFSBackend(normCfg.SnapshotDir)
				if err != nil {
					return nil, fmt.Errorf("node: open local snapshot dir %q: %w", normCfg.SnapshotDir, err)
				}
				n.objBackend = fsBackend

				p2pSrv, err := tcp.NewP2PSnapshotServer(tcp.P2PSnapshotServerConfig{
					ListenAddr:         normCfg.P2PAddr,
					Backend:            fsBackend,
					AllowWrites:        false,
					TLSConfig:          n.tls.p2pServerTLS(),
					AllowedClientRoles: n.tls.p2pAllowedRoles(),
				})
				if err != nil {
					return nil, fmt.Errorf("node: start p2p snapshot server: %w", err)
				}
				n.p2pSrv = p2pSrv
			}

			if normCfg.P2PSnapshotURL != "" {
				empty, err := isDirMissingOrEmpty(dbDir)
				if err != nil {
					return nil, fmt.Errorf("node: inspect db dir %q: %w", dbDir, err)
				}
				if empty {
					wm, restored, err := bootstrapFromP2PSnapshot(ctx, normCfg.P2PSnapshotURL, normCfg.S3.Prefix, dbDir, n.objBackend, n.tls.p2pHTTPClient())
					if err != nil {
						return nil, err
					}
					if restored {
						wmCopy := wm
						n.p2pRestoredWM = &wmCopy
					}
				}
			}

		case ModeCloudHot, ModeCloudCold:
			backend, err := buildObjstoreBackend(normCfg.S3)
			if err != nil {
				return nil, err
			}
			n.objBackend = backend
		}

		// In ModeSelfHosted, PartitionHost opens the local dbDir directly
		// (AllowNoSnapshotBackend: true) so restarts with existing local state and
		// P2P-bootstrapped directories work seamlessly without InstallSnapshotCut
		// rejecting a non-empty dbDir; Checkpoint exports directly to n.objBackend
		// served by the local P2PSnapshotServer.
		hostBackend := n.objBackend
		allowNoSnap := n.objBackend == nil
		if normCfg.Mode == ModeSelfHosted {
			hostBackend = nil
			allowNoSnap = true
		}

		// Determine whether the restored snapshot or existing local DB sits at a
		// predecessor epoch (< normCfg.Epoch) BEFORE clearing any stale cloud-mode
		// dbDir cache.
		baseEpoch, err := detectBaseEpoch(ctx, normCfg, dbDir, hostBackend)
		if err != nil {
			return nil, fmt.Errorf("node: detect base epoch: %w", err)
		}

		// In cloud modes (ModeCloudHot / ModeCloudCold), dbDir is a disposable local
		// cache materialized from the remote snapshot + durable WAL. Clear any
		// pre-existing non-empty dbDir before OpenPartitionHost/OpenReplicaHost so
		// InstallSnapshotCutWithPrefix (which requires an empty target directory)
		// cleanly restores the authoritative remote snapshot + ETag fence (or starts
		// fresh for full WAL replay when no manifest exists yet).
		if hostBackend != nil {
			if err := prepareCloudDBDir(ctx, hostBackend, normCfg.S3.Prefix, dbDir); err != nil {
				return nil, err
			}
		}

		host, err := n.openHostWithRecovery(ctx, normCfg, dbDir, hostBackend, allowNoSnap, baseEpoch)
		if err != nil {
			return nil, fmt.Errorf("node: open partition host: %w", err)
		}
		n.host = host

		initialTier := controlplane.TierSelfHosted
		switch normCfg.Mode {
		case ModeCloudHot:
			initialTier = controlplane.TierHot
		case ModeCloudCold:
			initialTier = controlplane.TierCold
		}
		n.partitions[normCfg.PartitionID] = &managedPartition{
			partID:          normCfg.PartitionID,
			tier:            initialTier,
			epoch:           normCfg.Epoch,
			role:            normCfg.Role,
			dbDir:           dbDir,
			prefix:          normCfg.S3.Prefix,
			host:            host,
			safekeeperAddrs: append([]string(nil), normCfg.SafekeeperAddrs...),
			lastReportTime:  time.Now(),
		}
	}

	// For dynamic control-plane compute nodes, reclaim any orphaned mount-*
	// directories left behind by a prior crash/SIGKILL (while preserving
	// mount_meta.json) under NODE.LOCK before restoring assigned partitions.
	if normCfg.Role != RoleQueryOnly && normCfg.isDynamicControlPlane() {
		n.reclaimStaleMountDirs()
	}

	// For dynamic control-plane compute nodes, restore any already-assigned
	// active partitions BEFORE listening/registering as healthy so a fast
	// restart after SIGKILL never revives an empty node while still primary or
	// warm standby in control-plane metadata.
	initialRestored := true
	if normCfg.Role != RoleQueryOnly && normCfg.isDynamicControlPlane() && n.cpClient != nil {
		restoreCtx, restoreCancel := context.WithTimeout(ctx, 10*time.Second)
		reachable, rerr := n.restoreAssignedPartitions(restoreCtx)
		restoreCancel()
		if rerr != nil {
			if reachable {
				// Control plane was reachable and explicitly listed partitions
				// assigned to this node that could not be restored: fail closed
				// so the node does not revive healthy without its assigned data.
				n.closeManagedPartitions()
				return nil, fmt.Errorf("node: restore assigned partitions on startup: %w", rerr)
			}
			// Control plane was not reachable yet (e.g. startup ordering race):
			// defer registration/heartbeats until restore succeeds.
			initialRestored = false
		}
	}

	// Opt-in PITR/zero-copy BranchManager for SQL CLONE DATABASE over pgwire:
	// enabled strictly when --objstore / S3Config is configured (never on
	// zero-S3 bare-metal ModeSelfHosted).
	if normCfg.Role != RoleQueryOnly && (strings.TrimSpace(normCfg.S3.Endpoint) != "" || strings.TrimSpace(normCfg.S3.FSDir) != "") {
		var branchBackend objstore.Backend
		if normCfg.Mode != ModeSelfHosted && n.objBackend != nil {
			branchBackend = n.objBackend
		} else {
			branchBackend, err = buildObjstoreBackend(normCfg.S3)
			if err != nil {
				n.closeManagedPartitions()
				return nil, fmt.Errorf("node: init branch manager objstore backend: %w", err)
			}
		}
		bm, berr := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
			Backend:        branchBackend,
			Prefix:         normCfg.S3.Prefix,
			LazyLoad:       true,
			RefreshOnClone: true,
		})
		if berr != nil {
			n.closeManagedPartitions()
			return nil, fmt.Errorf("node: init branch manager: %w", berr)
		}
		n.branchMgr = bm
		protoCfg.BranchManager = bm
	}

	if normCfg.AsyncCRDT.Region != "" {
		ac, aerr := newNodeAsyncCRDT(normCfg.AsyncCRDT, normCfg.NodeID, normCfg.DataDir, normCfg.DisableWALSync, n.clock, n.forwardClient, normCfg.MaxBodyBytes)
		if aerr != nil {
			n.closeManagedPartitions()
			return nil, aerr
		}
		n.asyncCRDT = ac
	}

	httpLn, err := net.Listen("tcp", normCfg.HTTPAddr)
	if err != nil {
		n.closeManagedPartitions()
		return nil, fmt.Errorf("node: listen http %q: %w", normCfg.HTTPAddr, err)
	}
	httpLn = n.tls.wrapListener(httpLn)
	n.httpLn = httpLn

	protocols, err := gateway.StartProtocolServers(ctx, (*nodeGatewayProvider)(n), protoCfg)
	if err != nil {
		n.closeManagedPartitions()
		return nil, fmt.Errorf("node: start protocol servers: %w", err)
	}
	n.protocols = protocols

	mux := http.NewServeMux()
	// Phase 1 KV & Admin routes
	mux.HandleFunc("/healthz", n.handleHealthz)
	mux.HandleFunc("/kv/", n.rejectClockFenced(n.handleKV))
	mux.HandleFunc("/admin/promote", n.handleAdminPromote)
	mux.HandleFunc("/admin/follow-epoch", n.handleAdminFollowEpoch)
	mux.HandleFunc("/admin/checkpoint", n.handleAdminCheckpoint)
	mux.HandleFunc("/admin/status", n.handleAdminStatus)
	mux.HandleFunc("/admin/transfer-leader", n.handleTransferLeader)
	mux.HandleFunc("/admin/drain", n.handleDrainNode)

	// Unified multi-protocol gateway internal forwarding endpoint
	mux.HandleFunc(gateway.ForwardHTTPPath, n.rejectClockFenced(protocols.Router().HandleGatewayForwardHTTP))

	// Phase 2 Jepsen-wire-compatible HTTP/JSON data API
	mux.HandleFunc("/v1/health", n.handleV1Health)
	mux.HandleFunc("/v1/kv/read", n.rejectClockFenced(n.handleJepsenRead))
	mux.HandleFunc("/v1/kv/write", n.rejectClockFenced(n.rejectQueryOnlyWrite(n.handleJepsenWrite)))
	mux.HandleFunc("/v1/kv/delete", n.rejectClockFenced(n.rejectQueryOnlyWrite(n.handleJepsenDelete)))
	mux.HandleFunc("/v1/kv/cas", n.rejectClockFenced(n.rejectQueryOnlyWrite(n.handleJepsenCAS)))
	mux.HandleFunc("/v1/txn/append", n.rejectClockFenced(n.rejectQueryOnlyWrite(n.handleJepsenTxnAppend)))

	// Stateless query-only analytical & hybrid search HTTP/JSON API
	mux.HandleFunc("/v1/query/plan", n.handleV1QueryPlan)
	mux.HandleFunc("/v1/query/hybrid", n.handleV1QueryHybrid)

	// Opt-in async active-active CRDT HTTP/JSON API
	mux.HandleFunc("/v1/async-crdt/write", n.rejectClockFenced(n.rejectQueryOnlyWrite(n.handleV1AsyncCRDTWrite)))
	mux.HandleFunc("/v1/async-crdt/replicate", n.rejectQueryOnlyWrite(n.handleV1AsyncCRDTReplicate))
	mux.HandleFunc("/v1/async-crdt/merkle", n.rejectQueryOnlyWrite(n.handleV1AsyncCRDTMerkle))
	mux.HandleFunc("/v1/async-crdt/stats", n.handleV1AsyncCRDTStats)

	// Phase 2 Control Plane Node Admin API
	mux.HandleFunc("/v1/admin/mount", n.rejectQueryOnlyWrite(n.handleV1AdminMount))
	mux.HandleFunc("/v1/admin/promote-replica", n.handleV1AdminPromoteReplica)
	mux.HandleFunc("/v1/admin/follow-epoch", n.handleV1AdminFollowEpoch)
	mux.HandleFunc("/v1/admin/demote-to-cold", n.handleV1AdminDemoteToCold)
	mux.HandleFunc("/v1/admin/promote-to-hot", n.handleV1AdminPromoteToHot)
	mux.HandleFunc("/v1/admin/remove-replica", n.handleV1AdminRemoveReplica)
	mux.HandleFunc("/v1/admin/checkpoint-cut", n.handleV1AdminCheckpointCut)
	mux.HandleFunc("/v1/admin/update-safekeepers", n.handleV1AdminUpdateSafekeepers)
	mux.HandleFunc("/v1/admin/transfer-leader", n.handleV1AdminTransferLeader)
	mux.HandleFunc("/v1/admin/drain", n.handleV1AdminDrain)

	n.httpSrv = &http.Server{
		Handler:           n.tls.wrapNodeHTTP(mux),
		ReadHeaderTimeout: normCfg.ReadHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}

	go func() {
		_ = n.httpSrv.Serve(httpLn)
	}()

	if n.cpClient != nil {
		n.startControlPlaneHeartbeat(initialRestored)
	}
	n.ensurePeerClockMonitorStarted()
	n.startAsyncCRDTLoops()

	cleanup = false
	return n, nil
}

// BranchManager returns the node's opt-in PITRBranchManager when --objstore /
// S3Config is configured on an OLTP node, or nil on zero-S3 deployments.
func (n *Node) BranchManager() *controlplane.PITRBranchManager {
	if n == nil {
		return nil
	}
	return n.branchMgr
}

func (n *Node) closeManagedPartitions() {
	n.partsMu.Lock()
	managed := make([]*managedPartition, 0, len(n.partitions))
	for k, mp := range n.partitions {
		if mp != nil {
			managed = append(managed, mp)
		}
		delete(n.partitions, k)
	}
	n.partsMu.Unlock()
	for _, mp := range managed {
		mp.mu.Lock()
		var closeErr error
		if mp.host != nil {
			mp.host.StopTailing()
			_ = n.closeCollectionStateForDB(mp.host.DB())
			closeErr = mp.host.Close()
		}
		for _, l := range mp.retiredLoglets {
			if l != nil {
				_ = l.Close()
			}
		}
		mp.retiredLoglets = nil
		if mp.pendingNextLoglet != nil {
			_ = mp.pendingNextLoglet.Close()
			mp.pendingNextLoglet = nil
		}
		if n.cfg.isDynamicControlPlane() &&
			(closeErr == nil || errors.Is(closeErr, virtuallog.ErrClosed)) &&
			strings.HasPrefix(filepath.Base(mp.dbDir), "mount-") {
			n.reclaimPartitionDir(mp.dbDir)
		}
		mp.mu.Unlock()
	}
}

// restoreAssignedPartitions queries Control Plane for active partitions
// currently assigned to this node (as Primary or Warm Standby) and mounts each
// before the node registers/heartbeats as healthy. Returns reachable=true once
// ListPartitions contacted Control Plane successfully.
func (n *Node) restoreAssignedPartitions(ctx context.Context) (reachable bool, err error) {
	if n.cpClient == nil {
		return false, nil
	}
	parts, err := n.cpClient.ListPartitions(ctx)
	if err != nil {
		if errors.Is(err, controlplane.ErrNotFound) {
			return true, nil
		}
		return false, err
	}
	selfID := n.cfg.ControlPlaneNodeID
	for _, p := range parts {
		if p == nil {
			continue
		}

		// Handle restarted primary during an in-flight tier migration so
		// ReconcileOnce can resume cleanly instead of looping on ErrNotFound.
		if p.State == controlplane.PartitionMigrating &&
			(p.PendingAction == controlplane.ActionMigrateTier || (p.PendingAction == "" && p.TargetTier != "")) &&
			p.PrimaryNodeID == selfID {
			meta, _, metaErr := n.loadMountMeta(p.PartitionID)
			if metaErr != nil {
				return true, fmt.Errorf("load mount meta for migrating partition %q: %w", p.PartitionID, metaErr)
			}
			prefix := n.partitionPrefix(p.PartitionID, meta.ObjstorePrefix)
			targetEpoch := p.PendingEpoch
			if targetEpoch <= p.Epoch {
				targetEpoch = p.Epoch + 1
			}

			switch p.TargetTier {
			case controlplane.TierCold:
				coldReady, cerr := n.isColdEpochActiveInObjStore(ctx, prefix, targetEpoch)
				if cerr != nil {
					return true, fmt.Errorf("check cold target epoch %d for migrating partition %q: %w", targetEpoch, p.PartitionID, cerr)
				}
				if coldReady {
					if _, merr := n.AdminMount(ctx, AdminMountRequest{
						PartitionID: p.PartitionID,
						Epoch:       targetEpoch,
						Tier:        controlplane.TierCold,
						Role:        virtuallog.RolePrimary,
						Prefix:      prefix,
					}); merr != nil {
						return true, fmt.Errorf("restore migrated cold partition %q at epoch %d: %w", p.PartitionID, targetEpoch, merr)
					}
					continue
				}
				// Target cold epoch not created yet: mount source Hot epoch so
				// ReconcileOnce can complete DemoteToCold cleanly.
				skAddrs, rerr := n.resolvePartitionSafekeeperURLs(ctx, p.PartitionID)
				if rerr != nil {
					return true, fmt.Errorf("resolve safekeepers for migrating hot partition %q: %w", p.PartitionID, rerr)
				}
				if _, merr := n.AdminMount(ctx, AdminMountRequest{
					PartitionID:       p.PartitionID,
					Epoch:             p.Epoch,
					Tier:              p.Tier,
					Role:              virtuallog.RolePrimary,
					SafekeeperAddrs:   skAddrs,
					SafekeeperNodeIDs: append([]string(nil), p.SafekeeperNodeIDs...),
					Prefix:            prefix,
				}); merr != nil {
					return true, fmt.Errorf("restore migrating hot partition %q at epoch %d: %w", p.PartitionID, p.Epoch, merr)
				}
				continue

			case controlplane.TierHot:
				handoffDone, herr := n.isColdToHotHandoffCutComplete(ctx, prefix, p.Epoch)
				if herr != nil {
					return true, fmt.Errorf("check cold->hot handoff for migrating partition %q: %w", p.PartitionID, herr)
				}
				if handoffDone && len(p.TargetSafekeeperIDs) > 0 {
					targetSKAddrs, terr := n.resolveNodeIDsToHTTPURLs(ctx, p.TargetSafekeeperIDs)
					if terr == nil && len(targetSKAddrs) > 0 {
						if _, merr := n.AdminMount(ctx, AdminMountRequest{
							PartitionID:       p.PartitionID,
							Epoch:             targetEpoch,
							Tier:              controlplane.TierHot,
							Role:              virtuallog.RolePrimary,
							SafekeeperAddrs:   targetSKAddrs,
							SafekeeperNodeIDs: append([]string(nil), p.TargetSafekeeperIDs...),
							Prefix:            prefix,
						}); merr != nil {
							return true, fmt.Errorf("restore migrated hot partition %q at epoch %d: %w", p.PartitionID, targetEpoch, merr)
						}
						continue
					}
				}
				// Handoff not yet completed: mount source Cold epoch so
				// ReconcileOnce can finish PromoteToHot cleanly.
				if _, merr := n.AdminMount(ctx, AdminMountRequest{
					PartitionID: p.PartitionID,
					Epoch:       p.Epoch,
					Tier:        controlplane.TierCold,
					Role:        virtuallog.RolePrimary,
					Prefix:      prefix,
				}); merr != nil {
					return true, fmt.Errorf("restore migrating cold partition %q at epoch %d: %w", p.PartitionID, p.Epoch, merr)
				}
				continue
			}
		}

		isInPlaceMigration := p.State == controlplane.PartitionMigrating &&
			(p.PendingAction == controlplane.ActionReplaceSafekeeper ||
				p.PendingAction == controlplane.ActionReplaceReplica)
		if p.State != controlplane.PartitionActive && !isInPlaceMigration {
			continue
		}
		var role virtuallog.Role
		switch {
		case p.PrimaryNodeID == selfID:
			role = virtuallog.RolePrimary
		default:
			for _, repID := range p.ReplicaNodeIDs {
				if repID == selfID {
					if isInPlaceMigration && p.PendingAction == controlplane.ActionReplaceReplica && p.PendingOldNodeID == selfID {
						break
					}
					role = virtuallog.RoleFollower
					break
				}
			}
		}
		if role == "" {
			continue
		}

		var skAddrs []string
		skNodeIDs := append([]string(nil), p.SafekeeperNodeIDs...)
		if p.Tier == controlplane.TierHot || p.Tier == controlplane.TierSelfHosted {
			var rerr error
			if isInPlaceMigration && p.PendingAction == controlplane.ActionReplaceSafekeeper {
				skNodeIDs, skAddrs, rerr = n.resolveSafekeeperUnionURLs(ctx, p.SafekeeperNodeIDs, p.PendingOldNodeID, p.PendingNewNodeID)
			} else {
				skAddrs, rerr = n.resolvePartitionSafekeeperURLs(ctx, p.PartitionID)
			}
			if rerr != nil {
				return true, rerr
			}
		}

		meta, _, metaErr := n.loadMountMeta(p.PartitionID)
		if metaErr != nil {
			return true, fmt.Errorf("load mount meta for partition %q during restore: %w", p.PartitionID, metaErr)
		}

		if _, merr := n.AdminMount(ctx, AdminMountRequest{
			PartitionID:       p.PartitionID,
			Epoch:             p.Epoch,
			Tier:              p.Tier,
			Role:              role,
			SafekeeperAddrs:   skAddrs,
			SafekeeperNodeIDs: skNodeIDs,
			Prefix:            meta.ObjstorePrefix,
		}); merr != nil {
			return true, fmt.Errorf("mount assigned partition %q (epoch=%d role=%s tier=%s): %w", p.PartitionID, p.Epoch, role, p.Tier, merr)
		}
	}
	return true, nil
}

func (n *Node) resolvePartitionSafekeeperURLs(ctx context.Context, partID string) ([]string, error) {
	route, rerr := n.cpClient.RoutePartition(ctx, partID)
	if rerr != nil {
		return nil, fmt.Errorf("route partition %q during restore: %w", partID, rerr)
	}
	var skAddrs []string
	for _, sk := range route.Safekeepers {
		if u, uerr := NormalizeHTTPURL(sk.Addr); uerr == nil && u != "" {
			skAddrs = append(skAddrs, u)
		}
	}
	if len(skAddrs) == 0 {
		return nil, fmt.Errorf("partition %q has no resolved safekeeper endpoints during restore", partID)
	}
	return skAddrs, nil
}

func (n *Node) resolveNodeIDsToHTTPURLs(ctx context.Context, nodeIDs []string) ([]string, error) {
	nodes, err := n.cpClient.ListNodes(ctx)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]*controlplane.NodeInfo, len(nodes))
	for _, nd := range nodes {
		if nd != nil {
			byID[nd.NodeID] = nd
		}
	}
	out := make([]string, 0, len(nodeIDs))
	for _, id := range nodeIDs {
		nd := byID[id]
		if nd == nil {
			return nil, fmt.Errorf("node %q not found in controlplane", id)
		}
		u, uerr := NormalizeHTTPURL(nd.Addr)
		if uerr != nil || u == "" {
			return nil, fmt.Errorf("node %q has invalid addr %q", id, nd.Addr)
		}
		out = append(out, u)
	}
	return out, nil
}

// resolveSafekeeperUnionURLs resolves the deduplicated union of current
// SafekeeperNodeIDs and pendingNewID during an in-flight ActionReplaceSafekeeper,
// ordering healthy surviving/replacement voters first so a restarted primary or
// standby immediately connects to the live quorum even if pendingOldID is dead.
func (n *Node) resolveSafekeeperUnionURLs(ctx context.Context, currentIDs []string, pendingOldID, pendingNewID string) ([]string, []string, error) {
	nodes, err := n.cpClient.ListNodes(ctx)
	if err != nil {
		return nil, nil, err
	}
	byID := make(map[string]*controlplane.NodeInfo, len(nodes))
	for _, nd := range nodes {
		if nd != nil {
			byID[nd.NodeID] = nd
		}
	}

	seen := make(map[string]struct{}, len(currentIDs)+1)
	var unionIDs []string
	for _, id := range currentIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		unionIDs = append(unionIDs, id)
	}
	if id := strings.TrimSpace(pendingNewID); id != "" {
		if _, dup := seen[id]; !dup {
			seen[id] = struct{}{}
			unionIDs = append(unionIDs, id)
		}
	}

	var prefIDs, prefAddrs []string
	var fallIDs, fallAddrs []string
	for _, id := range unionIDs {
		nd := byID[id]
		if nd == nil {
			continue
		}
		u, uerr := NormalizeHTTPURL(nd.Addr)
		if uerr != nil || u == "" {
			continue
		}
		if nd.Health == controlplane.NodeHealthy && id != pendingOldID {
			prefIDs = append(prefIDs, id)
			prefAddrs = append(prefAddrs, u)
		} else {
			fallIDs = append(fallIDs, id)
			fallAddrs = append(fallAddrs, u)
		}
	}
	ids := append(prefIDs, fallIDs...)
	addrs := append(prefAddrs, fallAddrs...)
	if len(addrs) == 0 {
		return nil, nil, fmt.Errorf("no resolved safekeeper endpoints for safekeeper union %v", unionIDs)
	}
	return ids, addrs, nil
}

// AdvertiseHTTPURL returns the advertised HTTP base URL registered with the
// control plane.
func (n *Node) AdvertiseHTTPURL() string {
	if n.cfg.AdvertiseHTTPAddr != "" {
		return n.cfg.AdvertiseHTTPAddr
	}
	return n.HTTPURL()
}

// ControlPlaneNodeID returns the string node ID used with the control plane.
func (n *Node) ControlPlaneNodeID() string {
	return n.cfg.ControlPlaneNodeID
}

func (n *Node) getPartition(partID string) *managedPartition {
	n.partsMu.RLock()
	mp := n.partitions[partID]
	n.partsMu.RUnlock()
	return mp
}

func (n *Node) isClosed() bool {
	n.partsMu.RLock()
	c := n.closed
	n.partsMu.RUnlock()
	return c
}

func (n *Node) startControlPlaneHeartbeat(restored bool) {
	regRole := controlplane.NodeRoleCompute
	capParts := n.cfg.CapacityPartitions
	if n.cfg.Role == RoleQueryOnly {
		regRole = controlplane.NodeRoleQueryOnly
		capParts = 0
	}
	regInfo := controlplane.NodeInfo{
		NodeID:             n.cfg.ControlPlaneNodeID,
		AZ:                 n.cfg.AZ,
		Locality:           n.locality.Clone(),
		Addr:               n.AdvertiseHTTPURL(),
		Role:               regRole,
		CapacityPartitions: capParts,
	}

	registered := false
	if restored && !n.isClockFenced() {
		regCtx, cancel := context.WithTimeout(n.baseCtx, 2*time.Second)
		if _, err := n.cpClient.RegisterNode(regCtx, regInfo); err == nil {
			registered = true
		}
		cancel()
	}

	n.bgWG.Add(1)
	go func() {
		defer n.bgWG.Done()
		ticker := time.NewTicker(n.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-n.baseCtx.Done():
				return
			case <-ticker.C:
				if n.isClockFenced() {
					continue
				}
				hbCtx, hbCancel := context.WithTimeout(n.baseCtx, 5*time.Second)
				if !restored && n.cfg.Role != RoleQueryOnly && n.cfg.isDynamicControlPlane() {
					if _, rerr := n.restoreAssignedPartitions(hbCtx); rerr != nil {
						hbCancel()
						continue
					}
					restored = true
				}
				if !registered {
					if _, err := n.cpClient.RegisterNode(hbCtx, regInfo); err == nil {
						registered = true
					}
					hbCancel()
					continue
				}
				req := n.buildHeartbeatRequest()
				_, err := n.cpClient.Heartbeat(hbCtx, req)
				if errors.Is(err, controlplane.ErrNotFound) {
					if _, rerr := n.cpClient.RegisterNode(hbCtx, regInfo); rerr == nil {
						registered = true
					} else {
						registered = false
					}
				}
				hbCancel()
			}
		}
	}()
}

func (n *Node) buildHeartbeatRequest() controlplane.HeartbeatRequest {
	now := time.Now().UTC()
	n.partsMu.RLock()
	activeCount := len(n.partitions)
	mps := make([]*managedPartition, 0, activeCount)
	for _, mp := range n.partitions {
		if mp != nil {
			mps = append(mps, mp)
		}
	}
	n.partsMu.RUnlock()

	metrics := make(map[string]controlplane.PartitionMetrics)
	for _, mp := range mps {
		// PartitionHost.Role() is atomic (no locks), and mp.metricsMu is
		// strictly isolated from mp.mu so long-running admin/checkpoint calls
		// can never block heartbeat emission.
		if mp.host == nil || mp.host.Role() != virtuallog.RolePrimary {
			continue
		}
		curWrites := mp.writeCount.Load()
		lastWriteNano := mp.lastWriteUnixNano.Load()

		mp.metricsMu.Lock()
		elapsed := now.Sub(mp.lastReportTime).Seconds()
		var qps float64
		if elapsed > 0 && curWrites >= mp.lastReportWrites {
			qps = float64(curWrites-mp.lastReportWrites) / elapsed
		}
		mp.lastReportWrites = curWrites
		mp.lastReportTime = now
		mp.metricsMu.Unlock()

		pm := controlplane.PartitionMetrics{
			WriteOpsPerSec: qps,
		}
		if lastWriteNano > 0 {
			pm.LastWriteAt = time.Unix(0, lastWriteNano).UTC()
		}
		metrics[mp.partID] = pm
	}
	if len(metrics) == 0 {
		metrics = nil
	}
	return controlplane.HeartbeatRequest{
		NodeID:           n.cfg.ControlPlaneNodeID,
		ActivePartitions: &activeCount,
		PartitionMetrics: metrics,
	}
}

// HTTPAddr returns the bound HTTP listener address (host:port).
func (n *Node) HTTPAddr() string {
	return n.httpLn.Addr().String()
}

// NativeAddr returns the bound nativewire listener address, or "" if disabled.
func (n *Node) NativeAddr() string {
	if n == nil || n.protocols == nil {
		return ""
	}
	return n.protocols.NativeAddr()
}

// PGAddr returns the bound pgwire listener address, or "" if disabled.
func (n *Node) PGAddr() string {
	if n == nil || n.protocols == nil {
		return ""
	}
	return n.protocols.PGAddr()
}

// MongoAddr returns the bound mongo_gateway listener address, or "" if disabled.
func (n *Node) MongoAddr() string {
	if n == nil || n.protocols == nil {
		return ""
	}
	return n.protocols.MongoAddr()
}

// Router returns the node's unified gateway.Router, or nil if unavailable.
func (n *Node) Router() *gateway.Router {
	if n == nil || n.protocols == nil {
		return nil
	}
	return n.protocols.Router()
}

// SetPeerHTTPAddrs updates the static peer HTTP(S) base URL table used for
// zero-control-plane follower -> primary forwarding.
func (n *Node) SetPeerHTTPAddrs(peers map[uint64]string) {
	if n == nil {
		return
	}
	defaultScheme := n.tls.scheme()
	next := make(map[uint64]string, len(peers))
	for id, raw := range peers {
		if id == 0 {
			continue
		}
		if u, err := normalizeHTTPURLWithDefaultScheme(raw, defaultScheme); err == nil && u != "" {
			next[id] = u
		}
	}
	n.routeMu.Lock()
	n.peerHTTPAddrs = next
	n.routeMu.Unlock()
	if len(next) > 0 {
		n.ensurePeerClockMonitorStarted()
	}
}

// HTTPURL returns the base HTTP(S) URL of the node.
func (n *Node) HTTPURL() string {
	return n.tls.scheme() + "://" + n.HTTPAddr()
}

// RaftAddr returns the bound TCP Raft listener address in ModeSelfHosted, or "".
func (n *Node) RaftAddr() string {
	if n.raftTransport == nil {
		return ""
	}
	return n.raftTransport.Addr()
}

// P2PSnapshotURL returns the base URL of the local P2PSnapshotServer, or "".
func (n *Node) P2PSnapshotURL() string {
	if n.p2pSrv == nil {
		return ""
	}
	return n.p2pSrv.URL()
}

// Host returns the underlying PartitionHost.
func (n *Node) Host() *virtuallog.PartitionHost {
	return n.host
}

// QueryOnlyManager returns the stateless QueryOnlyHostManager when the node is
// running with RoleQueryOnly (nil for OLTP compute nodes).
func (n *Node) QueryOnlyManager() *QueryOnlyHostManager {
	if n == nil {
		return nil
	}
	return n.queryOnly
}

// QueryRangeCache returns the RangeCache backing a RoleQueryOnly node (nil for
// OLTP compute nodes). Callers may update descriptors programmatically via ReplaceAll.
func (n *Node) QueryRangeCache() *rangedir.RangeCache {
	if n == nil {
		return nil
	}
	return n.queryRangeCache
}

// Status returns a snapshot of the node's current role, epoch, watermark, and endpoints.
func (n *Node) Status() (NodeStatus, error) {
	if n.host == nil {
		return NodeStatus{
			NodeID:         n.cfg.NodeID,
			OwnerID:        n.cfg.OwnerID,
			Mode:           n.cfg.Mode,
			Role:           n.cfg.Role,
			PartitionID:    n.cfg.PartitionID,
			HTTPAddr:       n.HTTPAddr(),
			NativeAddr:     n.NativeAddr(),
			PGAddr:         n.PGAddr(),
			MongoAddr:      n.MongoAddr(),
			RaftAddr:       n.RaftAddr(),
			P2PSnapshotURL: n.P2PSnapshotURL(),
		}, nil
	}
	wm, err := n.host.Watermark()
	if err != nil {
		return NodeStatus{}, err
	}
	var epoch uint64
	if vlog := n.host.VirtualLog(); vlog != nil {
		epoch = vlog.Epoch()
	}
	st := NodeStatus{
		NodeID:         n.cfg.NodeID,
		OwnerID:        n.cfg.OwnerID,
		Mode:           n.cfg.Mode,
		Role:           n.host.Role(),
		PartitionID:    n.cfg.PartitionID,
		Epoch:          epoch,
		Watermark:      wm,
		HTTPAddr:       n.HTTPAddr(),
		NativeAddr:     n.NativeAddr(),
		PGAddr:         n.PGAddr(),
		MongoAddr:      n.MongoAddr(),
		RaftAddr:       n.RaftAddr(),
		P2PSnapshotURL: n.P2PSnapshotURL(),
	}
	if n.p2pRestoredWM != nil {
		cp := *n.p2pRestoredWM
		st.P2PRestoredWM = &cp
	}
	return st, nil
}

// Promote promotes a RoleFollower warm standby to RolePrimary at nextEpoch.
func (n *Node) Promote(ctx context.Context, nextEpoch uint64) (NodeStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return NodeStatus{}, err
	}
	if nextEpoch == 0 {
		return NodeStatus{}, fmt.Errorf("%w: next_epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}

	n.adminMu.Lock()
	defer n.adminMu.Unlock()
	if n.closed {
		return NodeStatus{}, virtuallog.ErrClosed
	}
	if n.host.Role() != virtuallog.RoleFollower {
		return NodeStatus{}, fmt.Errorf("%w: promote requires follower role (current=%s)", virtuallog.ErrInvalidConfig, n.host.Role())
	}
	vlog := n.host.VirtualLog()
	if vlog == nil || vlog.ActiveLoglet() == nil {
		return NodeStatus{}, virtuallog.ErrNoActiveLoglet
	}
	oldLoglet := vlog.ActiveLoglet()
	oldEpoch := oldLoglet.Epoch()
	if nextEpoch <= oldEpoch {
		return NodeStatus{}, fmt.Errorf("%w: next_epoch %d <= current epoch %d", virtuallog.ErrStaleEpoch, nextEpoch, oldEpoch)
	}
	if nextEpoch != oldEpoch+1 {
		return NodeStatus{}, fmt.Errorf("%w: next_epoch %d != expected consecutive epoch %d", virtuallog.ErrInvalidConfig, nextEpoch, oldEpoch+1)
	}

	// For ModeCloudCold with a ReadOnly follower handle on an unsealed old epoch,
	// opening the writable successor Loglet atomically CAS-fences the old epoch
	// in epoch_manifest.json before PromoteToPrimary verifies and drains it.
	if n.cfg.Mode == ModeCloudCold {
		if ro, ok := oldLoglet.(virtuallog.ReadOnlyProvider); ok && ro.IsReadOnly() {
			nextLoglet, err := n.openLoglet(ctx, nextEpoch, false)
			if err != nil {
				return NodeStatus{}, err
			}
			if err := n.host.PromoteToPrimary(ctx, nextLoglet); err != nil {
				if cur := n.host.VirtualLog(); cur == nil || cur.ActiveLoglet() != nextLoglet {
					_ = nextLoglet.Close()
				}
				return NodeStatus{}, err
			}
			n.retiredLoglets = append(n.retiredLoglets, oldLoglet)
			return n.Status()
		}
	}

	if err := n.host.PromoteToPrimaryWithFactory(ctx, func(fctx context.Context) (virtuallog.Loglet, error) {
		if n.cfg.Mode == ModeSelfHosted {
			return n.openLogletWithCampaign(fctx, nextEpoch, false, n.cfg.NodeID, false)
		}
		return n.openLoglet(fctx, nextEpoch, false)
	}); err != nil {
		return NodeStatus{}, err
	}
	n.retiredLoglets = append(n.retiredLoglets, oldLoglet)
	return n.Status()
}

// FollowEpoch transitions a RoleFollower warm standby onto nextEpoch's Loglet.
// In multi-node Raft deployments, nextEpoch's local Loglet is opened first so
// this node joins the next epoch's Raft quorum immediately while keeping the
// old epoch open until it is sealed and drained.
func (n *Node) FollowEpoch(ctx context.Context, nextEpoch uint64, waitForSeal bool) (NodeStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return NodeStatus{}, err
	}
	if nextEpoch == 0 {
		return NodeStatus{}, fmt.Errorf("%w: next_epoch must be >= 1", virtuallog.ErrInvalidConfig)
	}

	n.adminMu.Lock()
	defer n.adminMu.Unlock()
	if n.closed {
		return NodeStatus{}, virtuallog.ErrClosed
	}
	if n.host.Role() != virtuallog.RoleFollower {
		return NodeStatus{}, fmt.Errorf("%w: follow-epoch requires follower role (current=%s)", virtuallog.ErrInvalidConfig, n.host.Role())
	}
	vlog := n.host.VirtualLog()
	if vlog == nil || vlog.ActiveLoglet() == nil {
		return NodeStatus{}, virtuallog.ErrNoActiveLoglet
	}
	oldLoglet := vlog.ActiveLoglet()
	oldEpoch := oldLoglet.Epoch()
	if nextEpoch <= oldEpoch {
		return NodeStatus{}, fmt.Errorf("%w: next_epoch %d <= current epoch %d", virtuallog.ErrStaleEpoch, nextEpoch, oldEpoch)
	}
	if nextEpoch != oldEpoch+1 {
		return NodeStatus{}, fmt.Errorf("%w: next_epoch %d != expected consecutive epoch %d", virtuallog.ErrInvalidConfig, nextEpoch, oldEpoch+1)
	}

	nextLoglet, err := n.openLoglet(ctx, nextEpoch, true)
	if err != nil {
		return NodeStatus{}, err
	}

	closeNextIfUnbound := func() {
		if cur := n.host.VirtualLog(); cur == nil || cur.ActiveLoglet() != nextLoglet {
			_ = nextLoglet.Close()
		}
	}

	if waitForSeal {
		if lwr, ok := oldLoglet.(virtuallog.LinearizableWatermarkReader); ok {
			waitCtx, cancel := context.WithTimeout(ctx, defaultFollowSealWait)
			defer cancel()
			for {
				_, lerr := lwr.LinearizableWatermark(waitCtx)
				if errors.Is(lerr, virtuallog.ErrEpochSealed) || errors.Is(lerr, virtuallog.ErrFenced) {
					break
				}
				if lerr != nil && !errors.Is(lerr, context.DeadlineExceeded) && !errors.Is(lerr, context.Canceled) {
					// Transient quorum/transport error while waiting for seal; retry until waitCtx expires.
				}
				if waitCtx.Err() != nil {
					break
				}
				timer := time.NewTimer(followSealPollInterval)
				select {
				case <-waitCtx.Done():
					timer.Stop()
				case <-timer.C:
				}
				if waitCtx.Err() != nil {
					break
				}
			}
		}
	}

	if err := n.host.FollowEpoch(ctx, nextLoglet); err != nil {
		closeNextIfUnbound()
		return NodeStatus{}, err
	}
	n.retiredLoglets = append(n.retiredLoglets, oldLoglet)
	return n.Status()
}

// Close gracefully shuts down HTTP, P2P snapshot server, PartitionHost, retired
// loglets, and the TCP Raft transport.
func (n *Node) Close(ctx context.Context) error {
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	n.closeOnce.Do(func() {
		if n.protocols != nil {
			if err := n.protocols.Close(ctx); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
		}
		n.peerClockMu.Lock()
		n.peerClockStarted = true
		n.peerClockMu.Unlock()
		n.baseCancel()
		n.bgWG.Wait()
		if n.httpSrv != nil {
			if err := n.httpSrv.Shutdown(ctx); err != nil {
				n.closeErr = err
				_ = n.httpSrv.Close()
			}
		}
		if n.asyncCRDT != nil {
			if err := n.asyncCRDT.Close(); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
		}
		if n.p2pSrv != nil {
			if err := n.p2pSrv.Close(ctx); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
		}
		if n.queryOnly != nil {
			if err := n.queryOnly.Close(); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
		}

		n.partsMu.Lock()
		n.closed = true
		managed := make([]*managedPartition, 0, len(n.partitions))
		for k, mp := range n.partitions {
			if mp != nil {
				managed = append(managed, mp)
			}
			delete(n.partitions, k)
		}
		n.partsMu.Unlock()

		n.adminMu.Lock()
		retired := append([]virtuallog.Loglet(nil), n.retiredLoglets...)
		n.retiredLoglets = nil
		n.adminMu.Unlock()

		closedInitial := false
		for _, mp := range managed {
			mp.mu.Lock()
			var closeErr error
			if mp.host != nil {
				if mp.host == n.host {
					closedInitial = true
				}
				mp.host.StopTailing()
				if err := n.closeCollectionStateForDB(mp.host.DB()); err != nil && n.closeErr == nil {
					n.closeErr = err
				}
				closeErr = mp.host.Close()
				if closeErr != nil && !errors.Is(closeErr, virtuallog.ErrClosed) && n.closeErr == nil {
					n.closeErr = closeErr
				}
			}
			for _, l := range mp.retiredLoglets {
				if l != nil {
					_ = l.Close()
				}
			}
			mp.retiredLoglets = nil
			if mp.pendingNextLoglet != nil {
				_ = mp.pendingNextLoglet.Close()
				mp.pendingNextLoglet = nil
			}
			if n.cfg.isDynamicControlPlane() &&
				(closeErr == nil || errors.Is(closeErr, virtuallog.ErrClosed)) &&
				strings.HasPrefix(filepath.Base(mp.dbDir), "mount-") {
				n.reclaimPartitionDir(mp.dbDir)
			}
			mp.mu.Unlock()
		}

		if n.host != nil && !closedInitial {
			if err := n.closeCollectionStateForDB(n.host.DB()); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
			if err := n.host.Close(); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
		}
		if err := n.closeAllCollectionStates(); err != nil && n.closeErr == nil {
			n.closeErr = err
		}
		for _, l := range retired {
			if l != nil {
				_ = l.Close()
			}
		}
		if n.raftTransport != nil {
			if err := n.raftTransport.Close(); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
		}
		if n.clockCloser != nil {
			if err := n.clockCloser.Close(); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
			n.clockCloser = nil
		}
		if n.tls != nil {
			if err := n.tls.Close(); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
		}
		if n.dataLock != nil {
			if err := unlockDataDir(n.dataLock); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
			n.dataLock = nil
		}
	})
	return n.closeErr
}

func (n *Node) openRecoveryLoglet(ctx context.Context, epoch uint64) (virtuallog.Loglet, error) {
	if n.cfg.Mode == ModeCloudCold {
		l, err := n.openLoglet(ctx, epoch, true)
		if err == nil {
			return l, nil
		}
		if errors.Is(err, virtuallog.ErrStaleEpoch) {
			return openArchivedS3CASLoglet(ctx, n.objBackend, n.cfg.S3.Prefix, n.cfg.PartitionID, epoch)
		}
		return nil, err
	}
	return n.openLoglet(ctx, epoch, true)
}

func (n *Node) dbProfile() treedb.Profile {
	if n == nil {
		return treedb.ProfileCommandWALRelaxed
	}
	prof, ok := treedb.ParsePublicProfile(n.cfg.DBProfile, treedb.ProfileCommandWALRelaxed)
	if !ok {
		return treedb.ProfileCommandWALRelaxed
	}
	return prof
}

func (n *Node) openHostWithRecovery(
	ctx context.Context,
	normCfg NodeConfig,
	dbDir string,
	hostBackend objstore.Backend,
	allowNoSnap bool,
	baseEpoch uint64,
) (*virtuallog.PartitionHost, error) {
	// Standard single-epoch open when no predecessor epoch needs recovery.
	if baseEpoch == 0 || baseEpoch >= normCfg.Epoch {
		initialLoglet, err := n.openLoglet(ctx, normCfg.Epoch, normCfg.Role == virtuallog.RoleFollower)
		if err != nil {
			return nil, fmt.Errorf("open initial epoch %d loglet: %w", normCfg.Epoch, err)
		}
		hostCfg := virtuallog.PartitionHostConfig{
			PartitionID:            normCfg.PartitionID,
			OwnerID:                normCfg.OwnerID,
			DBDir:                  dbDir,
			Backend:                hostBackend,
			Prefix:                 normCfg.S3.Prefix,
			Loglet:                 initialLoglet,
			ApplyFuncFactory:       n.makeNodeApplyFunc,
			CanBatchApply:          canBatchKVCommand,
			DBOptions:              n.hostDBOptions(),
			DefaultDBProfile:       n.dbProfile(),
			AllowNoSnapshotBackend: allowNoSnap,
		}
		var host *virtuallog.PartitionHost
		if normCfg.Role == virtuallog.RoleFollower {
			host, err = virtuallog.OpenReplicaHost(ctx, hostCfg, virtuallog.ReplicaOptions{
				PollInterval:     normCfg.PollInterval,
				AutoStartTailing: true,
			})
		} else {
			host, err = virtuallog.OpenPartitionHost(ctx, hostCfg)
		}
		if err != nil {
			_ = initialLoglet.Close()
			return nil, err
		}
		return host, nil
	}

	// Predecessor-epoch recovery walk: start as a follower at baseEpoch to
	// install the base snapshot and drain any uncheckpointed baseEpoch tail,
	// then advance consecutively through baseEpoch+1..normCfg.Epoch.
	baseLoglet, err := n.openRecoveryLoglet(ctx, baseEpoch)
	if err != nil {
		return nil, fmt.Errorf("open base epoch %d recovery loglet: %w", baseEpoch, err)
	}
	hostCfg := virtuallog.PartitionHostConfig{
		PartitionID:            normCfg.PartitionID,
		OwnerID:                normCfg.OwnerID,
		DBDir:                  dbDir,
		Backend:                hostBackend,
		Prefix:                 normCfg.S3.Prefix,
		Loglet:                 baseLoglet,
		ApplyFuncFactory:       n.makeNodeApplyFunc,
		CanBatchApply:          canBatchKVCommand,
		DBOptions:              n.hostDBOptions(),
		DefaultDBProfile:       n.dbProfile(),
		AllowNoSnapshotBackend: allowNoSnap,
	}
	host, err := virtuallog.OpenReplicaHost(ctx, hostCfg, virtuallog.ReplicaOptions{
		PollInterval:     normCfg.PollInterval,
		AutoStartTailing: false,
	})
	if err != nil {
		_ = baseLoglet.Close()
		return nil, fmt.Errorf("open base epoch %d replica host: %w", baseEpoch, err)
	}

	for e := baseEpoch + 1; e <= normCfg.Epoch; e++ {
		prevLoglet := host.VirtualLog().ActiveLoglet()
		if e == normCfg.Epoch && normCfg.Role == virtuallog.RolePrimary {
			nextLoglet, err := n.openLoglet(ctx, e, false)
			if err != nil {
				_ = n.closeCollectionStateForDB(host.DB())
				_ = host.Close()
				return nil, fmt.Errorf("open target epoch %d loglet: %w", e, err)
			}
			if err := host.PromoteToPrimary(ctx, nextLoglet); err != nil {
				if cur := host.VirtualLog(); cur == nil || cur.ActiveLoglet() != nextLoglet {
					_ = nextLoglet.Close()
				}
				_ = n.closeCollectionStateForDB(host.DB())
				_ = host.Close()
				return nil, fmt.Errorf("promote recovery host to epoch %d: %w", e, err)
			}
			if prevLoglet != nil {
				_ = prevLoglet.Close()
			}
		} else {
			var (
				nextLoglet virtuallog.Loglet
				err        error
			)
			if e < normCfg.Epoch {
				nextLoglet, err = n.openRecoveryLoglet(ctx, e)
			} else {
				nextLoglet, err = n.openLoglet(ctx, e, true)
			}
			if err != nil {
				_ = n.closeCollectionStateForDB(host.DB())
				_ = host.Close()
				return nil, fmt.Errorf("open recovery epoch %d loglet: %w", e, err)
			}
			if err := host.FollowEpoch(ctx, nextLoglet); err != nil {
				if cur := host.VirtualLog(); cur == nil || cur.ActiveLoglet() != nextLoglet {
					_ = nextLoglet.Close()
				}
				_ = n.closeCollectionStateForDB(host.DB())
				_ = host.Close()
				return nil, fmt.Errorf("follow recovery epoch %d: %w", e, err)
			}
			if prevLoglet != nil {
				_ = prevLoglet.Close()
			}
		}
	}

	if normCfg.Role == virtuallog.RoleFollower {
		if err := host.StartTailing(); err != nil {
			_ = n.closeCollectionStateForDB(host.DB())
			_ = host.Close()
			return nil, fmt.Errorf("start tailing after recovery: %w", err)
		}
	}
	return host, nil
}

func detectBaseEpoch(ctx context.Context, cfg NodeConfig, dbDir string, hostBackend objstore.Backend) (uint64, error) {
	if cfg.Epoch <= 1 {
		return cfg.Epoch, nil
	}
	if hostBackend != nil {
		manifestKey := path.Join(cfg.S3.Prefix, objstore.DefaultManifestFileName)
		raw, err := hostBackend.Get(ctx, manifestKey)
		if err == nil {
			var manifest objstore.SnapshotManifest
			if uerr := json.Unmarshal(raw, &manifest); uerr != nil {
				return 0, fmt.Errorf("decode snapshot manifest %q: %w", manifestKey, uerr)
			}
			if manifest.ConsensusEpoch > 0 && manifest.ConsensusEpoch < cfg.Epoch {
				return manifest.ConsensusEpoch, nil
			}
			return cfg.Epoch, nil
		}
		if !errors.Is(err, objstore.ErrNotFound) {
			return 0, fmt.Errorf("read snapshot manifest %q: %w", manifestKey, err)
		}
	}

	empty, err := isDirMissingOrEmpty(dbDir)
	if err != nil {
		return 0, fmt.Errorf("inspect db dir %q: %w", dbDir, err)
	}
	if empty {
		return cfg.Epoch, nil
	}

	roDB, err := treedb.Open(treedb.Options{
		Dir:      dbDir,
		ReadOnly: true,
	})
	if err != nil {
		return 0, fmt.Errorf("open local db %q read-only: %w", dbDir, err)
	}
	applier, err := replication.NewStateApplier(roDB, replication.Options{})
	if err != nil {
		_ = roDB.Close()
		return 0, fmt.Errorf("create read-only state applier: %w", err)
	}
	wm, wmErr := applier.AppliedWatermark(cfg.PartitionID)
	closeErr := roDB.Close()
	if wmErr != nil {
		return 0, fmt.Errorf("read local applied watermark: %w", wmErr)
	}
	if closeErr != nil {
		return 0, fmt.Errorf("close read-only db %q: %w", dbDir, closeErr)
	}
	if wm.Epoch > 0 && wm.Epoch < cfg.Epoch {
		return wm.Epoch, nil
	}
	return cfg.Epoch, nil
}

func prepareCloudDBDir(ctx context.Context, backend objstore.Backend, prefix, dbDir string) error {
	empty, err := isDirMissingOrEmpty(dbDir)
	if err != nil {
		return fmt.Errorf("node: inspect db dir %q: %w", dbDir, err)
	}
	if empty {
		return nil
	}
	manifestKey := path.Join(prefix, objstore.DefaultManifestFileName)
	_, statErr := backend.Stat(ctx, manifestKey)
	if statErr != nil && !errors.Is(statErr, objstore.ErrNotFound) {
		return fmt.Errorf("node: stat remote manifest %q before dbDir reset: %w", manifestKey, statErr)
	}
	if err := os.RemoveAll(dbDir); err != nil {
		return fmt.Errorf("node: clear stale cloud db dir %q: %w", dbDir, err)
	}
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		return fmt.Errorf("node: recreate cloud db dir %q: %w", dbDir, err)
	}
	return nil
}

func (n *Node) openLoglet(ctx context.Context, epoch uint64, readOnly bool) (virtuallog.Loglet, error) {
	return n.openLogletWithCampaign(ctx, epoch, readOnly, 0, false)
}

func (n *Node) openLogletWithCampaign(ctx context.Context, epoch uint64, readOnly bool, initialCampaignNodeID uint64, disableInitialCampaign bool) (virtuallog.Loglet, error) {
	switch n.cfg.Mode {
	case ModeSelfHosted:
		walRoot := filepath.Join(n.cfg.DataDir, "wal")
		walDir := filepath.Join(walRoot, n.cfg.PartitionID, fmt.Sprintf("e%d", epoch))
		diskWAL, err := safekeeper.OpenDiskWALStore(walDir, safekeeper.DiskWALOptions{
			DisableSync: n.cfg.DisableWALSync,
		})
		if err != nil {
			return nil, fmt.Errorf("open disk wal %q: %w", walDir, err)
		}
		groupKey := fmt.Sprintf("%s/e%d", n.cfg.PartitionID, epoch)
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:            n.cfg.PartitionID,
			Epoch:                  epoch,
			NodeIDs:                n.cfg.NodeIDs,
			LocalNodeID:            n.cfg.NodeID,
			TickInterval:           n.cfg.TickInterval,
			ElectionTick:           n.cfg.ElectionTick,
			HeartbeatTick:          n.cfg.HeartbeatTick,
			InitialCampaignNodeID:  initialCampaignNodeID,
			DisableInitialCampaign: disableInitialCampaign,
			Transport:              n.raftTransport.ScopedTransport(groupKey),
			WALFactory: func(uint64) safekeeper.WALStore {
				return diskWAL
			},
		})
		if err != nil {
			_ = diskWAL.Close()
			return nil, err
		}
		return sk, nil

	case ModeCloudHot:
		return NewRemoteSafekeeperLoglet(ctx, RemoteSafekeeperConfig{
			PartitionID: n.cfg.PartitionID,
			Epoch:       epoch,
			Addrs:       n.cfg.SafekeeperAddrs,
			Client:      n.tls.safekeeperHTTPClient(),
		})

	case ModeCloudCold:
		return s3cas.Open(ctx, s3cas.Config{
			PartitionID: n.cfg.PartitionID,
			Epoch:       epoch,
			OwnerID:     n.cfg.OwnerID,
			Prefix:      n.cfg.S3.Prefix,
			Backend:     n.objBackend,
			ReadOnly:    readOnly,
		})

	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", virtuallog.ErrInvalidConfig, n.cfg.Mode)
	}
}

func buildObjstoreBackend(s3Cfg S3Config) (objstore.Backend, error) {
	if s3Cfg.Endpoint != "" {
		client := newBoundedHTTPClient(defaultObjDialTimeout, defaultObjHeaderTimeout)
		if s3Cfg.AccessKeyID != "" || s3Cfg.SecretAccessKey != "" {
			return objstore.NewS3SigV4Backend(s3Cfg.Endpoint, objstore.SigV4Config{
				AccessKeyID:     s3Cfg.AccessKeyID,
				SecretAccessKey: s3Cfg.SecretAccessKey,
				SessionToken:    s3Cfg.SessionToken,
				Region:          s3Cfg.Region,
				Service:         s3Cfg.Service,
			}, client, nil)
		}
		return objstore.NewHTTPBackend(s3Cfg.Endpoint, client, nil), nil
	}
	if s3Cfg.FSDir != "" {
		return objstore.NewFSBackend(s3Cfg.FSDir)
	}
	return nil, fmt.Errorf("%w: object store requires endpoint or fs_dir", virtuallog.ErrInvalidConfig)
}

func isDirMissingOrEmpty(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return true, nil
		}
		return false, err
	}
	return len(entries) == 0, nil
}

func bootstrapFromP2PSnapshot(
	ctx context.Context,
	p2pURL string,
	prefix string,
	dbDir string,
	localBackend objstore.Backend,
	httpClient *http.Client,
) (replication.Watermark, bool, error) {
	client, err := tcp.NewP2PSnapshotClient(p2pURL, httpClient)
	if err != nil {
		return replication.Watermark{}, false, fmt.Errorf("node: init p2p snapshot client: %w", err)
	}
	_, wm, _, installErr := replication.InstallSnapshotCutWithPrefix(ctx, client, prefix, dbDir, "")
	if installErr == nil {
		// Remove any stale local manifest so OpenPartitionHost/OpenReplicaHost
		// preserves the freshly P2P-restored DB instead of overwriting it with
		// an older local snapshot.
		if del, ok := localBackend.(objstore.DeleteBackend); ok {
			manifestKey := path.Join(prefix, objstore.DefaultManifestFileName)
			if err := del.Delete(ctx, manifestKey); err != nil {
				return replication.Watermark{}, false, fmt.Errorf("node: clear stale local manifest %q after p2p restore: %w", manifestKey, err)
			}
		}
		return wm, true, nil
	}
	if errors.Is(installErr, objstore.ErrNotFound) {
		manifestKey := path.Join(prefix, objstore.DefaultManifestFileName)
		if _, statErr := client.Stat(ctx, manifestKey); errors.Is(statErr, objstore.ErrNotFound) {
			return replication.Watermark{}, false, nil
		} else if statErr == nil {
			return replication.Watermark{}, false, fmt.Errorf("node: p2p snapshot restore failed while manifest %q exists: %w", manifestKey, installErr)
		} else {
			return replication.Watermark{}, false, fmt.Errorf("node: p2p snapshot restore (%w); stat manifest %q: %w", installErr, manifestKey, statErr)
		}
	}
	return replication.Watermark{}, false, fmt.Errorf("node: p2p snapshot restore from %q: %w", p2pURL, installErr)
}

func (n *Node) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	fenced := n.isClockFenced()
	statusCode := http.StatusOK
	statusStr := "ok"
	if fenced {
		statusCode = http.StatusServiceUnavailable
		statusStr = "clock_fenced"
	}
	resp := map[string]any{
		"ok":           !fenced,
		"status":       statusStr,
		"clock_source": n.ClockSourceName(),
		"clock_fenced": fenced,
		"wall_time_ns": time.Now().UTC().UnixNano(),
	}
	if loc := n.locality.String(); loc != "" {
		resp["locality"] = loc
	}
	writeJSON(w, statusCode, resp)
}

func (n *Node) rejectQueryOnlyWrite(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if n.cfg.Role == RoleQueryOnly {
			n.writeQueryOnlyReject(w, r, "")
			return
		}
		next(w, r)
	}
}

func (n *Node) writeQueryOnlyReject(w http.ResponseWriter, r *http.Request, key string) {
	var err error = ErrQueryOnlyReadOnly
	if n.queryOnly != nil {
		err = n.queryOnly.RouteWrite(r.Context(), []byte(key), nil)
		if err == nil {
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "forwarded": true})
			return
		}
	}
	var redir *WriteRedirectError
	if errors.As(err, &redir) && redir.PrimaryAddr != "" {
		w.Header().Set("X-TreeDB-Leader-Hint", redir.PrimaryAddr)
	}
	writeAPIError(w, http.StatusConflict, errCodeReadOnlyReplica, err.Error())
}

func (n *Node) handleKV(w http.ResponseWriter, r *http.Request) {
	if n.cfg.Role == RoleQueryOnly && (r.Method == http.MethodPut || r.Method == http.MethodDelete) {
		n.writeQueryOnlyReject(w, r, strings.TrimPrefix(r.URL.Path, "/kv/"))
		return
	}
	if n.host == nil {
		writeAPIError(w, http.StatusNotFound, errCodeNotFound, "no default partition mounted on this node; use /v1/kv/*")
		return
	}
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	if key == "" {
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, "kv key is empty")
		return
	}

	switch r.Method {
	case http.MethodGet:
		n.handleKVGet(w, r, key)
	case http.MethodPut:
		n.handleKVPut(w, r, key)
	case http.MethodDelete:
		n.handleKVDelete(w, r, key)
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
	}
}

func (n *Node) handleKVGet(w http.ResponseWriter, r *http.Request, key string) {
	q := r.URL.Query()
	var opts virtuallog.ReadOptions
	switch strings.ToLower(strings.TrimSpace(q.Get("consistency"))) {
	case "", "eventual":
		opts.Consistency = virtuallog.ReadEventual
	case "session":
		opts.Consistency = virtuallog.ReadSession
	case "linearizable":
		opts.Consistency = virtuallog.ReadLinearizable
	default:
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid consistency %q", q.Get("consistency")))
		return
	}

	if raw := strings.TrimSpace(q.Get("min_epoch")); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid min_epoch %q", raw))
			return
		}
		opts.MinEpoch = v
	}
	if raw := strings.TrimSpace(q.Get("min_index")); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("invalid min_index %q", raw))
			return
		}
		opts.MinIndex = v
	}

	dbKey := make([]byte, len(kvKeyPrefix)+len(key))
	copy(dbKey, kvKeyPrefix)
	copy(dbKey[len(kvKeyPrefix):], key)

	var (
		val       []byte
		found     bool
		appliedWM replication.Watermark
	)
	err := n.host.Read(r.Context(), opts, func(db *treedb.DB) error {
		got, gerr := db.GetAppend(dbKey, nil)
		if gerr != nil {
			if errors.Is(gerr, treedb.ErrKeyNotFound) {
				found = false
			} else {
				return gerr
			}
		} else {
			found = true
			val = got
		}
		if wm, werr := n.host.Applier().AppliedWatermark(n.cfg.PartitionID); werr == nil {
			appliedWM = wm
		}
		return nil
	})
	if err != nil {
		writeMappedError(w, err)
		return
	}

	w.Header().Set("X-TreeDB-Epoch", strconv.FormatUint(appliedWM.Epoch, 10))
	w.Header().Set("X-TreeDB-Index", strconv.FormatUint(appliedWM.Index, 10))
	if !found {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(val)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(val)
}

func (n *Node) handleKVPut(w http.ResponseWriter, r *http.Request, key string) {
	r.Body = http.MaxBytesReader(w, r.Body, n.cfg.MaxBodyBytes)
	val, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, errCodeInvalidRequest, "request body too large")
			return
		}
		writeAPIError(w, http.StatusBadRequest, errCodeInvalidRequest, fmt.Sprintf("read body: %v", err))
		return
	}
	payload, err := encodeKVCommand(kvOpPut, key, val)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	n.proposeKV(w, r, payload)
}

func (n *Node) handleKVDelete(w http.ResponseWriter, r *http.Request, key string) {
	payload, err := encodeKVCommand(kvOpDelete, key, nil)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	n.proposeKV(w, r, payload)
}

func (n *Node) proposeKV(w http.ResponseWriter, r *http.Request, payload []byte) {
	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		idemKey = fmt.Sprintf("auto-%s-%s-%d", n.cfg.OwnerID, n.bootNonce, n.reqSeq.Add(1))
	}
	res, err := n.host.Propose(r.Context(), idemKey, payload, nil)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	if mp := n.getPartition(n.cfg.PartitionID); mp != nil {
		mp.recordWrite()
	}
	writeJSON(w, http.StatusOK, KVWriteResponse{
		Watermark: res.Watermark,
		Duplicate: res.Duplicate,
	})
}

func (n *Node) handleAdminPromote(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req epochTransitionRequest
	if err := decodeJSONBody(w, r, n.cfg.MaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	status, err := n.Promote(r.Context(), req.NextEpoch)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (n *Node) handleAdminFollowEpoch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	var req epochTransitionRequest
	if err := decodeJSONBody(w, r, n.cfg.MaxBodyBytes, &req); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	waitForSeal := true
	if req.WaitForSeal != nil {
		waitForSeal = *req.WaitForSeal
	}
	status, err := n.FollowEpoch(r.Context(), req.NextEpoch, waitForSeal)
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

// Checkpoint exports a consensus-watermarked snapshot cut. In ModeSelfHosted
// this publishes directly to the local FSBackend served by P2PSnapshotServer;
// in ModeCloudHot and ModeCloudCold this delegates to PartitionHost.CheckpointCut.
func (n *Node) Checkpoint(ctx context.Context) (*objstore.SnapshotManifest, string, replication.Watermark, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", replication.Watermark{}, err
	}

	if n.host == nil {
		return nil, "", replication.Watermark{}, fmt.Errorf("%w: no default partition mounted on this node", controlplane.ErrNotFound)
	}
	if n.cfg.Mode != ModeSelfHosted {
		manifest, etag, err := n.host.CheckpointCut(ctx)
		if err != nil {
			return nil, "", replication.Watermark{}, err
		}
		wm, err := n.host.Watermark()
		if err != nil {
			return nil, "", replication.Watermark{}, err
		}
		return manifest, etag, wm, nil
	}

	n.adminMu.Lock()
	defer n.adminMu.Unlock()
	if n.closed {
		return nil, "", replication.Watermark{}, virtuallog.ErrClosed
	}
	if n.host.Role() != virtuallog.RolePrimary {
		return nil, "", replication.Watermark{}, virtuallog.ErrReadOnlyReplica
	}
	if n.objBackend == nil {
		return nil, "", replication.Watermark{}, fmt.Errorf("%w: local p2p snapshot server is disabled", virtuallog.ErrInvalidConfig)
	}

	wm, err := n.host.Watermark()
	if err != nil {
		return nil, "", replication.Watermark{}, err
	}
	if wm.Index == 0 {
		return nil, "", replication.Watermark{}, fmt.Errorf("%w: cannot checkpoint empty partition with index 0", replication.ErrInvalidWatermark)
	}

	expectedETag := n.localSnapETag
	if expectedETag == "" {
		manifestKey := path.Join(n.cfg.S3.Prefix, objstore.DefaultManifestFileName)
		if meta, statErr := n.objBackend.Stat(ctx, manifestKey); statErr == nil {
			expectedETag = strings.TrimSpace(meta.ETag)
		} else if !errors.Is(statErr, objstore.ErrNotFound) {
			return nil, "", replication.Watermark{}, fmt.Errorf("node: stat local snapshot manifest %q: %w", manifestKey, statErr)
		}
	}

	manifest, newETag, err := replication.ExportSnapshotCut(
		ctx,
		n.host.DB(),
		n.dbDir,
		n.objBackend,
		n.cfg.S3.Prefix,
		wm,
		replication.SnapshotCutOptions{
			ExpectedETag: expectedETag,
			Applier:      n.host.Applier(),
		},
	)
	if err != nil {
		return nil, "", replication.Watermark{}, err
	}
	n.localSnapETag = newETag
	return manifest, newETag, wm, nil
}

func (n *Node) handleAdminCheckpoint(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	manifest, etag, wm, err := n.Checkpoint(r.Context())
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, CheckpointResponse{
		Manifest:  manifest,
		ETag:      etag,
		Watermark: wm,
	})
}

func (n *Node) handleAdminStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeAPIError(w, http.StatusMethodNotAllowed, errCodeInvalidRequest, "method not allowed")
		return
	}
	status, err := n.Status()
	if err != nil {
		writeMappedError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

type dbCollectionState struct {
	db      *treedb.DB
	backend *backenddb.DB
	mgr     *collections.CollectionManager
	sqlDB   *stdsql.DB
}

func (n *Node) hostDBOptions() *treedb.Options {
	return &treedb.Options{
		MemtableMode: "cow_btree",
	}
}

func (n *Node) collectionStateForDB(db *treedb.DB) (*dbCollectionState, error) {
	if db == nil {
		return nil, fmt.Errorf("%w: partition DB is nil", virtuallog.ErrClosed)
	}
	n.collMu.Lock()
	defer n.collMu.Unlock()
	if n.collStates != nil {
		if st, ok := n.collStates[db]; ok && st != nil {
			return st, nil
		}
	}
	if n.baseCtx != nil && n.baseCtx.Err() != nil {
		return nil, virtuallog.ErrClosed
	}
	backend, err := db.NativeSemanticBackend()
	if errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		if cpErr := db.Checkpoint(); cpErr == nil {
			backend, err = db.NativeSemanticBackend()
		}
	}
	if err != nil {
		return nil, fmt.Errorf("node: activate NativeSemanticBackend: %w", err)
	}
	mgr := collections.NewCollectionManager(backend)
	localSQL := tdbsql.OpenDB(mgr)
	st := &dbCollectionState{
		db:      db,
		backend: backend,
		mgr:     mgr,
		sqlDB:   localSQL,
	}
	if n.collStates == nil {
		n.collStates = make(map[*treedb.DB]*dbCollectionState)
	}
	n.collStates[db] = st
	return st, nil
}

func (n *Node) closeCollectionStateForDB(db *treedb.DB) error {
	if db == nil {
		return nil
	}
	n.collMu.Lock()
	var st *dbCollectionState
	if n.collStates != nil {
		st = n.collStates[db]
		delete(n.collStates, db)
	}
	n.collMu.Unlock()
	return closeDBCollectionState(st)
}

func (n *Node) closeAllCollectionStates() error {
	n.collMu.Lock()
	states := make([]*dbCollectionState, 0, len(n.collStates))
	for db, st := range n.collStates {
		states = append(states, st)
		delete(n.collStates, db)
	}
	n.collMu.Unlock()
	var firstErr error
	for _, st := range states {
		if err := closeDBCollectionState(st); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func closeDBCollectionState(st *dbCollectionState) error {
	if st == nil {
		return nil
	}
	var firstErr error
	if st.sqlDB != nil {
		if err := st.sqlDB.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if st.mgr != nil {
		if err := st.mgr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	// Never close st.backend directly: NativeSemanticBackend borrows st.db's
	// lifetime and PartitionHost.Close() closes st.db.
	return firstErr
}

func (n *Node) makeNodeApplyFunc(db *treedb.DB) replication.ApplyFunc {
	// Activate NativeSemanticBackend eagerly on the freshly opened quiescent
	// *treedb.DB before any raw StateApplier writes occur so both KV/watermark
	// batches and CollectionManager mutations share the exact same *treedb.DB.
	var initState *dbCollectionState
	if db != nil {
		initState, _ = n.collectionStateForDB(db)
	}
	kvApply := makeKVApplyFunc(db)
	return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		if gateway.IsGatewayPayload(env.Payload) {
			st := initState
			if st == nil {
				var err error
				st, err = n.collectionStateForDB(db)
				if err != nil {
					return nil, err
				}
			}
			return gateway.ApplyPayload(n.baseCtx, st.mgr, st.sqlDB, env)
		}
		return kvApply(batch, env)
	}
}

// nodeGatewayProvider adapts *Node to gateway.HostProvider without creating
// an import cycle or polluting Node's public method set.
type nodeGatewayProvider Node

var _ gateway.HostProvider = (*nodeGatewayProvider)(nil)

func (p *nodeGatewayProvider) NodeID() string {
	return (*Node)(p).ControlPlaneNodeID()
}

func (p *nodeGatewayProvider) RaftNodeID() uint64 {
	return (*Node)(p).cfg.NodeID
}

func (p *nodeGatewayProvider) DefaultPartitionID() string {
	n := (*Node)(p)
	if n.cfg.PartitionID != "" {
		return n.cfg.PartitionID
	}
	n.partsMu.RLock()
	var partID string
	for id := range n.partitions {
		if partID == "" || id < partID {
			partID = id
		}
	}
	n.partsMu.RUnlock()
	return partID
}

func (p *nodeGatewayProvider) LocalHost(partitionID string) *virtuallog.PartitionHost {
	n := (*Node)(p)
	if partitionID != "" {
		if mp := n.getPartition(partitionID); mp != nil && mp.host != nil {
			return mp.host
		}
	}
	return n.host
}

func (p *nodeGatewayProvider) defaultCollectionState() *dbCollectionState {
	n := (*Node)(p)
	host := p.LocalHost(p.DefaultPartitionID())
	if host == nil {
		return nil
	}
	db := host.DB()
	if db == nil {
		return nil
	}
	st, err := n.collectionStateForDB(db)
	if err != nil {
		return nil
	}
	return st
}

func (p *nodeGatewayProvider) CollectionManager() *collections.CollectionManager {
	if st := p.defaultCollectionState(); st != nil {
		return st.mgr
	}
	return nil
}

func (p *nodeGatewayProvider) CollectionBackend() *backenddb.DB {
	if st := p.defaultCollectionState(); st != nil {
		return st.backend
	}
	return nil
}

func (p *nodeGatewayProvider) LocalSQLDB() *stdsql.DB {
	if st := p.defaultCollectionState(); st != nil {
		return st.sqlDB
	}
	return nil
}

// ResolveLeaderHint validates hint strictly against known cluster peer HTTP(S)
// endpoints (never allowing arbitrary unvalidated SSRF redirect targets).
// Node-ID hints such as "node-2" or "2" are resolved via the node's peer table
// or Control Plane membership.
func (p *nodeGatewayProvider) ResolveLeaderHint(ctx context.Context, partitionID, hint string) (string, bool) {
	n := (*Node)(p)
	trimmed := strings.TrimRight(strings.TrimSpace(hint), "/")
	if trimmed == "" {
		return "", false
	}

	knownURLs := make(map[string]struct{}, 8)
	byNodeID := make(map[string]string, 8)
	byRaftID := make(map[uint64]string, 8)
	recordPeer := func(nodeID string, raftID uint64, rawAddr string) {
		u, err := normalizeHTTPURLWithDefaultScheme(rawAddr, n.tls.scheme())
		if err != nil || u == "" {
			return
		}
		knownURLs[u] = struct{}{}
		if nodeID != "" {
			byNodeID[nodeID] = u
		}
		if raftID != 0 {
			byRaftID[raftID] = u
		}
	}

	n.routeMu.RLock()
	for id, u := range n.peerHTTPAddrs {
		recordPeer(fmt.Sprintf("node-%d", id), id, u)
		recordPeer(strconv.FormatUint(id, 10), id, u)
	}
	n.routeMu.RUnlock()

	if n.cpClient != nil {
		if partitionID != "" {
			if route, err := n.lookupRoute(ctx, partitionID, false); err == nil && route != nil {
				if route.Primary != nil {
					recordPeer(route.Primary.NodeID, ParseRaftNodeID(route.Primary.NodeID), route.Primary.Addr)
				}
				for _, rep := range route.Replicas {
					recordPeer(rep.NodeID, ParseRaftNodeID(rep.NodeID), rep.Addr)
				}
			}
		}
		if nodes, err := n.cpClient.ListNodes(ctx); err == nil {
			for _, nd := range nodes {
				if nd != nil {
					recordPeer(nd.NodeID, ParseRaftNodeID(nd.NodeID), nd.Addr)
				}
			}
		}
	}

	// 1. Direct match against known node ID / Raft ID.
	if u, ok := byNodeID[trimmed]; ok {
		return u, true
	}
	if !strings.Contains(trimmed, "://") && !strings.ContainsAny(trimmed, "/:?#") {
		if u, ok := byRaftID[ParseRaftNodeID(trimmed)]; ok {
			return u, true
		}
		return "", false
	}

	// 2. Strict URL validation (http/https, non-empty host, zero query/fragment)
	//    AND exact membership check against known cluster peer URLs.
	if err := validateHTTPBaseURL(trimmed); err != nil {
		return "", false
	}
	if _, ok := knownURLs[trimmed]; ok {
		return trimmed, true
	}
	return "", false
}

func (p *nodeGatewayProvider) PrimaryCandidates(ctx context.Context, partitionID string, forceRefresh bool) ([]string, error) {
	n := (*Node)(p)
	var out []string
	seen := make(map[string]struct{}, 8)
	add := func(raw string) {
		u := strings.TrimRight(strings.TrimSpace(raw), "/")
		if u == "" {
			return
		}
		if _, dup := seen[u]; dup {
			return
		}
		seen[u] = struct{}{}
		out = append(out, u)
	}

	if n.cpClient != nil && partitionID != "" {
		if route, err := n.lookupRoute(ctx, partitionID, forceRefresh); err == nil && route != nil && route.Primary != nil {
			if u, uerr := normalizeHTTPURLWithDefaultScheme(route.Primary.Addr, n.tls.scheme()); uerr == nil && u != "" {
				add(u)
			}
		}
	}

	// Copy static peer HTTP map under brief RLock and release immediately.
	n.routeMu.RLock()
	peerCopy := make(map[uint64]string, len(n.peerHTTPAddrs))
	for id, u := range n.peerHTTPAddrs {
		peerCopy[id] = u
	}
	n.routeMu.RUnlock()

	if len(peerCopy) > 0 {
		// Prioritize the Raft leader if known from the local Safekeeper loglet.
		if host := p.LocalHost(partitionID); host != nil {
			if vl := host.VirtualLog(); vl != nil {
				if sk, ok := vl.ActiveLoglet().(*safekeeper.Loglet); ok {
					if leaderID := sk.LeaderID(); leaderID != 0 {
						if u, ok := peerCopy[leaderID]; ok {
							add(u)
						}
					}
				}
			}
		}
		ids := make([]uint64, 0, len(peerCopy))
		for id := range peerCopy {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			add(peerCopy[id])
		}
	}
	return out, nil
}

func (p *nodeGatewayProvider) ForwardHTTPClient() *http.Client {
	return (*Node)(p).forwardClient
}

func (p *nodeGatewayProvider) SelfHTTPURL() string {
	return (*Node)(p).AdvertiseHTTPURL()
}

func (p *nodeGatewayProvider) RecordWrite(partitionID string) {
	n := (*Node)(p)
	if mp := n.getPartition(partitionID); mp != nil {
		mp.recordWrite()
	}
}

func (p *nodeGatewayProvider) IsClosed() bool {
	n := (*Node)(p)
	return n.isClosed() || n.isClockFencedFast()
}
