package node

import (
	"context"
	"crypto/rand"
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-cluster/loglet/s3cas"
	"github.com/tree-db/treedb-cluster/loglet/safekeeper"
	"github.com/tree-db/treedb-cluster/transport/tcp"
	"github.com/tree-db/treedb-cluster/virtuallog"
)

const (
	kvKeyPrefix             = "kv/"
	followSealPollInterval  = 20 * time.Millisecond
	defaultFollowSealWait   = 15 * time.Second
	defaultObjDialTimeout   = 5 * time.Second
	defaultObjHeaderTimeout = 30 * time.Second
)

type kvOp string

const (
	kvOpPut    kvOp = "put"
	kvOpDelete kvOp = "delete"
)

type kvCommand struct {
	Op    kvOp   `json:"op"`
	Key   string `json:"key"`
	Value []byte `json:"value,omitempty"`
}

func kvApplyFunc(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
	var cmd kvCommand
	if err := json.Unmarshal(env.Payload, &cmd); err != nil {
		return nil, fmt.Errorf("kv apply: decode command: %w", err)
	}
	if cmd.Key == "" {
		return nil, fmt.Errorf("%w: kv command key is empty", virtuallog.ErrInvalidConfig)
	}
	dbKey := make([]byte, len(kvKeyPrefix)+len(cmd.Key))
	copy(dbKey, kvKeyPrefix)
	copy(dbKey[len(kvKeyPrefix):], cmd.Key)

	switch cmd.Op {
	case kvOpPut:
		if err := batch.Set(dbKey, cmd.Value); err != nil {
			return nil, err
		}
		return nil, nil
	case kvOpDelete:
		if err := batch.Delete(dbKey); err != nil {
			return nil, err
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("%w: unsupported kv op %q", virtuallog.ErrInvalidConfig, cmd.Op)
	}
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

// Node is a runnable TreeDB cluster daemon supporting ModeSelfHosted (zero S3),
// ModeCloudHot (disaggregated Safekeeper pool + S3), and ModeCloudCold (S3 CAS).
type Node struct {
	cfg           NodeConfig
	dbDir         string
	bootNonce     string
	reqSeq        atomic.Uint64
	raftTransport *tcp.TCPTransport
	p2pSrv        *tcp.P2PSnapshotServer
	objBackend    objstore.Backend
	host          *virtuallog.PartitionHost
	p2pRestoredWM *replication.Watermark

	httpLn     net.Listener
	httpSrv    *http.Server
	baseCtx    context.Context
	baseCancel context.CancelFunc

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
	if err := os.MkdirAll(normCfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("node: create data dir %q: %w", normCfg.DataDir, err)
	}

	var nonceBuf [8]byte
	if _, err := rand.Read(nonceBuf[:]); err != nil {
		return nil, fmt.Errorf("node: generate boot nonce: %w", err)
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:        normCfg,
		bootNonce:  hex.EncodeToString(nonceBuf[:]),
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
	}

	cleanup := true
	defer func() {
		if cleanup {
			baseCancel()
			if n.httpLn != nil {
				_ = n.httpLn.Close()
			}
			if n.p2pSrv != nil {
				_ = n.p2pSrv.Close(context.Background())
			}
			if n.host != nil {
				_ = n.host.Close()
			}
			if n.raftTransport != nil {
				_ = n.raftTransport.Close()
			}
		}
	}()

	dbDir := filepath.Join(normCfg.DataDir, "db")
	n.dbDir = dbDir

	switch normCfg.Mode {
	case ModeSelfHosted:
		transport, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr: normCfg.RaftAddr,
			Peers:      filterRemotePeers(normCfg.NodeID, normCfg.Peers),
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
				ListenAddr:  normCfg.P2PAddr,
				Backend:     fsBackend,
				AllowWrites: false,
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
				wm, restored, err := bootstrapFromP2PSnapshot(ctx, normCfg.P2PSnapshotURL, normCfg.S3.Prefix, dbDir, n.objBackend)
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

	initialLoglet, err := n.openLoglet(ctx, normCfg.Epoch, normCfg.Role == virtuallog.RoleFollower)
	if err != nil {
		return nil, fmt.Errorf("node: open initial epoch %d loglet: %w", normCfg.Epoch, err)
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

	hostCfg := virtuallog.PartitionHostConfig{
		PartitionID:            normCfg.PartitionID,
		OwnerID:                normCfg.OwnerID,
		DBDir:                  dbDir,
		Backend:                hostBackend,
		Prefix:                 normCfg.S3.Prefix,
		Loglet:                 initialLoglet,
		ApplyFunc:              kvApplyFunc,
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
		return nil, fmt.Errorf("node: open partition host: %w", err)
	}
	n.host = host

	httpLn, err := net.Listen("tcp", normCfg.HTTPAddr)
	if err != nil {
		return nil, fmt.Errorf("node: listen http %q: %w", normCfg.HTTPAddr, err)
	}
	n.httpLn = httpLn

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", n.handleHealthz)
	mux.HandleFunc("/kv/", n.handleKV)
	mux.HandleFunc("/admin/promote", n.handleAdminPromote)
	mux.HandleFunc("/admin/follow-epoch", n.handleAdminFollowEpoch)
	mux.HandleFunc("/admin/checkpoint", n.handleAdminCheckpoint)
	mux.HandleFunc("/admin/status", n.handleAdminStatus)

	n.httpSrv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: normCfg.ReadHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}

	go func() {
		_ = n.httpSrv.Serve(httpLn)
	}()

	cleanup = false
	return n, nil
}

// HTTPAddr returns the bound HTTP listener address (host:port).
func (n *Node) HTTPAddr() string {
	return n.httpLn.Addr().String()
}

// HTTPURL returns the base HTTP URL of the node.
func (n *Node) HTTPURL() string {
	return "http://" + n.HTTPAddr()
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

// Status returns a snapshot of the node's current role, epoch, watermark, and endpoints.
func (n *Node) Status() (NodeStatus, error) {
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
		n.baseCancel()
		if n.httpSrv != nil {
			if err := n.httpSrv.Shutdown(ctx); err != nil {
				n.closeErr = err
				_ = n.httpSrv.Close()
			}
		}
		if n.p2pSrv != nil {
			if err := n.p2pSrv.Close(ctx); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
		}

		n.adminMu.Lock()
		n.closed = true
		retired := append([]virtuallog.Loglet(nil), n.retiredLoglets...)
		n.retiredLoglets = nil
		n.adminMu.Unlock()

		if n.host != nil {
			if err := n.host.Close(); err != nil && n.closeErr == nil {
				n.closeErr = err
			}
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
	})
	return n.closeErr
}

func (n *Node) openLoglet(ctx context.Context, epoch uint64, readOnly bool) (virtuallog.Loglet, error) {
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
			PartitionID:   n.cfg.PartitionID,
			Epoch:         epoch,
			NodeIDs:       n.cfg.NodeIDs,
			LocalNodeID:   n.cfg.NodeID,
			TickInterval:  n.cfg.TickInterval,
			ElectionTick:  n.cfg.ElectionTick,
			HeartbeatTick: n.cfg.HeartbeatTick,
			Transport:     n.raftTransport.ScopedTransport(groupKey),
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
) (replication.Watermark, bool, error) {
	client, err := tcp.NewP2PSnapshotClient(p2pURL, nil)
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
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func (n *Node) handleKV(w http.ResponseWriter, r *http.Request) {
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
	payload, err := json.Marshal(kvCommand{
		Op:    kvOpPut,
		Key:   key,
		Value: val,
	})
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, errCodeInternal, err.Error())
		return
	}
	n.proposeKV(w, r, payload)
}

func (n *Node) handleKVDelete(w http.ResponseWriter, r *http.Request, key string) {
	payload, err := json.Marshal(kvCommand{
		Op:  kvOpDelete,
		Key: key,
	})
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, errCodeInternal, err.Error())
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
