// Command treedb-controlplane runs TreeDB's self-managing Cloud Control Plane
// daemon: CAS-fenced cluster metadata store, constraint-first placement
// macro-optimizer, background liveness + reconcile loop, and pure-Go HTTP/JSON
// API backed by RemoteClusterExecutor.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
)

const maxAdminBodyBytes = 1 << 20 // 1 MiB

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatalf("treedb-controlplane: %v", err)
	}
}

func run(args []string) error {
	if len(args) > 0 && args[0] == "dr-recover" {
		return runDRRecover(args[1:], os.Stdout)
	}
	fs := flag.NewFlagSet("treedb-controlplane", flag.ContinueOnError)
	var (
		storeType            = fs.String("store", "memory", "metadata store backend: memory, fs, or metaraft")
		dataDir              = fs.String("data-dir", "", "data directory for -store=fs or -store=metaraft")
		s3Prefix             = fs.String("s3-prefix", "", "metadata store object prefix (for -store=fs)")
		objPrefix            = fs.String("objstore-prefix", "", "partition object-store key prefix passed to compute nodes")
		listenAddr           = fs.String("listen", "127.0.0.1:7300", "HTTP/JSON listen address")
		reconcileInterval    = fs.Duration("reconcile-interval", time.Second, "background health & reconcile interval (0 disables background loop)")
		suspectAfter         = fs.Duration("suspect-after", 15*time.Second, "heartbeat silence duration before marking a node suspect")
		deadAfter            = fs.Duration("dead-after", 45*time.Second, "heartbeat silence duration before marking a node dead")
		coldIdle             = fs.Duration("cold-idle", 15*time.Minute, "write-inactivity duration before demoting Hot -> Cold")
		hotPromoteQPS        = fs.Float64("hot-promote-qps", 10.0, "sustained write QPS threshold to promote Cold -> Hot")
		moveCooldown         = fs.Duration("move-cooldown", 5*time.Minute, "per-partition inertia cooldown for efficiency & tiering moves")
		replicationFactor    = fs.Int("replication-factor", 3, "Safekeeper Raft quorum replication factor for Hot partitions")
		warmStandbys         = fs.Int("warm-standbys", 2, "target warm standby count for Hot partitions (<0 for 0)")
		executorMode         = fs.String("executor", "remote", "cluster executor mode: remote or noop")
		safekeeperAdminToken = fs.String("safekeeper-admin-token", "", "optional bearer token sent on Safekeeper admin HTTP requests")
		controllerID         = fs.String("controller-id", "", "optional control-plane controller identifier")
		raftNodeID           = fs.Uint64("raft-node-id", 0, "local Meta-Raft voter ID (required when -store=metaraft)")
		raftAddr             = fs.String("raft-addr", "", "Meta-Raft TCP listen address (required when -store=metaraft)")
		raftPeers            = fs.String("raft-peers", "", "comma-separated Meta-Raft peer map id=host:port (required when -store=metaraft)")
		httpPeers            = fs.String("http-peers", "", "comma-separated control-plane HTTP peer map id=http://host:port for leader forwarding")
		leaderForwardMode    = fs.String("leader-forward", "proxy", "non-leader HTTP forwarding mode for -store=metaraft: proxy or redirect")
		raftDisableSync      = fs.Bool("raft-disable-sync", false, "disable fsync on Meta-Raft local WAL (testing/benchmarks only)")
		tlsCertFile          = fs.String("tls-cert", "", "path to PEM-encoded TLS certificate for cluster mTLS 1.3")
		tlsKeyFile           = fs.String("tls-key", "", "path to PEM-encoded TLS private key for cluster mTLS 1.3")
		tlsCAFile            = fs.String("tls-ca", "", "path to PEM-encoded root CA bundle for verifying cluster peers/clients")
		tlsRequireClient     = fs.Bool("tls-require-client-cert", false, "require and verify client X.509 certificates on HTTP endpoints")
		tlsReloadInterval    = fs.Duration("tls-reload-interval", tlsconfig.DefaultReloadCheckInterval, "background check interval for hot-reloading rotated TLS certificates on disk")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}

	var (
		store      controlplane.MetadataStore
		tlsBundle  *tlsconfig.DynamicCertBundle
		cleanupFns []func()
		err        error
	)
	defer func() {
		for i := len(cleanupFns) - 1; i >= 0; i-- {
			cleanupFns[i]()
		}
	}()

	tlsCfg := tlsconfig.Config{
		CertFile:            *tlsCertFile,
		KeyFile:             *tlsKeyFile,
		CAFile:              *tlsCAFile,
		RequireClientCert:   *tlsRequireClient,
		ReloadCheckInterval: *tlsReloadInterval,
		EnableSIGHUP:        true,
		Logger:              log.Printf,
	}
	if tlsCfg.Enabled() {
		if err := tlsCfg.Validate(); err != nil {
			return err
		}
		if strings.TrimSpace(tlsCfg.CertFile) == "" || strings.TrimSpace(tlsCfg.KeyFile) == "" {
			return fmt.Errorf("%w: controlplane TLS requires both -tls-cert and -tls-key", tlsconfig.ErrInvalidConfig)
		}
		tlsBundle, err = tlsconfig.NewDynamicCertBundle(tlsCfg)
		if err != nil {
			return fmt.Errorf("init controlplane TLS bundle: %w", err)
		}
		cleanupFns = append(cleanupFns, func() { _ = tlsBundle.Close() })
	}

	switch strings.ToLower(strings.TrimSpace(*storeType)) {
	case "memory":
		store = controlplane.NewMemoryStore()
	case "fs":
		dir := strings.TrimSpace(*dataDir)
		if dir == "" {
			return fmt.Errorf("-data-dir is required when -store=fs")
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create data dir %q: %w", dir, err)
		}
		fsBackend, err := objstore.NewFSBackend(dir)
		if err != nil {
			return fmt.Errorf("open fs backend %q: %w", dir, err)
		}
		store, err = controlplane.NewObjStoreMetadataStore(fsBackend, *s3Prefix)
		if err != nil {
			return fmt.Errorf("init fs metadata store: %w", err)
		}
	case "metaraft":
		if *raftNodeID == 0 {
			return fmt.Errorf("-raft-node-id must be > 0 when -store=metaraft")
		}
		if strings.TrimSpace(*raftAddr) == "" {
			return fmt.Errorf("-raft-addr is required when -store=metaraft")
		}
		peerAddrs, nodeIDs, err := parsePeerMap(*raftPeers, false)
		if err != nil {
			return fmt.Errorf("parse -raft-peers: %w", err)
		}
		if _, ok := peerAddrs[*raftNodeID]; !ok {
			return fmt.Errorf("-raft-node-id %d not present in -raft-peers", *raftNodeID)
		}
		httpPeerAddrs, _, err := parsePeerMap(*httpPeers, true)
		if err != nil {
			return fmt.Errorf("parse -http-peers: %w", err)
		}

		remotePeers := make(map[uint64]string, len(peerAddrs))
		for id, addr := range peerAddrs {
			if id != *raftNodeID {
				remotePeers[id] = addr
			}
		}
		tcpCfg := tcp.TCPConfig{
			ListenAddr: strings.TrimSpace(*raftAddr),
			Peers:      remotePeers,
		}
		if tlsBundle != nil {
			reqClient := tlsCfg.RequireClientCert || tlsBundle.CACertPool() != nil
			var raftRoles []tlsconfig.Role
			if reqClient {
				raftRoles = []tlsconfig.Role{tlsconfig.RoleControlPlane}
			}
			tcpCfg.TLSConfig = tlsBundle.ServerTLSConfig(tlsconfig.ServerOptions{
				RequireClientCert:  &reqClient,
				AllowedClientRoles: raftRoles,
			})
			clientOpts := tlsconfig.ClientOptions{
				AllowedServerRoles: raftRoles,
			}
			tcpCfg.GetClientTLSConfig = func(addr string) (*tls.Config, error) {
				return tlsBundle.ClientTLSConfigForAddr(addr, clientOpts)
			}
			if reqClient {
				tcpCfg.PeerAuthorizer = tcp.RolePeerAuthorizer(tlsconfig.RoleControlPlane)
			}
		}
		tr, err := tcp.NewTCPTransport(tcpCfg)
		if err != nil {
			return fmt.Errorf("start metaraft tcp transport on %q: %w", *raftAddr, err)
		}
		cleanupFns = append(cleanupFns, func() { _ = tr.Close() })

		metaStore, err := controlplane.NewMetaRaftStore(context.Background(), controlplane.MetaRaftConfig{
			LocalNodeID:            *raftNodeID,
			NodeIDs:                nodeIDs,
			DataDir:                strings.TrimSpace(*dataDir),
			Transport:              tr,
			PeerAddrs:              peerAddrs,
			PeerHTTPAddrs:          httpPeerAddrs,
			DisableWALSync:         *raftDisableSync,
			AllowNoSnapshotBackend: true,
		})
		if err != nil {
			return fmt.Errorf("init metaraft metadata store: %w", err)
		}
		cleanupFns = append(cleanupFns, func() { _ = metaStore.Close() })
		store = metaStore
	default:
		return fmt.Errorf("unsupported -store %q (want memory, fs, or metaraft)", *storeType)
	}

	var (
		executor   controlplane.ClusterExecutor
		remoteExec *node.RemoteClusterExecutor
	)
	switch strings.ToLower(strings.TrimSpace(*executorMode)) {
	case "remote":
		var execHTTPClient *http.Client
		if tlsBundle != nil {
			var peerRoles []tlsconfig.Role
			if tlsCfg.RequireClientCert || tlsBundle.CACertPool() != nil {
				peerRoles = []tlsconfig.Role{tlsconfig.RoleNode, tlsconfig.RoleSafekeeper}
			}
			execHTTPClient = tlsconfig.NewBundleHTTPClient(
				tlsBundle,
				tlsconfig.ClientOptions{AllowedServerRoles: peerRoles},
				3*time.Second,
				30*time.Second,
				0,
			)
		}
		remoteExec, err = node.NewRemoteClusterExecutor(node.RemoteClusterExecutorConfig{
			Store:                store,
			Prefix:               *objPrefix,
			SafekeeperAdminToken: *safekeeperAdminToken,
			HTTPClient:           execHTTPClient,
		})
		if err != nil {
			return fmt.Errorf("init remote cluster executor: %w", err)
		}
		executor = remoteExec
	case "noop":
		executor = controlplane.NoopExecutor{}
	default:
		return fmt.Errorf("unsupported -executor %q (want remote or noop)", *executorMode)
	}

	plannerCfg := controlplane.DefaultPlannerConfig()
	plannerCfg.ReplicationFactor = *replicationFactor
	plannerCfg.WarmStandbyCount = *warmStandbys
	plannerCfg.ColdIdleThreshold = *coldIdle
	plannerCfg.HotPromoteQPS = *hotPromoteQPS
	plannerCfg.MoveCooldown = *moveCooldown

	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:          store,
		Executor:       executor,
		PlannerConfig:  plannerCfg,
		ControllerID:   *controllerID,
		SuspectTimeout: *suspectAfter,
		DeadTimeout:    *deadAfter,
	})
	if err != nil {
		return fmt.Errorf("init controller: %w", err)
	}

	var proxyHTTPClient *http.Client
	if tlsBundle != nil {
		var cpRoles []tlsconfig.Role
		if tlsCfg.RequireClientCert || tlsBundle.CACertPool() != nil {
			cpRoles = []tlsconfig.Role{tlsconfig.RoleControlPlane}
		}
		proxyHTTPClient = tlsconfig.NewBundleHTTPClient(
			tlsBundle,
			tlsconfig.ClientOptions{AllowedServerRoles: cpRoles},
			5*time.Second,
			15*time.Second,
			30*time.Second,
		)
	}

	cpSrv, err := controlplane.NewServer(ctrl, controlplane.ServerConfig{
		Addr:              *listenAddr,
		MaxBodyBytes:      maxAdminBodyBytes,
		LeaderForwardMode: controlplane.LeaderForwardMode(strings.ToLower(strings.TrimSpace(*leaderForwardMode))),
		ProxyHTTPClient:   proxyHTTPClient,
	})
	if err != nil {
		return fmt.Errorf("init controlplane server: %w", err)
	}

	handler := buildControlPlaneMux(ctrl, cpSrv, remoteExec)
	if tlsBundle != nil {
		// Enforce peer X.509 SAN role authorization OUTSIDE WrapLeaderForward
		// so a follower rejects unauthorized callers before proxying with its
		// own controlplane-role client certificate.
		handler = node.WrapControlPlaneHTTP(tlsBundle, tlsCfg.RequireClientCert, handler)
	}

	ln, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		return fmt.Errorf("listen %q: %w", *listenAddr, err)
	}
	if tlsBundle != nil {
		reqClient := tlsCfg.RequireClientCert
		var allowed []tlsconfig.Role
		if reqClient || tlsBundle.CACertPool() != nil {
			allowed = []tlsconfig.Role{
				tlsconfig.RoleControlPlane,
				tlsconfig.RoleNode,
				tlsconfig.RoleSafekeeper,
				tlsconfig.RoleClient,
			}
		}
		ln = tls.NewListener(ln, tlsBundle.ServerTLSConfig(tlsconfig.ServerOptions{
			RequireClientCert:  &reqClient,
			AllowedClientRoles: allowed,
		}))
	}

	httpSrv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	if *reconcileInterval > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(*reconcileInterval)
			defer ticker.Stop()
			for {
				select {
				case <-sigCtx.Done():
					return
				case <-ticker.C:
					recCtx, cancel := context.WithTimeout(sigCtx, 30*time.Second)
					actions, rerr := ctrl.ReconcileOnce(recCtx)
					cancel()
					if len(actions) > 0 {
						log.Printf("treedb-controlplane reconciled %d action(s)", len(actions))
					}
					if rerr != nil && !errors.Is(rerr, context.Canceled) && !errors.Is(rerr, controlplane.ErrNotLeader) {
						log.Printf("treedb-controlplane reconcile error: %v", rerr)
					}
				}
			}
		}()
	}

	srvErrCh := make(chan error, 1)
	go func() {
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			srvErrCh <- err
		}
		close(srvErrCh)
	}()

	log.Printf("treedb-controlplane listening addr=%s store=%s executor=%s reconcile=%s suspect=%s dead=%s",
		ln.Addr().String(), *storeType, *executorMode, *reconcileInterval, *suspectAfter, *deadAfter)

	select {
	case err := <-srvErrCh:
		stop()
		wg.Wait()
		if err != nil {
			return fmt.Errorf("http serve: %w", err)
		}
		return nil
	case <-sigCtx.Done():
		log.Printf("treedb-controlplane shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			_ = httpSrv.Close()
		}
		wg.Wait()
		return nil
	}
}

func buildControlPlaneMux(ctrl *controlplane.Controller, cpSrv *controlplane.Server, remoteExec *node.RemoteClusterExecutor) http.Handler {
	mux := http.NewServeMux()

	// POST /v1/partitions creates metadata via Controller AND mounts the new
	// partition across its assigned Safekeepers, Primary, and Warm Standbys.
	mux.HandleFunc("POST /v1/partitions", func(w http.ResponseWriter, r *http.Request) {
		var req controlplane.CreatePartitionRequest
		if err := decodeStrictJSON(w, r, &req); err != nil {
			writeControlPlaneErr(w, err)
			return
		}
		part, err := ctrl.CreatePartition(r.Context(), req.PartitionID, req.Tier)
		if err != nil {
			writeControlPlaneErr(w, err)
			return
		}
		if remoteExec != nil {
			if merr := remoteExec.MountPartition(r.Context(), part); merr != nil {
				writeJSONResp(w, http.StatusBadGateway, map[string]any{
					"error": fmt.Sprintf("partition %q created in metadata but mount failed: %v", part.PartitionID, merr),
					"code":  "mount_failed",
				})
				return
			}
		}
		writeJSONResp(w, http.StatusCreated, part)
	})

	// Explicit idempotent mount helper for retries or pre-created partitions.
	mux.HandleFunc("POST /v1/partitions/{id}/mount", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		part, err := ctrl.GetPartition(r.Context(), id)
		if err != nil {
			writeControlPlaneErr(w, err)
			return
		}
		if remoteExec != nil {
			if merr := remoteExec.MountPartition(r.Context(), part); merr != nil {
				writeJSONResp(w, http.StatusBadGateway, map[string]any{
					"error": merr.Error(),
					"code":  "mount_failed",
				})
				return
			}
		}
		writeJSONResp(w, http.StatusOK, part)
	})

	// POST /v1/partitions/{id}/migrate-tier aliases POST /v1/partitions/{id}/migrate.
	mux.HandleFunc("POST /v1/partitions/{id}/migrate-tier", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		var req controlplane.MigrateTierRequest
		if err := decodeStrictJSON(w, r, &req); err != nil {
			writeControlPlaneErr(w, err)
			return
		}
		part, err := ctrl.MigrateTier(r.Context(), id, req.TargetTier)
		if err != nil {
			writeControlPlaneErr(w, err)
			return
		}
		writeJSONResp(w, http.StatusOK, part)
	})

	// Delegate all other routes to controlplane.Server and wrap the entire mux
	// with automatic leader forwarding when backed by a LeaderAwareStore.
	mux.Handle("/", cpSrv.Handler())
	return cpSrv.WrapLeaderForward(mux)
}

func parsePeerMap(spec string, requireURL bool) (map[uint64]string, []uint64, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		if requireURL {
			return nil, nil, nil
		}
		return nil, nil, fmt.Errorf("peer map is empty")
	}
	out := make(map[uint64]string)
	var ids []uint64
	for _, entry := range strings.Split(spec, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		eq := strings.IndexByte(entry, '=')
		if eq <= 0 || eq == len(entry)-1 {
			return nil, nil, fmt.Errorf("invalid peer entry %q (want id=addr)", entry)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(entry[:eq]), 10, 64)
		if err != nil || id == 0 {
			return nil, nil, fmt.Errorf("invalid peer node id in %q", entry)
		}
		addr := strings.TrimSpace(entry[eq+1:])
		if requireURL {
			parsed, perr := url.Parse(addr)
			if perr != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
				parsed.Host == "" || parsed.User != nil || parsed.Opaque != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
				return nil, nil, fmt.Errorf("invalid peer URL %q (want clean http(s)://host[:port])", addr)
			}
			addr = strings.TrimRight(parsed.String(), "/")
		}
		if _, dup := out[id]; dup {
			return nil, nil, fmt.Errorf("duplicate peer node id %d", id)
		}
		out[id] = addr
		ids = append(ids, id)
	}
	if len(ids) == 0 && !requireURL {
		return nil, nil, fmt.Errorf("peer map has no valid entries")
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return out, ids, nil
}

func decodeStrictJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	if r.Body == nil {
		return fmt.Errorf("%w: empty request body", controlplane.ErrInvalidArgument)
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxAdminBodyBytes))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return maxErr
		}
		return fmt.Errorf("%w: read request body: %v", controlplane.ErrInvalidArgument, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: decode json body: %v", controlplane.ErrInvalidArgument, err)
	}
	var extra struct{}
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("%w: trailing data in json body", controlplane.ErrInvalidArgument)
	}
	return nil
}

func writeControlPlaneErr(w http.ResponseWriter, err error) {
	var maxErr *http.MaxBytesError
	switch {
	case errors.As(err, &maxErr):
		writeJSONResp(w, http.StatusRequestEntityTooLarge, map[string]string{"error": err.Error(), "code": "body_too_large"})
	case errors.Is(err, controlplane.ErrInvalidArgument):
		writeJSONResp(w, http.StatusBadRequest, map[string]string{"error": err.Error(), "code": "invalid_argument"})
	case errors.Is(err, controlplane.ErrNotFound):
		writeJSONResp(w, http.StatusNotFound, map[string]string{"error": err.Error(), "code": "not_found"})
	case errors.Is(err, controlplane.ErrAlreadyExists):
		writeJSONResp(w, http.StatusConflict, map[string]string{"error": err.Error(), "code": "already_exists"})
	case errors.Is(err, controlplane.ErrMigrationInProgress):
		writeJSONResp(w, http.StatusConflict, map[string]string{"error": err.Error(), "code": "migration_in_progress"})
	case errors.Is(err, controlplane.ErrNoCapacity):
		writeJSONResp(w, http.StatusConflict, map[string]string{"error": err.Error(), "code": "no_capacity"})
	case errors.Is(err, controlplane.ErrConflict):
		writeJSONResp(w, http.StatusConflict, map[string]string{"error": err.Error(), "code": "conflict"})
	case errors.Is(err, controlplane.ErrNotLeader):
		writeJSONResp(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error(), "code": "not_leader"})
	case errors.Is(err, controlplane.ErrUnsupportedOperation):
		writeJSONResp(w, http.StatusNotImplemented, map[string]string{"error": err.Error(), "code": "unsupported_operation"})
	default:
		writeJSONResp(w, http.StatusInternalServerError, map[string]string{"error": err.Error(), "code": "internal"})
	}
}

func writeJSONResp(w http.ResponseWriter, status int, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, `{"error":"marshal response failed","code":"internal"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}
