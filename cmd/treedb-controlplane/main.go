// Command treedb-controlplane runs TreeDB's self-managing Cloud Control Plane
// daemon: CAS-fenced cluster metadata store, constraint-first placement
// macro-optimizer, background liveness + reconcile loop, and pure-Go HTTP/JSON
// API backed by RemoteClusterExecutor.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/controlplane"
)

const maxAdminBodyBytes = 1 << 20 // 1 MiB

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatalf("treedb-controlplane: %v", err)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("treedb-controlplane", flag.ContinueOnError)
	var (
		storeType            = fs.String("store", "memory", "metadata store backend: memory or fs")
		dataDir              = fs.String("data-dir", "", "data directory for -store=fs")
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
	)
	if err := fs.Parse(args); err != nil {
		return err
	}

	var (
		store controlplane.MetadataStore
		err   error
	)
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
	default:
		return fmt.Errorf("unsupported -store %q (want memory or fs)", *storeType)
	}

	var (
		executor   controlplane.ClusterExecutor
		remoteExec *node.RemoteClusterExecutor
	)
	switch strings.ToLower(strings.TrimSpace(*executorMode)) {
	case "remote":
		remoteExec, err = node.NewRemoteClusterExecutor(node.RemoteClusterExecutorConfig{
			Store:                store,
			Prefix:               *objPrefix,
			SafekeeperAdminToken: *safekeeperAdminToken,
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

	cpSrv, err := controlplane.NewServer(ctrl, controlplane.ServerConfig{
		Addr:         *listenAddr,
		MaxBodyBytes: maxAdminBodyBytes,
	})
	if err != nil {
		return fmt.Errorf("init controlplane server: %w", err)
	}

	handler := buildControlPlaneMux(ctrl, cpSrv, remoteExec)

	ln, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		return fmt.Errorf("listen %q: %w", *listenAddr, err)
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
					if rerr != nil && !errors.Is(rerr, context.Canceled) {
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

	// Delegate all other routes to controlplane.Server.
	mux.Handle("/", cpSrv.Handler())
	return mux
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
