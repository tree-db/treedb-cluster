// Command treedb-safekeeper runs a standalone disaggregated Raft WAL daemon
// for Mode B (cloud-hot) 3-AZ Safekeeper pools, supporting dynamic group
// opening, online ConfChangeV2 membership changes, and Control Plane heartbeats.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/tree-db/treedb-distributed/node"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatalf("treedb-safekeeper: %v", err)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("treedb-safekeeper", flag.ContinueOnError)
	var (
		configPath         = fs.String("config", "", "path to optional JSON config file")
		nodeIDFlag         = fs.String("node-id", "", "Safekeeper node ID (numeric Raft ID like 1, or control-plane string ID like sk-1)")
		raftIDFlag         = fs.Uint64("raft-id", 0, "optional explicit Raft uint64 node ID (overrides derived ID from -node-id)")
		controlPlaneURL    = fs.String("controlplane-url", "", "Control Plane base HTTP URL for node registration & heartbeats")
		azFlag             = fs.String("az", "", "availability zone label registered with Control Plane")
		dataDir            = fs.String("data-dir", "", "directory for persistent DiskWALStore segments")
		httpAddr           = fs.String("http-addr", "127.0.0.1:7500", "HTTP/JSON API listen address")
		raftAddr           = fs.String("raft-addr", "127.0.0.1:7400", "TCP Raft transport listen address")
		advertiseRaftAddr  = fs.String("advertise-raft-addr", "", "advertised TCP Raft address registered with Control Plane")
		adminListen        = fs.String("admin-listen", "", "optional HTTP/JSON admin listen address (defaults to -http-addr)")
		advertiseAdminAddr = fs.String("advertise-admin-addr", "", "advertised HTTP/Admin base URL registered with Control Plane")
		adminToken         = fs.String("admin-token", "", "optional bearer token required on /v1/safekeeper/* admin endpoints")
		joinFlag           = fs.Bool("join", false, "start as a joining Safekeeper member for online ConfChangeV2 admission")
		heartbeatInterval  = fs.Duration("heartbeat-interval", 2*time.Second, "Control Plane heartbeat interval")
		peersFlag          = fs.String("peers", "", "comma-separated Raft peers (e.g. 1=127.0.0.1:7401,2=127.0.0.1:7402,3=127.0.0.1:7403)")
		tickInterval       = fs.Duration("tick-interval", 10*time.Millisecond, "Raft tick interval")
		electionTick       = fs.Int("election-tick", 10, "Raft election timeout in ticks")
		heartbeatTick      = fs.Int("heartbeat-tick", 1, "Raft heartbeat interval in ticks")
		disableWALSync     = fs.Bool("disable-wal-sync", false, "disable per-batch WAL fsync (testing only)")
		tlsCertFile        = fs.String("tls-cert", "", "path to PEM-encoded TLS certificate for cluster mTLS 1.3")
		tlsKeyFile         = fs.String("tls-key", "", "path to PEM-encoded TLS private key for cluster mTLS 1.3")
		tlsCAFile          = fs.String("tls-ca", "", "path to PEM-encoded root CA bundle for verifying cluster peers/clients")
		tlsRequireClient   = fs.Bool("tls-require-client-cert", false, "require and verify client X.509 certificates on HTTP endpoints")
		tlsReloadInterval  = fs.Duration("tls-reload-interval", 5*time.Second, "background check interval for hot-reloading rotated TLS certificates on disk")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}

	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		setFlags[f.Name] = true
	})

	var cfg node.SafekeeperServerConfig
	if *configPath != "" {
		if err := node.LoadJSONConfig(*configPath, &cfg); err != nil {
			return err
		}
	}

	if setFlags["node-id"] {
		rawID := strings.TrimSpace(*nodeIDFlag)
		cfg.ControlPlaneNodeID = rawID
		if !setFlags["raft-id"] && rawID != "" {
			cfg.NodeID = node.ParseRaftNodeID(rawID)
		}
	}
	if setFlags["raft-id"] && *raftIDFlag > 0 {
		cfg.NodeID = *raftIDFlag
	}
	if setFlags["controlplane-url"] {
		cfg.ControlPlaneURL = *controlPlaneURL
	}
	if setFlags["az"] {
		cfg.AZ = *azFlag
	}
	if setFlags["data-dir"] || cfg.DataDir == "" {
		cfg.DataDir = *dataDir
	}
	if setFlags["admin-listen"] && !setFlags["http-addr"] && cfg.HTTPAddr == "" {
		cfg.HTTPAddr = *adminListen
	} else {
		if setFlags["http-addr"] || cfg.HTTPAddr == "" {
			cfg.HTTPAddr = *httpAddr
		}
		if setFlags["admin-listen"] {
			cfg.AdminAddr = *adminListen
		}
	}
	if setFlags["raft-addr"] || cfg.RaftAddr == "" {
		cfg.RaftAddr = *raftAddr
	}
	if setFlags["advertise-raft-addr"] {
		cfg.AdvertiseRaftAddr = *advertiseRaftAddr
	}
	if setFlags["advertise-admin-addr"] {
		cfg.AdvertiseAdminAddr = *advertiseAdminAddr
	}
	if setFlags["admin-token"] {
		cfg.AdminBearerToken = *adminToken
	}
	if setFlags["join"] {
		cfg.Join = *joinFlag
	}
	if setFlags["heartbeat-interval"] || cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = *heartbeatInterval
	}
	if setFlags["peers"] {
		peers, err := node.ParsePeersFlag(*peersFlag)
		if err != nil {
			return err
		}
		cfg.Peers = peers
	}
	if setFlags["tick-interval"] || cfg.TickInterval == 0 {
		cfg.TickInterval = *tickInterval
	}
	if setFlags["election-tick"] || cfg.ElectionTick == 0 {
		cfg.ElectionTick = *electionTick
	}
	if setFlags["heartbeat-tick"] || cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = *heartbeatTick
	}
	if setFlags["disable-wal-sync"] {
		cfg.DisableWALSync = *disableWALSync
	}
	if setFlags["tls-cert"] {
		cfg.TLS.CertFile = *tlsCertFile
	}
	if setFlags["tls-key"] {
		cfg.TLS.KeyFile = *tlsKeyFile
	}
	if setFlags["tls-ca"] {
		cfg.TLS.CAFile = *tlsCAFile
	}
	if setFlags["tls-require-client-cert"] {
		cfg.TLS.RequireClientCert = *tlsRequireClient
	}
	if setFlags["tls-reload-interval"] {
		cfg.TLS.ReloadCheckInterval = *tlsReloadInterval
	}

	srv, err := node.NewSafekeeperServer(cfg)
	if err != nil {
		return err
	}

	log.Printf("treedb-safekeeper listening node_id=%s raft_id=%d az=%s http=%s admin=%s raft=%s join=%v data_dir=%s",
		srv.ControlPlaneNodeID(), cfg.NodeID, cfg.AZ, srv.HTTPAddr(), srv.AdminURL(), srv.RaftAddr(), cfg.Join, cfg.DataDir)

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	<-sigCtx.Done()
	log.Printf("treedb-safekeeper shutting down node_id=%s raft_id=%d", srv.ControlPlaneNodeID(), cfg.NodeID)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Close(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}
