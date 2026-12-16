// Command treedb-safekeeper runs a standalone disaggregated Raft WAL daemon
// for Mode B (cloud-hot) 3-AZ Safekeeper pools.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tree-db/treedb-cluster/cluster/node"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatalf("treedb-safekeeper: %v", err)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("treedb-safekeeper", flag.ContinueOnError)
	var (
		configPath     = fs.String("config", "", "path to optional JSON config file")
		nodeID         = fs.Uint64("node-id", 0, "Safekeeper Raft node ID (>= 1)")
		dataDir        = fs.String("data-dir", "", "directory for persistent DiskWALStore segments")
		httpAddr       = fs.String("http-addr", "127.0.0.1:7500", "HTTP/JSON API listen address")
		raftAddr       = fs.String("raft-addr", "127.0.0.1:7400", "TCP Raft transport listen address")
		peersFlag      = fs.String("peers", "", "comma-separated Raft peers (e.g. 1=127.0.0.1:7401,2=127.0.0.1:7402,3=127.0.0.1:7403)")
		tickInterval   = fs.Duration("tick-interval", 10*time.Millisecond, "Raft tick interval")
		electionTick   = fs.Int("election-tick", 10, "Raft election timeout in ticks")
		heartbeatTick  = fs.Int("heartbeat-tick", 1, "Raft heartbeat interval in ticks")
		disableWALSync = fs.Bool("disable-wal-sync", false, "disable per-batch WAL fsync (testing only)")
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

	if setFlags["node-id"] || cfg.NodeID == 0 {
		cfg.NodeID = *nodeID
	}
	if setFlags["data-dir"] || cfg.DataDir == "" {
		cfg.DataDir = *dataDir
	}
	if setFlags["http-addr"] || cfg.HTTPAddr == "" {
		cfg.HTTPAddr = *httpAddr
	}
	if setFlags["raft-addr"] || cfg.RaftAddr == "" {
		cfg.RaftAddr = *raftAddr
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

	srv, err := node.NewSafekeeperServer(cfg)
	if err != nil {
		return err
	}

	log.Printf("treedb-safekeeper listening node_id=%d http=%s raft=%s data_dir=%s",
		cfg.NodeID, srv.HTTPAddr(), srv.RaftAddr(), cfg.DataDir)

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	<-sigCtx.Done()
	log.Printf("treedb-safekeeper shutting down node_id=%d", cfg.NodeID)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Close(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}
