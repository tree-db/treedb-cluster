package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
)

func TestControlPlaneMux_CreateAndMigrateTierAlias(t *testing.T) {
	store := controlplane.NewMemoryStore()
	ctrl, err := controlplane.NewController(controlplane.ControllerConfig{
		Store:    store,
		Executor: controlplane.NoopExecutor{},
	})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	cpSrv, err := controlplane.NewServer(ctrl, controlplane.ServerConfig{})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	srv := httptest.NewServer(buildControlPlaneMux(ctrl, cpSrv, nil))
	defer srv.Close()

	client, err := controlplane.NewClient(srv.URL, controlplane.ClientConfig{})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if err := client.Health(t.Context()); err != nil {
		t.Fatalf("Health: %v", err)
	}

	// Register 3 combined nodes across 3 AZs.
	for i, az := range []string{"az-1", "az-2", "az-3"} {
		_, err := client.RegisterNode(t.Context(), controlplane.NodeInfo{
			NodeID:         "n" + string(rune('1'+i)),
			AZ:             az,
			Addr:           "http://127.0.0.1:8080",
			SafekeeperAddr: "127.0.0.1:7400",
			Role:           controlplane.NodeRoleCombined,
		})
		if err != nil {
			t.Fatalf("RegisterNode %d: %v", i, err)
		}
	}

	part, err := client.CreatePartition(t.Context(), "p1", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	if part.Epoch != 1 || part.Tier != controlplane.TierHot {
		t.Fatalf("unexpected partition: %+v", part)
	}

	// Verify /v1/partitions/{id}/migrate-tier alias works identically to /migrate.
	body, _ := json.Marshal(controlplane.MigrateTierRequest{TargetTier: controlplane.TierCold})
	resp, err := http.Post(srv.URL+"/v1/partitions/p1/migrate-tier", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST migrate-tier: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST migrate-tier status = %d, want 200", resp.StatusCode)
	}
	var updated controlplane.PartitionDescriptor
	if err := json.NewDecoder(resp.Body).Decode(&updated); err != nil {
		t.Fatalf("decode migrate-tier response: %v", err)
	}
	if updated.Tier != controlplane.TierCold || updated.Epoch != 2 {
		t.Fatalf("unexpected migrated partition: %+v", updated)
	}
}

// TestMetaRaftHelperProcess is an internal helper entrypoint re-execed by
// TestControlPlane_ThreeProcessMetaRaftSIGKILLFailover so the multi-process
// SIGKILL test spawns real OS processes without invoking `go build`.
func TestMetaRaftHelperProcess(t *testing.T) {
	if os.Getenv("TREEDB_CP_METARAFT_HELPER") != "1" {
		return
	}
	var args []string
	for i, a := range os.Args {
		if a == "--" {
			args = os.Args[i+1:]
			break
		}
	}
	if err := run(args); err != nil {
		fmt.Fprintf(os.Stderr, "helper run failed: %v\n", err)
		os.Exit(1)
	}
	os.Exit(0)
}

func reserveFreeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserveFreeAddr: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestControlPlane_ThreeProcessMetaRaftSIGKILLFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	httpAddrs := make([]string, 3)
	raftAddrs := make([]string, 3)
	raftPeerEntries := make([]string, 3)
	httpPeerEntries := make([]string, 3)
	for i := 0; i < 3; i++ {
		httpAddrs[i] = reserveFreeAddr(t)
		raftAddrs[i] = reserveFreeAddr(t)
		raftPeerEntries[i] = fmt.Sprintf("%d=%s", i+1, raftAddrs[i])
		httpPeerEntries[i] = fmt.Sprintf("%d=http://%s", i+1, httpAddrs[i])
	}
	raftPeersFlag := strings.Join(raftPeerEntries, ",")
	httpPeersFlag := strings.Join(httpPeerEntries, ",")

	procs := make([]*exec.Cmd, 3)
	for i := 0; i < 3; i++ {
		dataDir := filepath.Join(t.TempDir(), fmt.Sprintf("cp-proc-%d", i+1))
		cmd := exec.Command(exe,
			"-test.run=^TestMetaRaftHelperProcess$",
			"--",
			"-store=metaraft",
			"-data-dir="+dataDir,
			"-listen="+httpAddrs[i],
			"-raft-node-id="+fmt.Sprintf("%d", i+1),
			"-raft-addr="+raftAddrs[i],
			"-raft-peers="+raftPeersFlag,
			"-http-peers="+httpPeersFlag,
			"-executor=noop",
			"-reconcile-interval=100ms",
			"-raft-disable-sync=true",
		)
		cmd.Env = append(os.Environ(), "TREEDB_CP_METARAFT_HELPER=1")
		var out bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = &out
		if err := cmd.Start(); err != nil {
			t.Fatalf("start process %d: %v", i+1, err)
		}
		procs[i] = cmd
		procIdx := i
		t.Cleanup(func() {
			if procs[procIdx] != nil && procs[procIdx].Process != nil {
				_ = procs[procIdx].Process.Kill()
				_ = procs[procIdx].Wait()
			}
		})
	}

	type healthResp struct {
		Status    string `json:"status"`
		IsLeader  *bool  `json:"is_leader"`
		LeaderURL string `json:"leader_url"`
	}
	httpClient := &http.Client{Timeout: 2 * time.Second}

	findLeaderProc := func(excludeIdx int, timeout time.Duration) int {
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			for i := 0; i < 3; i++ {
				if i == excludeIdx || procs[i] == nil {
					continue
				}
				resp, err := httpClient.Get("http://" + httpAddrs[i] + "/v1/health")
				if err != nil {
					continue
				}
				var hr healthResp
				_ = json.NewDecoder(resp.Body).Decode(&hr)
				_ = resp.Body.Close()
				if hr.Status == "ok" && hr.IsLeader != nil && *hr.IsLeader {
					return i
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for 3-process MetaRaft leader (exclude=%d)", excludeIdx)
		return -1
	}

	leaderIdx := findLeaderProc(-1, 15*time.Second)
	followerIdx := (leaderIdx + 1) % 3

	// Send writes through a FOLLOWER HTTP endpoint to verify transparent leader
	// forwarding across real OS processes.
	followerClient, err := controlplane.NewClient("http://"+httpAddrs[followerIdx], controlplane.ClientConfig{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewClient follower: %v", err)
	}
	for i, az := range []string{"az-1", "az-2", "az-3"} {
		if _, err := followerClient.RegisterNode(ctx, controlplane.NodeInfo{
			NodeID:             fmt.Sprintf("n%d", i+1),
			AZ:                 az,
			Addr:               fmt.Sprintf("http://127.0.0.1:%d", 8100+i),
			SafekeeperAddr:     fmt.Sprintf("127.0.0.1:%d", 7500+i),
			Role:               controlplane.NodeRoleCombined,
			CapacityPartitions: 32,
		}); err != nil {
			t.Fatalf("RegisterNode %d via follower process: %v", i+1, err)
		}
	}
	created, err := followerClient.CreatePartition(ctx, "p-sigkill-1", controlplane.TierHot)
	if err != nil {
		t.Fatalf("CreatePartition via follower process: %v", err)
	}
	if created.Epoch != 1 {
		t.Fatalf("unexpected initial partition: %+v", created)
	}

	// Hard-kill the leader OS process with SIGKILL!
	if err := procs[leaderIdx].Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL leader process %d: %v", leaderIdx+1, err)
	}
	_ = procs[leaderIdx].Wait()
	procs[leaderIdx] = nil

	// Wait for one of the 2 surviving OS processes to assume Meta-Raft leadership.
	newLeaderIdx := findLeaderProc(leaderIdx, 15*time.Second)
	newLeaderClient, err := controlplane.NewClient("http://"+httpAddrs[newLeaderIdx], controlplane.ClientConfig{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewClient new leader: %v", err)
	}

	// Verify pre-SIGKILL metadata is 100% intact on the new leader process.
	got, err := newLeaderClient.GetPartition(ctx, "p-sigkill-1")
	if err != nil {
		t.Fatalf("GetPartition after SIGKILL failover: %v", err)
	}
	if got.PartitionID != "p-sigkill-1" || got.Epoch != 1 {
		t.Fatalf("unexpected partition after SIGKILL failover: %+v", got)
	}

	// Verify the surviving 2/3 quorum continues accepting new mutations!
	created2, err := newLeaderClient.CreatePartition(ctx, "p-sigkill-2", controlplane.TierCold)
	if err != nil {
		t.Fatalf("CreatePartition on surviving 2/3 quorum: %v", err)
	}
	if created2.PartitionID != "p-sigkill-2" || created2.Tier != controlplane.TierCold {
		t.Fatalf("unexpected post-failover partition: %+v", created2)
	}
}
