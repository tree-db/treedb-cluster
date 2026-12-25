package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	treedb "treedb.dev"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestNodeConfig_DBProfileDefaultsAndValidation(t *testing.T) {
	baseStatic := NodeConfig{
		Mode:        ModeSelfHosted,
		NodeID:      1,
		PartitionID: "p-cfg",
		Epoch:       1,
		DataDir:     t.TempDir(),
	}
	norm, err := baseStatic.withDefaultsAndValidate()
	if err != nil {
		t.Fatalf("static default withDefaultsAndValidate: %v", err)
	}
	if norm.DBProfile != string(treedb.ProfileCommandWALRelaxed) {
		t.Fatalf("default static DBProfile = %q, want %q", norm.DBProfile, treedb.ProfileCommandWALRelaxed)
	}

	baseDynamic := NodeConfig{
		ControlPlaneURL:    "http://127.0.0.1:9000",
		ControlPlaneNodeID: "node-1",
		DataDir:            t.TempDir(),
	}
	normDyn, err := baseDynamic.withDefaultsAndValidate()
	if err != nil {
		t.Fatalf("dynamic default withDefaultsAndValidate: %v", err)
	}
	if normDyn.DBProfile != string(treedb.ProfileCommandWALRelaxed) {
		t.Fatalf("default dynamic DBProfile = %q, want %q", normDyn.DBProfile, treedb.ProfileCommandWALRelaxed)
	}

	for _, tc := range []struct {
		raw  string
		want treedb.Profile
	}{
		{"", treedb.ProfileCommandWALRelaxed},
		{"   ", treedb.ProfileCommandWALRelaxed},
		{"command_wal_relaxed", treedb.ProfileCommandWALRelaxed},
		{" command_wal_durable ", treedb.ProfileCommandWALDurable},
		{"no_wal_fast", treedb.ProfileNoWALFast},
	} {
		got, err := ParseDBProfile(tc.raw)
		if err != nil {
			t.Fatalf("ParseDBProfile(%q) unexpected error: %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("ParseDBProfile(%q) = %q, want %q", tc.raw, got, tc.want)
		}

		cfg := baseStatic
		cfg.DBProfile = tc.raw
		out, err := cfg.withDefaultsAndValidate()
		if err != nil {
			t.Fatalf("withDefaultsAndValidate(DBProfile=%q): %v", tc.raw, err)
		}
		if out.DBProfile != string(tc.want) {
			t.Fatalf("withDefaultsAndValidate(DBProfile=%q) = %q, want %q", tc.raw, out.DBProfile, tc.want)
		}
	}

	badProfiles := []string{
		"bench_unsafe",
		"fast",
		"wal_on_fast",
		"durable",
		"bench",
		"legacy_wal_durable",
		"legacy_wal_relaxed_fast",
		"COMMAND_WAL_RELAXED",
		"unknown",
	}
	for _, bad := range badProfiles {
		if _, err := ParseDBProfile(bad); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("ParseDBProfile(%q) err=%v, want ErrInvalidConfig", bad, err)
		}
		cfg := baseStatic
		cfg.DBProfile = bad
		if _, err := cfg.withDefaultsAndValidate(); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("static withDefaultsAndValidate(%q) err=%v, want ErrInvalidConfig", bad, err)
		}
		dyn := baseDynamic
		dyn.DBProfile = bad
		if _, err := dyn.withDefaultsAndValidate(); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("dynamic withDefaultsAndValidate(%q) err=%v, want ErrInvalidConfig", bad, err)
		}
	}

	// Verify JSON config decoding honors db_profile.
	cfgPath := filepath.Join(t.TempDir(), "node.json")
	if err := os.WriteFile(cfgPath, []byte(`{"mode":"selfhosted","node_id":1,"partition_id":"p1","db_profile":"no_wal_fast"}`), 0o644); err != nil {
		t.Fatalf("write json config: %v", err)
	}
	var loaded NodeConfig
	if err := LoadJSONConfig(cfgPath, &loaded); err != nil {
		t.Fatalf("LoadJSONConfig: %v", err)
	}
	if loaded.DBProfile != string(treedb.ProfileNoWALFast) {
		t.Fatalf("loaded.DBProfile = %q, want %q", loaded.DBProfile, treedb.ProfileNoWALFast)
	}
}

func TestSelfHostedNode_DefaultsToCommandWALRelaxedAndCrashReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	t.Run("default_relaxed_real_diskwal_restart_and_tail_replay", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "node-selfhosted")
		mkCfg := func() NodeConfig {
			return NodeConfig{
				Mode:               ModeSelfHosted,
				NodeID:             1,
				PartitionID:        "p-relaxed",
				Epoch:              1,
				Role:               virtuallog.RolePrimary,
				DataDir:            dataDir,
				HTTPAddr:           "127.0.0.1:0",
				RaftAddr:           "127.0.0.1:0",
				DisableP2PSnapshot: true,
				DisableWALSync:     false, // real fdatasync DiskWALStore
			}
		}

		n1, err := NewNode(ctx, mkCfg())
		if err != nil {
			t.Fatalf("NewNode n1: %v", err)
		}
		if got := n1.Host().DB().ResolvedProfile(); got != treedb.ProfileCommandWALRelaxed {
			_ = n1.Close(context.Background())
			t.Fatalf("n1 ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALRelaxed)
		}

		for i := 1; i <= 10; i++ {
			kvPutHTTP(t, n1.HTTPURL(), fmt.Sprintf("k%02d", i), fmt.Sprintf("v%02d", i))
		}
		if err := n1.Close(ctx); err != nil {
			t.Fatalf("n1.Close: %v", err)
		}

		// Clean restart on existing data dir preserves ProfileCommandWALRelaxed and data.
		n2, err := NewNode(ctx, mkCfg())
		if err != nil {
			t.Fatalf("NewNode n2 restart: %v", err)
		}
		if got := n2.Host().DB().ResolvedProfile(); got != treedb.ProfileCommandWALRelaxed {
			_ = n2.Close(context.Background())
			t.Fatalf("n2 ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALRelaxed)
		}
		kvPutHTTP(t, n2.HTTPURL(), "k11", "v11")
		if err := n2.Close(ctx); err != nil {
			t.Fatalf("n2.Close: %v", err)
		}

		// Simulate local TreeDB crash/loss while real DiskWALStore retains all
		// fdatasynced Raft entries: wipe <dataDir>/db and restart Node.
		if err := os.RemoveAll(filepath.Join(dataDir, "db")); err != nil {
			t.Fatalf("remove local db dir: %v", err)
		}
		n3, err := NewNode(ctx, mkCfg())
		if err != nil {
			t.Fatalf("NewNode n3 DiskWALStore replay: %v", err)
		}
		defer func() { _ = n3.Close(context.Background()) }()
		if got := n3.Host().DB().ResolvedProfile(); got != treedb.ProfileCommandWALRelaxed {
			t.Fatalf("n3 ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALRelaxed)
		}
		for i := 1; i <= 11; i++ {
			k := fmt.Sprintf("k%02d", i)
			want := fmt.Sprintf("v%02d", i)
			got, status := kvGetHTTP(t, n3.HTTPURL(), k, "consistency=linearizable")
			if status != http.StatusOK || got != want {
				t.Fatalf("replayed GET %s: status=%d got=%q, want 200 %q", k, status, got, want)
			}
		}
	})

	t.Run("existing_durable_dir_and_durable_snapshot_compat", func(t *testing.T) {
		// 1. Existing local command_wal_durable DB dir reopens cleanly under default relaxed config.
		localDir := filepath.Join(t.TempDir(), "durable-selfhosted")
		nDur, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-dur-local",
			Epoch:              1,
			DataDir:            localDir,
			HTTPAddr:           "127.0.0.1:0",
			RaftAddr:           "127.0.0.1:0",
			DisableP2PSnapshot: true,
			DBProfile:          string(treedb.ProfileCommandWALDurable),
		})
		if err != nil {
			t.Fatalf("NewNode durable: %v", err)
		}
		if got := nDur.Host().DB().ResolvedProfile(); got != treedb.ProfileCommandWALDurable {
			_ = nDur.Close(context.Background())
			t.Fatalf("nDur ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALDurable)
		}
		kvPutHTTP(t, nDur.HTTPURL(), "legacy-k", "legacy-v")
		if err := nDur.Close(ctx); err != nil {
			t.Fatalf("nDur.Close: %v", err)
		}

		nReopen, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-dur-local",
			Epoch:              1,
			DataDir:            localDir,
			HTTPAddr:           "127.0.0.1:0",
			RaftAddr:           "127.0.0.1:0",
			DisableP2PSnapshot: true,
			// Default DBProfile ("") -> command_wal_relaxed must NOT fail on existing durable dir.
		})
		if err != nil {
			t.Fatalf("reopen durable dir with default relaxed profile: %v", err)
		}
		defer func() { _ = nReopen.Close(context.Background()) }()
		if got := nReopen.Host().DB().ResolvedProfile(); got != treedb.ProfileCommandWALDurable {
			t.Fatalf("reopened durable dir ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALDurable)
		}
		if got, st := kvGetHTTP(t, nReopen.HTTPURL(), "legacy-k", "consistency=linearizable"); st != http.StatusOK || got != "legacy-v" {
			t.Fatalf("reopened GET legacy-k: status=%d got=%q, want 200 legacy-v", st, got)
		}

		// 2. Cloud-cold snapshot created under command_wal_durable restores cleanly
		// on a node defaulting to command_wal_relaxed (including AdminMount).
		objDir := filepath.Join(t.TempDir(), "obj-compat")
		nColdDur, err := NewNode(ctx, NodeConfig{
			Mode:        ModeCloudCold,
			OwnerID:     "cold-dur",
			PartitionID: "p-snap-compat",
			Epoch:       1,
			DataDir:     filepath.Join(t.TempDir(), "cold-dur"),
			HTTPAddr:    "127.0.0.1:0",
			S3:          S3Config{FSDir: objDir},
			DBProfile:   string(treedb.ProfileCommandWALDurable),
		})
		if err != nil {
			t.Fatalf("NewNode cloud-cold durable: %v", err)
		}
		if got := nColdDur.Host().DB().ResolvedProfile(); got != treedb.ProfileCommandWALDurable {
			_ = nColdDur.Close(context.Background())
			t.Fatalf("nColdDur ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALDurable)
		}
		kvPutHTTP(t, nColdDur.HTTPURL(), "snap-k", "snap-v")
		if _, _, _, err := nColdDur.Checkpoint(ctx); err != nil {
			_ = nColdDur.Close(context.Background())
			t.Fatalf("nColdDur.Checkpoint: %v", err)
		}
		if err := nColdDur.Close(ctx); err != nil {
			t.Fatalf("nColdDur.Close: %v", err)
		}

		nColdRelaxed, err := NewNode(ctx, NodeConfig{
			Mode:        ModeCloudCold,
			OwnerID:     "cold-dur",
			PartitionID: "p-snap-compat",
			Epoch:       1,
			DataDir:     filepath.Join(t.TempDir(), "cold-relaxed"),
			HTTPAddr:    "127.0.0.1:0",
			S3:          S3Config{FSDir: objDir},
			// Default DBProfile -> command_wal_relaxed; restores durable snapshot cleanly.
		})
		if err != nil {
			t.Fatalf("NewNode cloud-cold restore durable snapshot with relaxed default: %v", err)
		}
		defer func() { _ = nColdRelaxed.Close(context.Background()) }()
		if got := nColdRelaxed.Host().DB().ResolvedProfile(); got != treedb.ProfileCommandWALDurable {
			t.Fatalf("restored durable snapshot ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALDurable)
		}
		if got, st := kvGetHTTP(t, nColdRelaxed.HTTPURL(), "snap-k", "consistency=linearizable"); st != http.StatusOK || got != "snap-v" {
			t.Fatalf("restored GET snap-k: status=%d got=%q, want 200 snap-v", st, got)
		}

		// Dynamic AdminMount of a brand-new cold partition uses configured default profile.
		nDyn, err := NewNode(ctx, NodeConfig{
			ControlPlaneURL:    "http://127.0.0.1:1",
			ControlPlaneNodeID: "dyn-1",
			DataDir:            filepath.Join(t.TempDir(), "dyn-1"),
			HTTPAddr:           "127.0.0.1:0",
			S3:                 S3Config{FSDir: filepath.Join(t.TempDir(), "dyn-obj")},
			HeartbeatInterval:  time.Hour,
		})
		if err != nil {
			t.Fatalf("NewNode dynamic: %v", err)
		}
		defer func() { _ = nDyn.Close(context.Background()) }()
		if _, err := nDyn.AdminMount(ctx, AdminMountRequest{
			PartitionID: "p-dyn-fresh",
			Epoch:       1,
			Tier:        controlplane.TierCold,
			Role:        virtuallog.RolePrimary,
		}); err != nil {
			t.Fatalf("AdminMount fresh cold partition: %v", err)
		}
		mp := nDyn.getPartition("p-dyn-fresh")
		if mp == nil || mp.host == nil {
			t.Fatalf("mounted partition p-dyn-fresh missing")
		}
		if got := mp.host.DB().ResolvedProfile(); got != treedb.ProfileCommandWALRelaxed {
			t.Fatalf("AdminMount fresh ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALRelaxed)
		}
	})
}

func TestNodeCLI_DBProfileFlagAndConfigPrecedence(t *testing.T) {
	// 1. Invalid --db-profile flags fail immediately with non-zero exit code.
	for _, bad := range []string{"bench_unsafe", "fast", "wal_on_fast", "durable", "invalid"} {
		cmd := exec.Command(builtNodeBin,
			"--mode=selfhosted",
			"--node-id=1",
			"--partition=p-cli-bad",
			"--data-dir="+filepath.Join(t.TempDir(), "data"),
			"--http-addr=127.0.0.1:0",
			"--raft-addr=127.0.0.1:0",
			"--disable-p2p-snapshot",
			"--db-profile="+bad,
		)
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected treedb-node --db-profile=%q to fail, output=%s", bad, string(out))
		}
		if !strings.Contains(string(out), "unsupported db_profile") {
			t.Fatalf("treedb-node --db-profile=%q unexpected error output: %s", bad, string(out))
		}
	}

	inspectPersistedProfile := func(t *testing.T, dbDir string) treedb.Profile {
		t.Helper()
		db, err := treedb.Open(treedb.Options{Dir: dbDir, ReadOnly: true})
		if err != nil {
			t.Fatalf("open persisted db %q read-only: %v", dbDir, err)
		}
		prof := db.ResolvedProfile()
		if err := db.Close(); err != nil {
			t.Fatalf("close persisted db %q: %v", dbDir, err)
		}
		return prof
	}

	// 2. JSON config db_profile is honored when --db-profile flag is omitted.
	dataDirJSON := filepath.Join(t.TempDir(), "cli-json")
	cfgJSONPath := filepath.Join(t.TempDir(), "cfg-durable.json")
	procJSON, _ := startProcessWithFreshPorts(t, "node-cli-json", builtNodeBin, 2, "/v1/health", 15*time.Second,
		func(addrs []string) (string, []string, func()) {
			httpAddrJSON, raftAddrJSON := addrs[0], addrs[1]
			rawCfg, err := json.Marshal(NodeConfig{
				Mode:               ModeSelfHosted,
				NodeID:             1,
				PartitionID:        "p-cli-json",
				Epoch:              1,
				DataDir:            dataDirJSON,
				HTTPAddr:           httpAddrJSON,
				RaftAddr:           raftAddrJSON,
				DisableP2PSnapshot: true,
				DBProfile:          string(treedb.ProfileCommandWALDurable),
			})
			if err != nil {
				t.Fatalf("marshal json config: %v", err)
			}
			if err := os.WriteFile(cfgJSONPath, rawCfg, 0o644); err != nil {
				t.Fatalf("write json config: %v", err)
			}
			return "http://" + httpAddrJSON, []string{"--config=" + cfgJSONPath}, func() {
				_ = os.RemoveAll(dataDirJSON)
			}
		},
	)
	procJSON.Stop()
	if got := inspectPersistedProfile(t, filepath.Join(dataDirJSON, "db")); got != treedb.ProfileCommandWALDurable {
		t.Fatalf("JSON config db_profile persisted = %q, want %q", got, treedb.ProfileCommandWALDurable)
	}

	// 3. Explicit --db-profile CLI flag overrides JSON config db_profile.
	dataDirOverride := filepath.Join(t.TempDir(), "cli-override")
	procOverride, _ := startProcessWithFreshPorts(t, "node-cli-override", builtNodeBin, 2, "/v1/health", 15*time.Second,
		func(addrs []string) (string, []string, func()) {
			httpAddrOverride, raftAddrOverride := addrs[0], addrs[1]
			return "http://" + httpAddrOverride, []string{
					"--config=" + cfgJSONPath,
					"--data-dir=" + dataDirOverride,
					"--http-addr=" + httpAddrOverride,
					"--raft-addr=" + raftAddrOverride,
					"--db-profile=no_wal_fast",
				}, func() {
					_ = os.RemoveAll(dataDirOverride)
				}
		},
	)
	procOverride.Stop()
	if got := inspectPersistedProfile(t, filepath.Join(dataDirOverride, "db")); got != treedb.ProfileNoWALFast {
		t.Fatalf("CLI override db_profile persisted = %q, want %q", got, treedb.ProfileNoWALFast)
	}
}
