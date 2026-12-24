package virtuallog_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestOpenPartitionHost_DefaultDBProfile_AppliesToFreshDirAndPreservesExisting(t *testing.T) {
	ctx := context.Background()

	t.Run("empty_default_preserves_treedb_default_durable", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db-default")
		host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            "p-default",
			OwnerID:                "o1",
			DBDir:                  dir,
			Loglet:                 newStubLoglet(virtuallog.TierHotSafekeeper, "p-default", 1),
			ApplyFunc:              testKVApplyFn("kv/"),
			AllowNoSnapshotBackend: true,
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost: %v", err)
		}
		defer func() { _ = host.Close() }()
		if got := host.DB().ResolvedProfile(); got != treedb.ProfileCommandWALDurable {
			t.Fatalf("ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALDurable)
		}
	})

	t.Run("fresh_standard_dir_applies_profile_preserves_dboptions_and_reopens", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db-relaxed")
		mem := objstore.NewMemoryBackend()
		loglet := newStubLoglet(virtuallog.TierHotSafekeeper, "p-fresh", 1)

		opts := treedb.Options{}
		opts.ValueLog.PointerThreshold = 64

		host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      "p-fresh",
			OwnerID:          "o1",
			DBDir:            dir,
			Backend:          mem,
			Prefix:           "cluster/p-fresh",
			Loglet:           loglet,
			ApplyFunc:        testKVApplyFn("kv/"),
			DBOptions:        &opts,
			DefaultDBProfile: treedb.ProfileCommandWALRelaxed,
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost fresh: %v", err)
		}
		if got := host.DB().ResolvedProfile(); got != treedb.ProfileCommandWALRelaxed {
			_ = host.Close()
			t.Fatalf("ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALRelaxed)
		}
		// Verify explicit DBOptions.ValueLog.PointerThreshold=64 was preserved:
		// a 256-byte value is externalized into a remote value-log segment on
		// CheckpointCut (whereas the default threshold keeps 256B inline).
		val256 := string(bytes.Repeat([]byte("x"), 256))
		if _, err := host.Propose(ctx, "k-big", encodeTestKV("k-big", val256), nil); err != nil {
			_ = host.Close()
			t.Fatalf("Propose: %v", err)
		}
		manifest, _, err := host.CheckpointCut(ctx)
		if err != nil {
			_ = host.Close()
			t.Fatalf("CheckpointCut: %v", err)
		}
		if len(manifest.RemoteSegments) == 0 {
			_ = host.Close()
			t.Fatalf("expected ValueLog.PointerThreshold=64 override to externalize 256B value into remote segment, got 0 remote segments")
		}
		if err := host.CloseLocalOnly(); err != nil {
			t.Fatalf("CloseLocalOnly: %v", err)
		}

		// Reopen the same existing local DB dir: must preserve ProfileCommandWALRelaxed
		// even when DefaultDBProfile is set to another profile or empty.
		for _, reopenDefault := range []treedb.Profile{"", treedb.ProfileCommandWALRelaxed, treedb.ProfileCommandWALDurable} {
			reopen, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID:            "p-fresh",
				OwnerID:                "o1",
				DBDir:                  dir,
				Loglet:                 loglet,
				ApplyFunc:              testKVApplyFn("kv/"),
				DefaultDBProfile:       reopenDefault,
				AllowNoSnapshotBackend: true,
			})
			if err != nil {
				t.Fatalf("reopen (DefaultDBProfile=%q): %v", reopenDefault, err)
			}
			if got := reopen.DB().ResolvedProfile(); got != treedb.ProfileCommandWALRelaxed {
				_ = reopen.CloseLocalOnly()
				t.Fatalf("reopen (DefaultDBProfile=%q) ResolvedProfile() = %q, want %q", reopenDefault, got, treedb.ProfileCommandWALRelaxed)
			}
			if err := reopen.CloseLocalOnly(); err != nil {
				t.Fatalf("reopen CloseLocalOnly: %v", err)
			}
		}
		_ = loglet.Close()
	})

	t.Run("fresh_hybrid_empty_backend_applies_default_profile", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		dir := filepath.Join(t.TempDir(), "db-hybrid-empty")
		host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      "p-hybrid-empty",
			OwnerID:          "o1",
			DBDir:            dir,
			Backend:          mem,
			Prefix:           "cluster/p-hybrid-empty",
			Loglet:           newStubLoglet(virtuallog.TierColdS3CAS, "p-hybrid-empty", 1),
			ApplyFunc:        testKVApplyFn("kv/"),
			HybridMount:      true,
			DefaultDBProfile: treedb.ProfileCommandWALRelaxed,
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost HybridMount empty fallback: %v", err)
		}
		defer func() { _ = host.Close() }()
		if got := host.DB().ResolvedProfile(); got != treedb.ProfileCommandWALRelaxed {
			t.Fatalf("HybridMount empty fallback ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALRelaxed)
		}
	})

	t.Run("preexisting_durable_dir_and_durable_snapshot_preserve_durable_profile", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		const (
			partID = "p-compat"
			prefix = "cluster/p-compat"
		)
		durableDir := filepath.Join(t.TempDir(), "db-durable")
		l1 := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 1)

		// Create a pre-existing DB and snapshot under ProfileCommandWALDurable.
		h1, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      partID,
			OwnerID:          "o1",
			DBDir:            durableDir,
			Backend:          mem,
			Prefix:           prefix,
			Loglet:           l1,
			ApplyFunc:        testKVApplyFn("kv/"),
			DefaultDBProfile: treedb.ProfileCommandWALDurable,
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost durable: %v", err)
		}
		if got := h1.DB().ResolvedProfile(); got != treedb.ProfileCommandWALDurable {
			_ = h1.Close()
			t.Fatalf("initial durable ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALDurable)
		}
		if _, err := h1.Propose(ctx, "k1", encodeTestKV("k1", "v1"), nil); err != nil {
			_ = h1.Close()
			t.Fatalf("Propose: %v", err)
		}
		if _, _, err := h1.CheckpointCut(ctx); err != nil {
			_ = h1.Close()
			t.Fatalf("CheckpointCut: %v", err)
		}
		if err := h1.CloseLocalOnly(); err != nil {
			t.Fatalf("CloseLocalOnly: %v", err)
		}

		// Reopening the pre-existing durable dir with DefaultDBProfile=command_wal_relaxed
		// MUST succeed without ErrLegacyFormatRebuildRequired and retain durable.
		hReopen, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                "o1",
			DBDir:                  durableDir,
			Loglet:                 l1,
			ApplyFunc:              testKVApplyFn("kv/"),
			DefaultDBProfile:       treedb.ProfileCommandWALRelaxed,
			AllowNoSnapshotBackend: true,
		})
		if err != nil {
			t.Fatalf("reopen durable dir with relaxed default: %v", err)
		}
		if got := hReopen.DB().ResolvedProfile(); got != treedb.ProfileCommandWALDurable {
			_ = hReopen.CloseLocalOnly()
			t.Fatalf("reopened durable dir ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALDurable)
		}
		if err := hReopen.CloseLocalOnly(); err != nil {
			t.Fatalf("hReopen CloseLocalOnly: %v", err)
		}

		// Installing the durable snapshot into a fresh dir with DefaultDBProfile=command_wal_relaxed
		// MUST succeed seamlessly and retain ProfileCommandWALDurable.
		hSnap, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      partID,
			OwnerID:          "o2",
			DBDir:            filepath.Join(t.TempDir(), "db-from-snap"),
			Backend:          mem,
			Prefix:           prefix,
			Loglet:           l1,
			ApplyFunc:        testKVApplyFn("kv/"),
			DefaultDBProfile: treedb.ProfileCommandWALRelaxed,
		})
		if err != nil {
			t.Fatalf("install durable snapshot with relaxed default: %v", err)
		}
		if got := hSnap.DB().ResolvedProfile(); got != treedb.ProfileCommandWALDurable {
			_ = hSnap.CloseLocalOnly()
			t.Fatalf("installed snapshot ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALDurable)
		}
		if err := hSnap.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
			got, gerr := db.Get([]byte("kv/k1"))
			if gerr != nil {
				return gerr
			}
			if string(got) != "v1" {
				return fmt.Errorf("kv/k1 = %q, want v1", string(got))
			}
			return nil
		}); err != nil {
			_ = hSnap.CloseLocalOnly()
			t.Fatalf("read restored key: %v", err)
		}
		if err := hSnap.CloseLocalOnly(); err != nil {
			t.Fatalf("hSnap CloseLocalOnly: %v", err)
		}

		// HybridMount of the durable snapshot with DefaultDBProfile=command_wal_relaxed
		// MUST also succeed seamlessly and retain ProfileCommandWALDurable.
		hHybrid, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      partID,
			OwnerID:          "o3",
			DBDir:            filepath.Join(t.TempDir(), "db-from-hybrid"),
			Backend:          mem,
			Prefix:           prefix,
			Loglet:           l1,
			ApplyFunc:        testKVApplyFn("kv/"),
			HybridMount:      true,
			DefaultDBProfile: treedb.ProfileCommandWALRelaxed,
		})
		if err != nil {
			t.Fatalf("hybrid mount durable snapshot with relaxed default: %v", err)
		}
		if got := hHybrid.DB().ResolvedProfile(); got != treedb.ProfileCommandWALDurable {
			_ = hHybrid.Close()
			t.Fatalf("hybrid mounted snapshot ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALDurable)
		}
		if err := hHybrid.Close(); err != nil {
			t.Fatalf("hHybrid Close: %v", err)
		}
	})

	t.Run("explicit_dboptions_resolved_profile_takes_precedence", func(t *testing.T) {
		explicitOpts := treedb.Options{}
		treedb.ApplyProfile(&explicitOpts, treedb.ProfileNoWALFast)
		host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            "p-explicit",
			OwnerID:                "o1",
			DBDir:                  filepath.Join(t.TempDir(), "db-explicit"),
			Loglet:                 newStubLoglet(virtuallog.TierHotSafekeeper, "p-explicit", 1),
			ApplyFunc:              testKVApplyFn("kv/"),
			DBOptions:              &explicitOpts,
			DefaultDBProfile:       treedb.ProfileCommandWALRelaxed,
			AllowNoSnapshotBackend: true,
		})
		if err != nil {
			t.Fatalf("OpenPartitionHost explicit DBOptions profile: %v", err)
		}
		defer func() { _ = host.Close() }()
		if got := host.DB().ResolvedProfile(); got != treedb.ProfileNoWALFast {
			t.Fatalf("ResolvedProfile() = %q, want %q", got, treedb.ProfileNoWALFast)
		}
	})

	t.Run("upfront_fail_closed_validation_even_on_existing_dir_and_shared_db", func(t *testing.T) {
		existingDir := filepath.Join(t.TempDir(), "existing-db")
		seedDB, err := treedb.Open(treedb.Options{Dir: existingDir})
		if err != nil {
			t.Fatalf("seed treedb.Open: %v", err)
		}
		if err := seedDB.Close(); err != nil {
			t.Fatalf("seed Close: %v", err)
		}

		badProfiles := []treedb.Profile{
			treedb.ProfileBenchUnsafe,
			"fast",
			"wal_on_fast",
			"durable",
			"bench",
			"legacy_wal_durable",
			"unknown_profile",
			"   ",
		}
		explicitOpts := treedb.Options{}
		treedb.ApplyProfile(&explicitOpts, treedb.ProfileCommandWALDurable)

		for _, bad := range badProfiles {
			// Fails closed on fresh dir.
			if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID:            "p-bad",
				OwnerID:                "o1",
				DBDir:                  filepath.Join(t.TempDir(), "fresh"),
				Loglet:                 newStubLoglet(virtuallog.TierHotSafekeeper, "p-bad", 1),
				DefaultDBProfile:       bad,
				AllowNoSnapshotBackend: true,
			}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
				t.Fatalf("fresh dir DefaultDBProfile=%q: err=%v, want ErrInvalidConfig", bad, err)
			}

			// Fails closed upfront even on an existing non-empty directory and
			// even when DBOptions.ResolvedProfile is already populated.
			if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID:            "p-bad",
				OwnerID:                "o1",
				DBDir:                  existingDir,
				Loglet:                 newStubLoglet(virtuallog.TierHotSafekeeper, "p-bad", 1),
				DBOptions:              &explicitOpts,
				DefaultDBProfile:       bad,
				AllowNoSnapshotBackend: true,
			}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
				t.Fatalf("existing dir DefaultDBProfile=%q: err=%v, want ErrInvalidConfig", bad, err)
			}
		}

		// SharedDB + non-empty DefaultDBProfile fails closed with ErrInvalidConfig.
		sharedDB, err := treedb.Open(treedb.Options{Dir: filepath.Join(t.TempDir(), "shared")})
		if err != nil {
			t.Fatalf("open shared db: %v", err)
		}
		defer func() { _ = sharedDB.Close() }()
		if _, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:      "p-shared",
			OwnerID:          "o1",
			SharedDB:         sharedDB,
			ApplierOpts:      replication.Options{KeyPrefix: "p-shared/"},
			Loglet:           newStubLoglet(virtuallog.TierHotSafekeeper, "p-shared", 1),
			DefaultDBProfile: treedb.ProfileCommandWALRelaxed,
		}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("SharedDB + DefaultDBProfile: err=%v, want ErrInvalidConfig", err)
		}
	})
}

func TestOpenPartitionHost_CommandWALRelaxed_CheckpointCutAndTailReplay(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	const (
		partID = "p-relaxed-durability"
		prefix = "cluster/p-relaxed-durability"
	)

	loglet := newStubLoglet(virtuallog.TierHotSafekeeper, partID, 1)
	localDir := filepath.Join(t.TempDir(), "primary-db")

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "o1",
		DBDir:            localDir,
		Backend:          mem,
		Prefix:           prefix,
		Loglet:           loglet,
		ApplyFunc:        testKVApplyFn("kv/"),
		DefaultDBProfile: treedb.ProfileCommandWALRelaxed,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost: %v", err)
	}
	if got := host.DB().ResolvedProfile(); got != treedb.ProfileCommandWALRelaxed {
		_ = host.Close()
		t.Fatalf("ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALRelaxed)
	}

	// Write 5 keys and export a durable CheckpointCut.
	for i := 1; i <= 5; i++ {
		k := fmt.Sprintf("k%02d", i)
		v := fmt.Sprintf("v%02d", i)
		if _, err := host.Propose(ctx, "idem-"+k, encodeTestKV(k, v), nil); err != nil {
			_ = host.Close()
			t.Fatalf("Propose %s: %v", k, err)
		}
	}
	manifest, etag, err := host.CheckpointCut(ctx)
	if err != nil {
		_ = host.Close()
		t.Fatalf("CheckpointCut: %v", err)
	}
	if manifest == nil || manifest.ConsensusIndex != 5 || etag == "" {
		_ = host.Close()
		t.Fatalf("unexpected CheckpointCut result: manifest=%+v etag=%q", manifest, etag)
	}

	// Write 5 additional uncheckpointed tail keys.
	for i := 6; i <= 10; i++ {
		k := fmt.Sprintf("k%02d", i)
		v := fmt.Sprintf("v%02d", i)
		if _, err := host.Propose(ctx, "idem-"+k, encodeTestKV(k, v), nil); err != nil {
			_ = host.Close()
			t.Fatalf("Propose tail %s: %v", k, err)
		}
	}
	if err := host.CloseLocalOnly(); err != nil {
		t.Fatalf("CloseLocalOnly: %v", err)
	}

	// Append 3 more committed records directly to the durable loglet while the
	// local DB is closed, simulating a local crash where TreeDB's watermark
	// lags behind the committed Raft/Loglet tail.
	for i := 11; i <= 13; i++ {
		k := fmt.Sprintf("k%02d", i)
		v := fmt.Sprintf("v%02d", i)
		if _, err := loglet.Append(ctx, replication.CommandEnvelope{
			IdempotencyKey: "idem-" + k,
			Payload:        encodeTestKV(k, v),
		}); err != nil {
			t.Fatalf("loglet.Append %s: %v", k, err)
		}
	}

	verifyAll13 := func(t *testing.T, h *virtuallog.PartitionHost) {
		t.Helper()
		wm, err := h.Watermark()
		if err != nil {
			t.Fatalf("Watermark: %v", err)
		}
		if wm.Epoch != 1 || wm.Index != 13 {
			t.Fatalf("Watermark = %+v, want epoch=1 index=13", wm)
		}
		if err := h.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
			for i := 1; i <= 13; i++ {
				k := fmt.Sprintf("kv/k%02d", i)
				want := fmt.Sprintf("v%02d", i)
				got, gerr := db.Get([]byte(k))
				if gerr != nil {
					return fmt.Errorf("Get(%s): %w", k, gerr)
				}
				if string(got) != want {
					return fmt.Errorf("Get(%s) = %q, want %q", k, string(got), want)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("verifyAll13: %v", err)
		}
	}

	// 1. Reopen the SAME local DB directory: replays indices 11..13 cleanly and
	// preserves ProfileCommandWALRelaxed.
	reopenedLocal, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "o1",
		DBDir:                  localDir,
		Loglet:                 loglet,
		ApplyFunc:              testKVApplyFn("kv/"),
		DefaultDBProfile:       treedb.ProfileCommandWALRelaxed,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		t.Fatalf("reopen localDir: %v", err)
	}
	if got := reopenedLocal.DB().ResolvedProfile(); got != treedb.ProfileCommandWALRelaxed {
		_ = reopenedLocal.CloseLocalOnly()
		t.Fatalf("reopenedLocal ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALRelaxed)
	}
	verifyAll13(t, reopenedLocal)
	if err := reopenedLocal.CloseLocalOnly(); err != nil {
		t.Fatalf("reopenedLocal CloseLocalOnly: %v", err)
	}

	// 2. Cold-mount a fresh directory from the exported snapshot (index 5) +
	// tail replay (indices 6..13) through InstallSnapshotCut.
	restored, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:      partID,
		OwnerID:          "o2",
		DBDir:            filepath.Join(t.TempDir(), "restored-db"),
		Backend:          mem,
		Prefix:           prefix,
		Loglet:           loglet,
		ApplyFunc:        testKVApplyFn("kv/"),
		DefaultDBProfile: treedb.ProfileCommandWALRelaxed,
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost snapshot+tail restore: %v", err)
	}
	defer func() { _ = restored.Close() }()
	if got := restored.DB().ResolvedProfile(); got != treedb.ProfileCommandWALRelaxed {
		t.Fatalf("restored ResolvedProfile() = %q, want %q", got, treedb.ProfileCommandWALRelaxed)
	}
	verifyAll13(t, restored)
}
