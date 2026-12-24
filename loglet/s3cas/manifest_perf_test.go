package s3cas

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestEncodeManifestJSON_MatchesStdlibMarshal(t *testing.T) {
	prev := &EpochManifest{
		Version:     1,
		PartitionID: "p/special\"<>&\n\t",
		Epoch:       1,
		OwnerID:     "owner\\1-\u2028-ok",
		Sealed:      true,
		SealedIndex: 42,
		LastIndex:   42,
		Segments: []SegmentDescriptor{
			{
				Epoch:       1,
				FirstIndex:  1,
				LastIndex:   42,
				Key:         SegmentKey("tenant/p1", 1, 1, 42, 0xdeadbeef),
				SizeBytes:   12345,
				RecordCount: 42,
			},
		},
	}

	cases := []struct {
		name string
		m    EpochManifest
	}{
		{
			name: "empty-nil-segments",
			m: EpochManifest{
				Version:     1,
				PartitionID: "p1",
				Epoch:       1,
				OwnerID:     "owner-a",
				LastIndex:   0,
			},
		},
		{
			name: "empty-non-nil-segments",
			m: EpochManifest{
				Version:     1,
				PartitionID: "p1",
				Epoch:       1,
				OwnerID:     "owner-a",
				Segments:    []SegmentDescriptor{},
			},
		},
		{
			name: "sealed-with-prev-sealed-and-special-chars",
			m: EpochManifest{
				Version:     1,
				PartitionID: "p/special\"<>&\n\t",
				Epoch:       2,
				OwnerID:     "owner-b-\u00e9",
				Sealed:      true,
				SealedIndex: 100,
				LastIndex:   100,
				Segments: []SegmentDescriptor{
					{
						Epoch:       2,
						FirstIndex:  1,
						LastIndex:   50,
						Key:         "a/b/\"quoted\"&<>.wal",
						SizeBytes:   4096,
						RecordCount: 50,
					},
					{
						Epoch:       2,
						FirstIndex:  51,
						LastIndex:   100,
						Key:         SegmentKey("tenant/p2", 2, 51, 100, 0x1234),
						SizeBytes:   8192,
						RecordCount: 50,
					},
				},
				PrevSealed: prev,
			},
		},
	}

	// Add a 500-segment manifest.
	largeSegs := make([]SegmentDescriptor, 500)
	for i := range largeSegs {
		idx := uint64(i + 1)
		largeSegs[i] = SegmentDescriptor{
			Epoch:       3,
			FirstIndex:  idx,
			LastIndex:   idx,
			Key:         SegmentKey("bench/p00", 3, idx, idx, idx*0x9e3779b97f4a7c15),
			SizeBytes:   4160,
			RecordCount: 1,
		}
	}
	cases = append(cases, struct {
		name string
		m    EpochManifest
	}{
		name: "500-segments-with-pruned-through",
		m: EpochManifest{
			Version:       1,
			PartitionID:   "p00",
			Epoch:         3,
			OwnerID:       "node-0",
			LastIndex:     500,
			PrunedThrough: 42,
			Segments:      largeSegs,
		},
	})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, err := json.Marshal(tc.m)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			got := encodeManifestJSON(&tc.m)
			if !bytes.Equal(got, want) {
				t.Fatalf("encodeManifestJSON mismatch:\ngot:  %s\nwant: %s", string(got), string(want))
			}
		})
	}

	// Verify incremental manifest encoding matches json.Marshal byte-for-byte on every step.
	var cached []byte
	full := EpochManifest{
		Version:       1,
		PartitionID:   "p-inc",
		Epoch:         1,
		OwnerID:       "owner-inc",
		PrunedThrough: 7,
	}
	for i := uint64(1); i <= 100; i++ {
		desc := SegmentDescriptor{
			Epoch:       1,
			FirstIndex:  i,
			LastIndex:   i,
			Key:         SegmentKey("bench/p-inc", 1, i, i, i),
			SizeBytes:   4128,
			RecordCount: 1,
		}
		descJSON := appendSegmentDescriptorJSON(nil, desc)
		got := encodeIncrementalManifestJSON(1, full.PartitionID, full.Epoch, full.OwnerID, i, full.PrunedThrough, cached, descJSON)
		if len(cached) > 0 {
			cached = append(cached, ',')
		}
		cached = append(cached, descJSON...)

		full.LastIndex = i
		full.Segments = append(full.Segments, desc)
		want, err := json.Marshal(full)
		if err != nil {
			t.Fatalf("json.Marshal step %d: %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("step %d incremental mismatch:\ngot:  %s\nwant: %s", i, string(got), string(want))
		}
	}
}

func TestS3CAS_CompactSegmentsAutoCompactAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	const prefix = "tenant/p-compact"

	l, err := Open(ctx, Config{
		PartitionID: "p-compact",
		Epoch:       1,
		OwnerID:     "owner-1",
		Prefix:      prefix,
		Backend:     backend,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Commit 50 single-record segments.
	const initialN = 50
	for i := 1; i <= initialN; i++ {
		wm, aerr := l.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "p-compact", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("k-%03d", i),
			Payload:        []byte(fmt.Sprintf("payload-%03d", i)),
		})
		if aerr != nil {
			t.Fatalf("Append(%d): %v", i, aerr)
		}
		if wm.Index != uint64(i) {
			t.Fatalf("Append(%d) idx=%d", i, wm.Index)
		}
	}
	if d := l.WALDepth(); d.Segments != initialN || d.Records != initialN {
		t.Fatalf("WALDepth before compact = %+v, want %d segs / %d recs", d, initialN, initialN)
	}

	rawBefore, err := backend.Get(ctx, EpochManifestKey(prefix))
	if err != nil {
		t.Fatalf("Get manifest before compact: %v", err)
	}

	// Compact all 50 segments into 1 immutable segment.
	stats, err := l.CompactSegments(ctx)
	if err != nil {
		t.Fatalf("CompactSegments: %v", err)
	}
	if stats.SegmentsMerged != initialN || stats.RecordsMerged != initialN || stats.CompactedKey == "" {
		t.Fatalf("unexpected CompactStats: %+v", stats)
	}
	if d := l.WALDepth(); d.Segments != 1 || d.Records != initialN || d.LastIndex != initialN {
		t.Fatalf("WALDepth after compact = %+v", d)
	}

	rawAfter, err := backend.Get(ctx, EpochManifestKey(prefix))
	if err != nil {
		t.Fatalf("Get manifest after compact: %v", err)
	}
	if len(rawAfter) >= len(rawBefore)/5 {
		t.Fatalf("expected compacted manifest (%d bytes) to be < 20%% of uncompacted (%d bytes)", len(rawAfter), len(rawBefore))
	}
	var decoded EpochManifest
	if err := json.Unmarshal(rawAfter, &decoded); err != nil {
		t.Fatalf("json.Unmarshal compacted manifest: %v", err)
	}
	if len(decoded.Segments) != 1 || decoded.Segments[0].FirstIndex != 1 || decoded.Segments[0].LastIndex != initialN {
		t.Fatalf("unexpected compacted manifest segments: %+v", decoded.Segments)
	}

	// Append 10 more records after compaction to verify incremental cache rebuild.
	const extraN = 10
	for i := initialN + 1; i <= initialN+extraN; i++ {
		wm, aerr := l.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "p-compact", Epoch: 1},
			IdempotencyKey: fmt.Sprintf("k-%03d", i),
			Payload:        []byte(fmt.Sprintf("payload-%03d", i)),
		})
		if aerr != nil {
			t.Fatalf("Append post-compact(%d): %v", i, aerr)
		}
		if wm.Index != uint64(i) {
			t.Fatalf("post-compact idx=%d want %d", wm.Index, i)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Crash-recovery reopen: verify ReadOnly cold reader sees all 60 records cleanly.
	ro, err := Open(ctx, Config{
		PartitionID: "p-compact",
		Epoch:       1,
		Prefix:      prefix,
		Backend:     backend,
		ReadOnly:    true,
	})
	if err != nil {
		t.Fatalf("Open ReadOnly: %v", err)
	}
	defer func() { _ = ro.Close() }()

	recs, err := ro.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("ReadRange(1, 0): %v", err)
	}
	if len(recs) != initialN+extraN {
		t.Fatalf("got %d records, want %d", len(recs), initialN+extraN)
	}
	for i, rec := range recs {
		wantIdx := uint64(i + 1)
		wantPayload := fmt.Sprintf("payload-%03d", wantIdx)
		if rec.Watermark.Index != wantIdx || string(rec.Payload) != wantPayload {
			t.Fatalf("rec[%d] = (idx=%d payload=%q), want (idx=%d payload=%q)", i, rec.Watermark.Index, string(rec.Payload), wantIdx, wantPayload)
		}
	}

	// Verify PruneWALBefore cleans up BOTH old small segments AND compacted i1-50 while keeping i51..60.
	gcStats, err := PruneWALBefore(ctx, backend, prefix, replication.Watermark{
		PartitionID: "p-compact",
		Epoch:       1,
		Index:       initialN,
	})
	if err != nil {
		t.Fatalf("PruneWALBefore: %v", err)
	}
	if gcStats.Deleted != initialN+1 {
		t.Fatalf("expected %d deleted segments (50 old + 1 compacted), got %+v", initialN+1, gcStats)
	}
	tailRecs, err := ro.ReadRange(ctx, initialN+1, 0)
	if err != nil || len(tailRecs) != extraN {
		t.Fatalf("ReadRange after prune = %d recs (err=%v), want %d", len(tailRecs), err, extraN)
	}

	// Verify AutoCompactSegments bounds manifest segment count automatically.
	const autoPrefix = "tenant/p-autocompact"
	autoL, err := Open(ctx, Config{
		PartitionID:         "p-autocompact",
		Epoch:               1,
		OwnerID:             "owner-auto",
		Prefix:              autoPrefix,
		Backend:             backend,
		AutoCompactSegments: 8,
	})
	if err != nil {
		t.Fatalf("Open autoCompact: %v", err)
	}
	defer func() { _ = autoL.Close() }()

	for i := 1; i <= 12; i++ {
		if _, err := autoL.Append(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "p-autocompact", Epoch: 1},
			Payload:   []byte(fmt.Sprintf("auto-%02d", i)),
		}); err != nil {
			t.Fatalf("auto Append(%d): %v", i, err)
		}
	}
	if d := autoL.WALDepth(); d.Segments >= 8 || d.Records != 12 {
		t.Fatalf("expected AutoCompactSegments to keep segments < 8 with 12 records, got %+v", d)
	}
	autoRecs, err := autoL.ReadRange(ctx, 1, 0)
	if err != nil || len(autoRecs) != 12 {
		t.Fatalf("auto ReadRange = %d (err=%v), want 12", len(autoRecs), err)
	}
}

func TestS3CAS_CompactSegmentsAfterPruneWALBefore(t *testing.T) {
	ctx := context.Background()

	t.Run("durable-snapshot-manifest-and-prune-before-compact", func(t *testing.T) {
		backend := objstore.NewMemoryBackend()
		const (
			partID = "p-prune-compact"
			prefix = "tenant/p-prune-compact"
		)

		l, err := Open(ctx, Config{
			PartitionID: partID,
			Epoch:       1,
			OwnerID:     "owner-1",
			Prefix:      prefix,
			Backend:     backend,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = l.Close() }()

		for i := 1; i <= 10; i++ {
			if _, err := l.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
				IdempotencyKey: fmt.Sprintf("k-%02d", i),
				Payload:        []byte(fmt.Sprintf("val-%02d", i)),
			}); err != nil {
				t.Fatalf("Append(%d): %v", i, err)
			}
		}

		// Publish a durable snapshot manifest covering epoch 1 index 6, then delete
		// segments 1..6 via PruneWALBefore (without mutating epoch_manifest.json).
		snapManifest := objstore.SnapshotManifest{
			SnapshotID:     "snap-1",
			PartitionID:    partID,
			ConsensusEpoch: 1,
			ConsensusIndex: 6,
		}
		snapRaw, err := json.Marshal(snapManifest)
		if err != nil {
			t.Fatalf("marshal snapshot manifest: %v", err)
		}
		if err := backend.Put(ctx, joinPrefix(prefix, objstore.DefaultManifestFileName), snapRaw, "application/json"); err != nil {
			t.Fatalf("Put snapshot manifest: %v", err)
		}
		gcStats, err := PruneWALBefore(ctx, backend, prefix, replication.Watermark{
			PartitionID: partID,
			Epoch:       1,
			Index:       6,
		})
		if err != nil || gcStats.Deleted != 6 {
			t.Fatalf("PruneWALBefore: stats=%+v err=%v (want 6 deleted)", gcStats, err)
		}

		// Commit segments 11..15 after pruning 1..6.
		for i := 11; i <= 15; i++ {
			if _, err := l.Append(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
				IdempotencyKey: fmt.Sprintf("k-%02d", i),
				Payload:        []byte(fmt.Sprintf("val-%02d", i)),
			}); err != nil {
				t.Fatalf("Append(%d): %v", i, err)
			}
		}

		// CompactSegments MUST drop pruned descriptors 1..6 cleanly and merge live tail 7..15.
		cstats, err := l.CompactSegments(ctx)
		if err != nil {
			t.Fatalf("CompactSegments after prune: %v", err)
		}
		if cstats.SegmentsPruned != 6 || cstats.SegmentsMerged != 9 || cstats.RecordsMerged != 9 {
			t.Fatalf("unexpected CompactStats: %+v", cstats)
		}

		// Commit one more record (16) and verify PrunedThrough=6 survives incremental commitBatch.
		if _, err := l.Append(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: partID, Epoch: 1},
			IdempotencyKey: "k-16",
			Payload:        []byte("val-16"),
		}); err != nil {
			t.Fatalf("Append(16): %v", err)
		}

		rawManifest, err := backend.Get(ctx, EpochManifestKey(prefix))
		if err != nil {
			t.Fatalf("Get epoch manifest: %v", err)
		}
		var em EpochManifest
		if err := json.Unmarshal(rawManifest, &em); err != nil {
			t.Fatalf("Unmarshal epoch manifest: %v", err)
		}
		if em.PrunedThrough != 6 || len(em.Segments) != 2 || em.Segments[0].FirstIndex != 7 || em.Segments[0].LastIndex != 15 {
			t.Fatalf("unexpected manifest after compact+append: %+v", em)
		}

		// Tail records 7..16 MUST be readable; pruned range 1..6 MUST fail closed with ErrWALPruned.
		recs, err := l.ReadRange(ctx, 7, 0)
		if err != nil || len(recs) != 10 {
			t.Fatalf("ReadRange(7, 0) = %d recs (err=%v), want 10", len(recs), err)
		}
		for i, rec := range recs {
			wantIdx := uint64(7 + i)
			if rec.Watermark.Index != wantIdx || string(rec.Payload) != fmt.Sprintf("val-%02d", wantIdx) {
				t.Fatalf("rec[%d] = (idx=%d payload=%q)", i, rec.Watermark.Index, string(rec.Payload))
			}
		}
		if _, err := l.ReadRange(ctx, 1, 0); !errors.Is(err, virtuallog.ErrWALPruned) {
			t.Fatalf("ReadRange(1, 0) = %v, want ErrWALPruned", err)
		}
		if _, err := l.ReadRange(ctx, 6, 0); !errors.Is(err, virtuallog.ErrWALPruned) {
			t.Fatalf("ReadRange(6, 0) = %v, want ErrWALPruned", err)
		}
	})

	t.Run("auto-compact-with-note-pruned-before", func(t *testing.T) {
		backend := objstore.NewMemoryBackend()
		const (
			partID = "p-auto-prune"
			prefix = "tenant/p-auto-prune"
		)

		l, err := Open(ctx, Config{
			PartitionID:         partID,
			Epoch:               1,
			OwnerID:             "owner-auto",
			Prefix:              prefix,
			Backend:             backend,
			AutoCompactSegments: 8,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = l.Close() }()

		for i := 1; i <= 6; i++ {
			if _, err := l.Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
				Payload:   []byte(fmt.Sprintf("a-%02d", i)),
			}); err != nil {
				t.Fatalf("Append(%d): %v", i, err)
			}
		}
		pruneWM := replication.Watermark{PartitionID: partID, Epoch: 1, Index: 6}
		if _, err := PruneWALBefore(ctx, backend, prefix, pruneWM); err != nil {
			t.Fatalf("PruneWALBefore: %v", err)
		}
		l.NotePrunedBefore(pruneWM)

		for i := 7; i <= 10; i++ {
			if _, err := l.Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
				Payload:   []byte(fmt.Sprintf("a-%02d", i)),
			}); err != nil {
				t.Fatalf("Append(%d): %v", i, err)
			}
		}

		// Auto-compaction triggered at 8 segments must have pruned 1..6 and compacted 7..8.
		if d := l.WALDepth(); d.Segments >= 8 {
			t.Fatalf("expected AutoCompactSegments to drop pruned prefix and compact tail, got %+v", d)
		}
		recs, err := l.ReadRange(ctx, 7, 0)
		if err != nil || len(recs) != 4 {
			t.Fatalf("ReadRange(7, 0) = %d recs (err=%v), want 4", len(recs), err)
		}
		if _, err := l.ReadRange(ctx, 1, 0); !errors.Is(err, virtuallog.ErrWALPruned) {
			t.Fatalf("ReadRange(1, 0) = %v, want ErrWALPruned", err)
		}
	})

	t.Run("unpruned-missing-segment-fails-closed", func(t *testing.T) {
		backend := objstore.NewMemoryBackend()
		const (
			partID = "p-corrupt-missing"
			prefix = "tenant/p-corrupt-missing"
		)

		l, err := Open(ctx, Config{
			PartitionID: partID,
			Epoch:       1,
			OwnerID:     "owner-1",
			Prefix:      prefix,
			Backend:     backend,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = l.Close() }()

		for i := 1; i <= 4; i++ {
			if _, err := l.Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
				Payload:   []byte(fmt.Sprintf("c-%02d", i)),
			}); err != nil {
				t.Fatalf("Append(%d): %v", i, err)
			}
		}
		// Delete segment 1 without any snapshot manifest or NotePrunedBefore/NotifySnapshotCut.
		l.stateMu.RLock()
		seg1Key := l.manifest.Segments[0].Key
		l.stateMu.RUnlock()
		if err := backend.Delete(ctx, seg1Key); err != nil {
			t.Fatalf("Delete(%q): %v", seg1Key, err)
		}

		if _, err := l.CompactSegments(ctx); !errors.Is(err, virtuallog.ErrWALPruned) {
			t.Fatalf("expected unverified missing segment to fail closed with ErrWALPruned, got %v", err)
		}
	})
}

func TestS3CAS_AutoCompactPreservesSnapshotPruningBoundary(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name               string
		useRemoteManifest  bool
		callNotifySnapshot bool
	}{
		{name: "notify-snapshot-cut", callNotifySnapshot: true},
		{name: "remote-snapshot-manifest-only", useRemoteManifest: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := objstore.NewMemoryBackend()
			const partID = "p-boundary"
			prefix := "tenant/p-boundary-" + tc.name

			l, err := Open(ctx, Config{
				PartitionID:         partID,
				Epoch:               1,
				OwnerID:             "owner-1",
				Prefix:              prefix,
				Backend:             backend,
				AutoCompactSegments: 2,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = l.Close() }()

			// Write indices 1..4 (auto-compacts into a segment covering 1..4).
			for i := 1; i <= 4; i++ {
				if _, err := l.Append(ctx, replication.CommandEnvelope{
					Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
					Payload:   []byte(fmt.Sprintf("pre-%02d", i)),
				}); err != nil {
					t.Fatalf("Append(%d): %v", i, err)
				}
			}

			// Record durable snapshot boundary at K=4.
			if tc.callNotifySnapshot {
				l.NotifySnapshotCut(4)
			}
			if tc.useRemoteManifest {
				snapRaw, err := json.Marshal(objstore.SnapshotManifest{
					SnapshotID:     "snap-k4",
					PartitionID:    partID,
					ConsensusEpoch: 1,
					ConsensusIndex: 4,
				})
				if err != nil {
					t.Fatalf("marshal snap: %v", err)
				}
				if err := backend.Put(ctx, joinPrefix(prefix, objstore.DefaultManifestFileName), snapRaw, "application/json"); err != nil {
					t.Fatalf("Put snap manifest: %v", err)
				}
			}

			// Write indices 5..8 with AutoCompactSegments=2 active.
			for i := 5; i <= 8; i++ {
				if _, err := l.Append(ctx, replication.CommandEnvelope{
					Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
					Payload:   []byte(fmt.Sprintf("post-%02d", i)),
				}); err != nil {
					t.Fatalf("Append(%d): %v", i, err)
				}
			}

			// Verify NO segment in epoch_manifest.json spans across K=4!
			rawManifest, err := backend.Get(ctx, EpochManifestKey(prefix))
			if err != nil {
				t.Fatalf("Get manifest: %v", err)
			}
			var em EpochManifest
			if err := json.Unmarshal(rawManifest, &em); err != nil {
				t.Fatalf("Unmarshal manifest: %v", err)
			}
			for _, seg := range em.Segments {
				if seg.FirstIndex <= 4 && seg.LastIndex > 4 {
					t.Fatalf("compaction merged across snapshot pruning boundary K=4: %+v", em.Segments)
				}
			}
			if len(em.Segments) != 2 || em.Segments[0].LastIndex != 4 || em.Segments[1].FirstIndex != 5 || em.Segments[1].LastIndex != 8 {
				t.Fatalf("expected 2 boundary-separated segments [1..4] and [5..8], got %+v", em.Segments)
			}
			coveredKey := em.Segments[0].Key

			// PruneWALBefore(K=4) MUST cleanly delete the 1..4 segment while keeping 5..8 intact.
			gcStats, err := PruneWALBefore(ctx, backend, prefix, replication.Watermark{
				PartitionID: partID,
				Epoch:       1,
				Index:       4,
			})
			if err != nil {
				t.Fatalf("PruneWALBefore: %v", err)
			}
			if gcStats.Deleted == 0 {
				t.Fatalf("expected PruneWALBefore(K=4) to delete covered segments, got %+v", gcStats)
			}
			if _, statErr := backend.Stat(ctx, coveredKey); !errors.Is(statErr, objstore.ErrNotFound) {
				t.Fatalf("expected covered segment %q to be deleted, stat err=%v", coveredKey, statErr)
			}

			// Tail records 5..8 MUST remain intact and readable.
			recs, err := l.ReadRange(ctx, 5, 0)
			if err != nil || len(recs) != 4 {
				t.Fatalf("ReadRange(5, 0) = %d recs (err=%v), want 4", len(recs), err)
			}
			for i, rec := range recs {
				wantIdx := uint64(5 + i)
				if rec.Watermark.Index != wantIdx || string(rec.Payload) != fmt.Sprintf("post-%02d", wantIdx) {
					t.Fatalf("rec[%d] = (idx=%d payload=%q)", i, rec.Watermark.Index, string(rec.Payload))
				}
			}

			// Further writes (9..10) auto-compact cleanly, drop dead 1..4 descriptor, and advance PrunedThrough=4.
			for i := 9; i <= 10; i++ {
				if _, err := l.Append(ctx, replication.CommandEnvelope{
					Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
					Payload:   []byte(fmt.Sprintf("post-%02d", i)),
				}); err != nil {
					t.Fatalf("Append(%d): %v", i, err)
				}
			}
			rawAfter, err := backend.Get(ctx, EpochManifestKey(prefix))
			if err != nil {
				t.Fatalf("Get manifest after 9..10: %v", err)
			}
			var emAfter EpochManifest
			if err := json.Unmarshal(rawAfter, &emAfter); err != nil {
				t.Fatalf("Unmarshal manifest after 9..10: %v", err)
			}
			if emAfter.PrunedThrough != 4 || len(emAfter.Segments) != 1 || emAfter.Segments[0].FirstIndex != 5 || emAfter.Segments[0].LastIndex != 10 {
				t.Fatalf("expected PrunedThrough=4 and single tail [5..10], got %+v", emAfter)
			}
		})
	}
}

func TestS3CAS_MaxCompactedSegmentBytesAvoidsRecopyingFullSegments(t *testing.T) {
	ctx := context.Background()
	backend := objstore.NewMemoryBackend()
	const (
		partID = "p-bounded-compact"
		prefix = "tenant/p-bounded-compact"
	)

	// Each 220-byte payload produces a ~270-byte single-record WAL segment.
	// With MaxCompactedSegmentBytes=600, 2 records merge to ~540 bytes (<= 600),
	// while adding a 3rd record would exceed 600 bytes — so once 1..2 is merged,
	// subsequent auto-compactions MUST leave 1..2 untouched without re-copying it.
	l, err := Open(ctx, Config{
		PartitionID:              partID,
		Epoch:                    1,
		OwnerID:                  "owner-1",
		Prefix:                   prefix,
		Backend:                  backend,
		AutoCompactSegments:      2,
		MaxCompactedSegmentBytes: 600,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = l.Close() }()

	payloadFor := func(i int) []byte {
		body := bytes.Repeat([]byte{byte('a' + (i % 26))}, 212)
		return append([]byte(fmt.Sprintf("rec-%03d-", i)), body...)
	}

	for i := 1; i <= 2; i++ {
		if _, err := l.Append(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
			Payload:   payloadFor(i),
		}); err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
	}

	l.stateMu.RLock()
	if len(l.manifest.Segments) != 1 {
		l.stateMu.RUnlock()
		t.Fatalf("expected 1 compacted segment after 2 writes, got %d", len(l.manifest.Segments))
	}
	firstCompacted := l.manifest.Segments[0]
	l.stateMu.RUnlock()

	for i := 3; i <= 8; i++ {
		if _, err := l.Append(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
			Payload:   payloadFor(i),
		}); err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
	}

	l.stateMu.RLock()
	segs := append([]SegmentDescriptor(nil), l.manifest.Segments...)
	l.stateMu.RUnlock()

	if len(segs) != 4 {
		t.Fatalf("expected 4 bounded segments (1..2, 3..4, 5..6, 7..8), got %d: %+v", len(segs), segs)
	}
	if segs[0].Key != firstCompacted.Key || segs[0].FirstIndex != 1 || segs[0].LastIndex != 2 {
		t.Fatalf("first compacted segment was unexpectedly re-copied: got %+v want key=%q (1..2)", segs[0], firstCompacted.Key)
	}
	for i, seg := range segs {
		wantFirst := uint64(i*2 + 1)
		wantLast := uint64(i*2 + 2)
		if seg.FirstIndex != wantFirst || seg.LastIndex != wantLast {
			t.Fatalf("seg[%d] = %d..%d, want %d..%d", i, seg.FirstIndex, seg.LastIndex, wantFirst, wantLast)
		}
		if seg.SizeBytes > 600 {
			t.Fatalf("seg[%d] size %d exceeds MaxCompactedSegmentBytes=600", i, seg.SizeBytes)
		}
	}

	recs, err := l.ReadRange(ctx, 1, 0)
	if err != nil || len(recs) != 8 {
		t.Fatalf("ReadRange(1, 0) = %d recs (err=%v), want 8", len(recs), err)
	}
	for i, rec := range recs {
		wantIdx := uint64(i + 1)
		if rec.Watermark.Index != wantIdx || !bytes.Equal(rec.Payload, payloadFor(i+1)) {
			t.Fatalf("rec[%d] mismatch at idx %d", i, rec.Watermark.Index)
		}
	}
}

type statCountingBackend struct {
	*objstore.MemoryBackend
	walStats atomic.Int64
}

func (b *statCountingBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	if strings.HasSuffix(key, ".wal") {
		b.walStats.Add(1)
	}
	return b.MemoryBackend.Stat(ctx, key)
}

func TestS3CAS_AutoCompactCleansUpCoveredDescriptorsAcrossShortMaintenanceCycles(t *testing.T) {
	ctx := context.Background()

	t.Run("external-prune-without-note-pruned-before", func(t *testing.T) {
		backend := objstore.NewMemoryBackend()
		const (
			partID = "p-short-maint"
			prefix = "tenant/p-short-maint"
		)

		l, err := Open(ctx, Config{
			PartitionID:         partID,
			Epoch:               1,
			OwnerID:             "owner-1",
			Prefix:              prefix,
			Backend:             backend,
			AutoCompactSegments: 8,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = l.Close() }()

		// Wave 1: 4 single-record appends -> snapshot cut at 4 -> PruneWALBefore(4)
		// without calling NotePrunedBefore (tail stays < 8).
		for i := 1; i <= 4; i++ {
			if _, err := l.Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
				Payload:   []byte(fmt.Sprintf("w1-%02d", i)),
			}); err != nil {
				t.Fatalf("Append(%d): %v", i, err)
			}
		}
		l.NotifySnapshotCut(4)
		if _, err := PruneWALBefore(ctx, backend, prefix, replication.Watermark{PartitionID: partID, Epoch: 1, Index: 4}); err != nil {
			t.Fatalf("PruneWALBefore(4): %v", err)
		}

		// Wave 2: 4 more appends -> snapshot cut at 8 -> PruneWALBefore(8).
		// Total covered descriptors = 8 (>= AutoCompactSegments), tail = 0 (< 8).
		for i := 5; i <= 8; i++ {
			if _, err := l.Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
				Payload:   []byte(fmt.Sprintf("w2-%02d", i)),
			}); err != nil {
				t.Fatalf("Append(%d): %v", i, err)
			}
		}
		l.NotifySnapshotCut(8)
		if _, err := PruneWALBefore(ctx, backend, prefix, replication.Watermark{PartitionID: partID, Epoch: 1, Index: 8}); err != nil {
			t.Fatalf("PruneWALBefore(8): %v", err)
		}

		// Appending record 9 triggers covered-descriptor cleanup so manifest stays bounded!
		if _, err := l.Append(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
			Payload:   []byte("w3-09"),
		}); err != nil {
			t.Fatalf("Append(9): %v", err)
		}

		rawManifest, err := backend.Get(ctx, EpochManifestKey(prefix))
		if err != nil {
			t.Fatalf("Get manifest: %v", err)
		}
		var em EpochManifest
		if err := json.Unmarshal(rawManifest, &em); err != nil {
			t.Fatalf("Unmarshal manifest: %v", err)
		}
		if em.PrunedThrough != 8 || len(em.Segments) != 1 || em.Segments[0].FirstIndex != 9 || em.Segments[0].LastIndex != 9 {
			t.Fatalf("expected PrunedThrough=8 and 1 live tail segment [9..9], got %+v", em)
		}

		recs, err := l.ReadRange(ctx, 9, 0)
		if err != nil || len(recs) != 1 || string(recs[0].Payload) != "w3-09" {
			t.Fatalf("ReadRange(9, 0) = %+v err=%v", recs, err)
		}
		if _, err := l.ReadRange(ctx, 1, 0); !errors.Is(err, virtuallog.ErrWALPruned) {
			t.Fatalf("ReadRange(1, 0) = %v, want ErrWALPruned", err)
		}
	})

	t.Run("live-unpruned-covered-segments-do-not-spin", func(t *testing.T) {
		backend := &statCountingBackend{MemoryBackend: objstore.NewMemoryBackend()}
		const (
			partID = "p-no-spin"
			prefix = "tenant/p-no-spin"
		)

		l, err := Open(ctx, Config{
			PartitionID:         partID,
			Epoch:               1,
			OwnerID:             "owner-1",
			Prefix:              prefix,
			Backend:             backend,
			AutoCompactSegments: 4,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = l.Close() }()

		// 3 appends + NotifySnapshotCut(3) -> below threshold; then 1 more covered + NotifySnapshotCut(4)
		// WITHOUT deleting the segments from S3 (e.g., lagging replica holds them).
		for i := 1; i <= 3; i++ {
			if _, err := l.Append(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
				Payload:   []byte(fmt.Sprintf("live-%02d", i)),
			}); err != nil {
				t.Fatalf("Append(%d): %v", i, err)
			}
		}
		l.NotifySnapshotCut(3)
		if _, err := l.Append(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
			Payload:   []byte("live-04"),
		}); err != nil {
			t.Fatalf("Append(4): %v", err)
		}
		l.NotifySnapshotCut(4)

		// Append 5 triggers ONE probe of the 4 live covered segments and records lastCoveredProbeCount=4.
		backend.walStats.Store(0)
		if _, err := l.Append(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
			Payload:   []byte("tail-05"),
		}); err != nil {
			t.Fatalf("Append(5): %v", err)
		}
		if statsAfter5 := backend.walStats.Load(); statsAfter5 == 0 {
			t.Fatalf("expected 1 probe pass on Append(5), got 0 wal Stat calls")
		}

		// Append 6 MUST NOT re-probe the same 4 live covered segments!
		backend.walStats.Store(0)
		if _, err := l.Append(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: partID, Epoch: 1},
			Payload:   []byte("tail-06"),
		}); err != nil {
			t.Fatalf("Append(6): %v", err)
		}
		if statsAfter6 := backend.walStats.Load(); statsAfter6 != 0 {
			t.Fatalf("expected 0 wal Stat calls on Append(6) without new covered segments, got %d", statsAfter6)
		}
	})
}

func makeBenchManifest(n int) EpochManifest {
	segs := make([]SegmentDescriptor, n)
	for i := range segs {
		idx := uint64(i + 1)
		segs[i] = SegmentDescriptor{
			Epoch:       1,
			FirstIndex:  idx,
			LastIndex:   idx,
			Key:         SegmentKey("bench/p00", 1, idx, idx, idx),
			SizeBytes:   4160,
			RecordCount: 1,
		}
	}
	return EpochManifest{
		Version:     1,
		PartitionID: "p00",
		Epoch:       1,
		OwnerID:     "node-0",
		LastIndex:   uint64(n),
		Segments:    segs,
	}
}

func BenchmarkEpochManifest_StdlibJSONMarshal_500Segments(b *testing.B) {
	m := makeBenchManifest(500)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := json.Marshal(m)
		if err != nil || len(out) == 0 {
			b.Fatal(err)
		}
	}
}

func BenchmarkEpochManifest_FastEncodeJSON_500Segments(b *testing.B) {
	m := makeBenchManifest(500)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := encodeManifestJSON(&m)
		if len(out) == 0 {
			b.Fatal("empty")
		}
	}
}

func BenchmarkEpochManifest_IncrementalEncodeJSON_500Segments(b *testing.B) {
	m := makeBenchManifest(500)
	cached := encodeSegmentsListBodyJSON(m.Segments[:499])
	desc := m.Segments[499]
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		descJSON := appendSegmentDescriptorJSON(make([]byte, 0, 224), desc)
		out := encodeIncrementalManifestJSON(1, m.PartitionID, m.Epoch, m.OwnerID, m.LastIndex, m.PrunedThrough, cached, descJSON)
		if len(out) == 0 {
			b.Fatal("empty")
		}
	}
}
