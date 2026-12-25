package asyncmm_test

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/tree-db/treedb-distributed/asyncmm"
	"github.com/tree-db/treedb-distributed/crdt"
	"github.com/tree-db/treedb-distributed/hlc"
)

func checkIncrementalMatchesFullBuild(s *asyncmm.PeerReplicationShipper) error {
	snap := s.SnapshotState()
	entries := make([]asyncmm.KVEntry, 0, len(snap))
	for _, k := range slices.Sorted(maps.Keys(snap)) {
		entries = append(entries, asyncmm.KVEntry{Key: []byte(k), Value: snap[k]})
	}
	rebuilt := asyncmm.BuildRangeMerkleTree(entries).Digest()
	inc := s.MerkleDigest()
	if inc.Root != rebuilt.Root || inc.TotalKeys != rebuilt.TotalKeys || inc.Branches != rebuilt.Branches || inc.BucketHashes != rebuilt.BucketHashes || inc.BucketCounts != rebuilt.BucketCounts {
		return fmt.Errorf("incremental Merkle digest differs from full rebuild for %s: inc.TotalKeys=%d rebuilt.TotalKeys=%d", s.RegionID(), inc.TotalKeys, rebuilt.TotalKeys)
	}
	return nil
}

func checkBitIdenticalStores(a, b *asyncmm.PeerReplicationShipper) error {
	sa, sb := a.SnapshotState(), b.SnapshotState()
	if len(sa) != len(sb) {
		return fmt.Errorf("store key counts differ: %s=%d vs %s=%d", a.RegionID(), len(sa), b.RegionID(), len(sb))
	}
	for _, k := range slices.Sorted(maps.Keys(sa)) {
		va := sa[k]
		vb, ok := sb[k]
		if !ok {
			return fmt.Errorf("key %q missing on %s", k, b.RegionID())
		}
		if !bytes.Equal(va, vb) {
			return fmt.Errorf("key %q bytes differ between %s and %s", k, a.RegionID(), b.RegionID())
		}
	}
	return nil
}

func TestDST_AsyncActiveActive_ProlongedSplitBrainWALPruneAndMerkleHeal(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 75,
	}

	regions := []string{"us-east", "eu-central", "ap-northeast"}
	fields := []string{"avatar", "bio", "country", "plan", "theme"}
	setElems := [][]byte{[]byte("vip"), []byte("beta"), []byte("canary"), []byte("mobile")}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		markWALGap := h.Sometimes("wal_gap_detected_after_prune")
		markDeleteAndResurrect := h.Sometimes("row_delete_and_resurrect_across_split")
		markCounterSummed := h.Sometimes("pn_counter_summed_across_3_regions")

		h.Host("asyncmm-3region-cluster", func(w *dst.World) {
			ctx := context.Background()
			rng := w.Rand()
			mesh := newSimulatedWANMesh(w)
			mesh.setOneWayDelay("us-east", "eu-central", 40*time.Millisecond)
			mesh.setOneWayDelay("us-east", "ap-northeast", 75*time.Millisecond)
			mesh.setOneWayDelay("eu-central", "ap-northeast", 65*time.Millisecond)

			shippers := make(map[string]*asyncmm.PeerReplicationShipper, len(regions))
			for i, reg := range regions {
				peers := make([]string, 0, 2)
				for _, p := range regions {
					if p != reg {
						peers = append(peers, p)
					}
				}
				s, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
					Table:             "global_profiles",
					LocalRegion:       reg,
					LocalNodeID:       uint64(i + 1),
					Policy:            asyncmm.ConflictPolicyCRDT,
					Peers:             peers,
					Transport:         mesh.transportFor(reg),
					World:             w,
					MaxBatchMutations: 8,
				})
				if err != nil {
					h.Failf("NewPeerReplicationShipper(%s): %v", reg, err)
					return
				}
				shippers[reg] = s
				mesh.register(reg, s)
			}

			const keySpace = 24
			expectedCounters := make(map[string]int64, keySpace)
			baseWall := int64(1_000_000_000)

			loadLocalComposite := func(reg string, key []byte) (asyncmm.CompositeCRDT, error) {
				var comp asyncmm.CompositeCRDT
				if curRaw, ok := shippers[reg].Get(key); ok {
					decoded, err := asyncmm.DecodeCompositeCRDT(curRaw)
					if err != nil {
						return asyncmm.CompositeCRDT{}, err
					}
					comp = decoded
				}
				if comp.Counters == nil {
					comp.Counters = make(map[string]crdt.PNCounter)
				}
				if comp.Sets == nil {
					comp.Sets = make(map[string]crdt.ORSet)
				}
				return comp, nil
			}

			// Phase 1: Healthy WAN — seed initial writes and ship normally.
			for op := 0; op < 20; op++ {
				regIdx := rng.IntN(len(regions))
				reg := regions[regIdx]
				nodeID := uint64(regIdx + 1)
				k := fmt.Sprintf("user:%02d", rng.IntN(keySpace))
				st := crdt.OriginStamp{
					Timestamp: hlc.Timestamp{WallTime: baseWall + int64(op)*1000, Logical: uint32(rng.IntN(4))},
					RegionID:  reg,
					NodeID:    nodeID,
				}
				comp, err := loadLocalComposite(reg, []byte(k))
				if err != nil {
					h.Failf("phase1 decode %s: %v", k, err)
					return
				}
				comp.Fields.SetField(fields[rng.IntN(len(fields))], []byte(fmt.Sprintf(`"init-%s-%d"`, reg, op)), st)
				delta := int64(rng.IntN(11) - 5)
				if delta != 0 {
					ctr := comp.Counters["score"]
					ctr.Add(reg, nodeID, delta)
					comp.Counters["score"] = ctr
					expectedCounters[k] += delta
				}
				if _, err := shippers[reg].ApplyLocalWrite(ctx, []byte(k), asyncmm.EncodeCompositeCRDT(comp)); err != nil {
					h.Failf("phase1 ApplyLocalWrite: %v", err)
					return
				}
			}
			for _, reg := range regions {
				for pass := 0; pass < 4; pass++ {
					if err := shippers[reg].ShipAllOnce(ctx); err != nil {
						h.Failf("phase1 ShipAllOnce(%s): %v", reg, err)
						return
					}
				}
			}

			// Phase 2: SEVER ALL CROSS-REGION WAN LINKS (prolonged split-brain!).
			mesh.setSevered(true)

			sawDelete := false
			sawResurrect := false
			for op := 0; op < 90; op++ {
				regIdx := rng.IntN(len(regions))
				reg := regions[regIdx]
				nodeID := uint64(regIdx + 1)
				k := fmt.Sprintf("user:%02d", rng.IntN(keySpace))
				wall := baseWall + 500_000 + int64(op)*2000 + int64(rng.IntN(1500))
				st := crdt.OriginStamp{
					Timestamp: hlc.Timestamp{WallTime: wall, Logical: uint32(rng.IntN(8))},
					RegionID:  reg,
					NodeID:    nodeID,
				}
				comp, err := loadLocalComposite(reg, []byte(k))
				if err != nil {
					h.Failf("phase2 decode %s: %v", k, err)
					return
				}

				switch rng.IntN(5) {
				case 0, 1:
					if comp.Fields.IsDeleted() && !comp.Fields.RowDeleteStamp.IsZero() {
						sawResurrect = true
					}
					comp.Fields.SetField(fields[rng.IntN(len(fields))], []byte(fmt.Sprintf(`"%s-%d"`, reg, op)), st)
				case 2:
					comp.Fields.DeleteField(fields[rng.IntN(len(fields))], st)
				case 3:
					comp.Fields.DeleteRow(st)
					sawDelete = true
				case 4:
					elem := setElems[rng.IntN(len(setElems))]
					os := comp.Sets["badges"]
					if rng.IntN(2) == 0 {
						os.Add(elem, st)
					} else {
						os.Remove(elem, st.Timestamp)
					}
					comp.Sets["badges"] = os
				}

				delta := int64(rng.IntN(21) - 10)
				if delta != 0 {
					ctr := comp.Counters["score"]
					ctr.Add(reg, nodeID, delta)
					comp.Counters["score"] = ctr
					expectedCounters[k] += delta
				}

				if _, err := shippers[reg].ApplyLocalWrite(ctx, []byte(k), asyncmm.EncodeCompositeCRDT(comp)); err != nil {
					h.Failf("phase2 ApplyLocalWrite(%s, %s): %v", reg, k, err)
					return
				}
				if op%15 == 0 {
					_ = shippers[reg].ShipAllOnce(ctx)
				}
			}
			if sawDelete && sawResurrect {
				markDeleteAndResurrect()
			}

			// Phase 3: PRUNE/TRUNCATE ALL LOCAL WALS during the prolonged partition!
			for _, reg := range regions {
				shippers[reg].TruncateAllLocalWAL()
			}

			// Phase 4: HEAL WAN LINKS! Shipper detects WAL gaps; Merkle Anti-Entropy heals!
			mesh.setSevered(false)
			for _, reg := range regions {
				_ = shippers[reg].ShipAllOnce(ctx)
				peersMap := shippers[reg].LagStats().Peers
				for _, peerName := range slices.Sorted(maps.Keys(peersMap)) {
					ps := peersMap[peerName]
					if ps.WALGapDetected || ps.WALGapsTotal > 0 {
						markWALGap()
					}
				}
			}

			pairs := [][2]string{
				{"us-east", "eu-central"},
				{"eu-central", "ap-northeast"},
				{"us-east", "ap-northeast"},
				{"us-east", "eu-central"},
			}
			for _, pair := range pairs {
				if _, err := asyncmm.DiffAndRepairBuckets(ctx, shippers[pair[0]], shippers[pair[1]], nil); err != nil {
					h.Failf("DiffAndRepairBuckets(%s, %s): %v", pair[0], pair[1], err)
					return
				}
			}

			// Verify WALGapDetected is cleared once Merkle anti-entropy has converged peers
			// (while preserving historical WALGapsTotal).
			for _, reg := range regions {
				peersMap := shippers[reg].LagStats().Peers
				for _, peerName := range slices.Sorted(maps.Keys(peersMap)) {
					if peersMap[peerName].WALGapDetected {
						h.Failf("region %s peer %s still has WALGapDetected=true after Merkle repair", reg, peerName)
						return
					}
				}
			}

			// Phase 5: Post-heal writes & normal streaming ship resume cleanly.
			for i, reg := range regions {
				k := []byte("user:00")
				st := crdt.OriginStamp{
					Timestamp: hlc.Timestamp{WallTime: baseWall + 5_000_000 + int64(i)*1000},
					RegionID:  reg,
					NodeID:    uint64(i + 1),
				}
				cur, err := loadLocalComposite(reg, k)
				if err != nil {
					h.Failf("phase5 decode: %v", err)
					return
				}
				cur.Fields.SetField("post_heal_"+reg, []byte(`"ok"`), st)
				ctr := cur.Counters["score"]
				ctr.Add(reg, uint64(i+1), 100)
				cur.Counters["score"] = ctr
				expectedCounters["user:00"] += 100
				if _, err := shippers[reg].ApplyLocalWrite(ctx, k, asyncmm.EncodeCompositeCRDT(cur)); err != nil {
					h.Failf("phase5 write(%s): %v", reg, err)
					return
				}
			}
			for _, reg := range regions {
				for pass := 0; pass < 3; pass++ {
					if err := shippers[reg].ShipAllOnce(ctx); err != nil {
						h.Failf("phase5 ShipAllOnce(%s): %v", reg, err)
						return
					}
				}
			}

			// Assert Phase-5 streaming alone converged all 3 regions (InSyncBefore=true, 0 bytes exchanged)
			// so post-heal streaming regressions cannot hide behind Merkle repair!
			for _, pair := range pairs[:3] {
				res, err := asyncmm.DiffAndRepairBuckets(ctx, shippers[pair[0]], shippers[pair[1]], nil)
				if err != nil {
					h.Failf("post-heal DiffAndRepairBuckets(%s, %s): %v", pair[0], pair[1], err)
					return
				}
				if !res.InSyncBefore || res.BytesExchanged != 0 {
					h.Failf("post-heal streaming failed to converge (%s, %s) without Merkle repair: res=%+v", pair[0], pair[1], res)
					return
				}
			}

			if mesh.echoBatches.Load() != 0 {
				h.Failf("echo loop batches detected: %d", mesh.echoBatches.Load())
				return
			}

			ref := shippers["us-east"]
			if err := checkIncrementalMatchesFullBuild(ref); err != nil {
				h.Failf("%v", err)
				return
			}
			for _, reg := range regions[1:] {
				other := shippers[reg]
				if err := checkIncrementalMatchesFullBuild(other); err != nil {
					h.Failf("%v", err)
					return
				}
				if ref.MerkleDigest().Root != other.MerkleDigest().Root {
					h.Failf("Merkle root mismatch between us-east and %s after heal", reg)
					return
				}
				if err := checkBitIdenticalStores(ref, other); err != nil {
					h.Failf("%v", err)
					return
				}
			}

			snap := ref.SnapshotState()
			for _, k := range slices.Sorted(maps.Keys(expectedCounters)) {
				wantSum := expectedCounters[k]
				raw, ok := snap[k]
				if !ok {
					h.Failf("expected key %q to exist after convergence", k)
					return
				}
				dec, err := asyncmm.DecodeCompositeCRDT(raw)
				if err != nil {
					h.Failf("DecodeCompositeCRDT(%s): %v", k, err)
					return
				}
				if got := dec.Counters["score"].Value(); got != wantSum {
					h.Failf("key %s PN-Counter sum = %d, want %d", k, got, wantSum)
					return
				}
			}
			if expectedCounters["user:00"] != 0 {
				markCounterSummed()
			}
		})
	})
}
