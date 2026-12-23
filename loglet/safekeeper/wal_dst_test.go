package safekeeper

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/fault/faults"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

type dstEntryRec struct {
	term uint64
	data []byte
}

func makeDSTPayload(groupTag uint32, term, index uint64, size int) []byte {
	if size < 20 {
		size = 20
	}
	b := make([]byte, size)
	binary.BigEndian.PutUint32(b[0:4], groupTag)
	binary.BigEndian.PutUint64(b[4:12], term)
	binary.BigEndian.PutUint64(b[12:20], index)
	for i := 20; i < size; i++ {
		b[i] = byte(groupTag ^ uint32(term) ^ uint32(index) ^ uint32(i))
	}
	return b
}

func verifyDSTPayload(groupTag uint32, term, index uint64, data []byte) error {
	if len(data) < 20 {
		return fmt.Errorf("payload too short (%d bytes) for group=%d term=%d idx=%d", len(data), groupTag, term, index)
	}
	want := makeDSTPayload(groupTag, term, index, len(data))
	if !bytes.Equal(data, want) {
		return fmt.Errorf("silent payload corruption for group=%d term=%d idx=%d (len=%d)", groupTag, term, index, len(data))
	}
	return nil
}

type dstGroupOracle struct {
	tag uint32

	durableTerm    uint64
	durableVote    uint64
	durableSnapIdx uint64
	durableEntries map[uint64]dstEntryRec

	// nextIndex tracks the highest index ever attempted (committed or in-flight)
	// so each new Save uses a fresh strictly increasing index (no ambiguous
	// overwrite of an earlier durable entry on crash).
	nextTerm  uint64
	nextIndex uint64
	snapData  []byte
	compacted uint64

	// allowedTerms records every (term, vote) pair ever attempted and
	// maxAttemptedCommit bounds valid HardState.Commit values so silent
	// corruption of HardState fields is caught even on disk.corrupt sweeps.
	allowedTerms       map[uint64]uint64
	maxAttemptedCommit uint64
}

func newDSTGroupOracle(tag uint32) *dstGroupOracle {
	return &dstGroupOracle{
		tag:            tag,
		durableEntries: make(map[uint64]dstEntryRec),
		allowedTerms:   make(map[uint64]uint64),
		nextTerm:       1,
		nextIndex:      1,
	}
}

func (o *dstGroupOracle) checkLoaded(st WALState, checkDurability bool) error {
	var hsTerm, hsVote, hsCommit uint64
	if st.HardState != nil && !raft.IsEmptyHardState(st.HardState) {
		hsTerm = st.HardState.GetTerm()
		hsVote = st.HardState.GetVote()
		hsCommit = st.HardState.GetCommit()
	}

	var snapIdx uint64
	if st.Snapshot != nil && st.Snapshot.Metadata != nil {
		snapIdx = st.Snapshot.GetMetadata().GetIndex()
		snapTerm := st.Snapshot.GetMetadata().GetTerm()
		if err := verifyDSTPayload(o.tag, snapTerm, snapIdx, st.Snapshot.Data); err != nil {
			return fmt.Errorf("snapshot: %w", err)
		}
	}

	loadedMap := make(map[uint64]dstEntryRec, len(st.Entries))
	for _, e := range st.Entries {
		if e == nil {
			return errors.New("nil entry in loaded WALState")
		}
		idx := e.GetIndex()
		term := e.GetTerm()
		if err := verifyDSTPayload(o.tag, term, idx, e.Data); err != nil {
			return fmt.Errorf("entry idx=%d: %w", idx, err)
		}
		if _, dup := loadedMap[idx]; dup {
			return fmt.Errorf("duplicate entry index %d in loaded WALState", idx)
		}
		loadedMap[idx] = dstEntryRec{term: term, data: e.Data}
	}

	if hsTerm > 0 {
		wantVote, ok := o.allowedTerms[hsTerm]
		if !ok {
			return fmt.Errorf("corrupt HardState term=%d vote=%d not in attempted set", hsTerm, hsVote)
		}
		if hsVote != wantVote {
			return fmt.Errorf("corrupt HardState vote=%d for term=%d (want %d)", hsVote, hsTerm, wantVote)
		}
		if hsCommit > o.maxAttemptedCommit {
			return fmt.Errorf("corrupt HardState commit=%d exceeds max attempted commit %d", hsCommit, o.maxAttemptedCommit)
		}
	}

	if !checkDurability {
		// Even in disk.corrupt mode, when Open/Load succeeds without returning
		// ErrCorruptWAL, silently cleared/empty state after acked writes must fail.
		if o.durableTerm > 0 && hsTerm == 0 {
			return fmt.Errorf("silently cleared HardState after durable term %d", o.durableTerm)
		}
		if hsTerm < o.durableTerm {
			return fmt.Errorf("lost durable HardState term under corrupt check: got %d, want >= %d", hsTerm, o.durableTerm)
		}
		if snapIdx < o.durableSnapIdx {
			return fmt.Errorf("lost durable snapshot index under corrupt check: got %d, want >= %d", snapIdx, o.durableSnapIdx)
		}
		for idx, want := range o.durableEntries {
			if idx <= snapIdx {
				continue
			}
			got, ok := loadedMap[idx]
			if !ok {
				return fmt.Errorf("lost durable entry idx=%d under corrupt check (loadedSnapIdx=%d, durableSnapIdx=%d)", idx, snapIdx, o.durableSnapIdx)
			}
			if got.term != want.term || !bytes.Equal(got.data, want.data) {
				return fmt.Errorf("mismatched durable entry idx=%d under corrupt check", idx)
			}
		}
		return nil
	}

	if hsTerm < o.durableTerm {
		return fmt.Errorf("lost durable HardState term: got %d, want >= %d", hsTerm, o.durableTerm)
	}
	if hsTerm == o.durableTerm && o.durableVote != 0 && hsVote != o.durableVote {
		return fmt.Errorf("lost durable HardState vote for term %d: got %d, want %d", hsTerm, hsVote, o.durableVote)
	}
	if snapIdx < o.durableSnapIdx {
		return fmt.Errorf("lost durable snapshot index: got %d, want >= %d", snapIdx, o.durableSnapIdx)
	}
	for idx, want := range o.durableEntries {
		if idx <= snapIdx {
			continue
		}
		got, ok := loadedMap[idx]
		if !ok {
			return fmt.Errorf("lost durable entry idx=%d (term=%d, loadedSnapIdx=%d, durableSnapIdx=%d)", idx, want.term, snapIdx, o.durableSnapIdx)
		}
		if got.term != want.term || !bytes.Equal(got.data, want.data) {
			return fmt.Errorf("mismatched durable entry idx=%d: got term=%d len=%d, want term=%d len=%d", idx, got.term, len(got.data), want.term, len(want.data))
		}
	}
	return nil
}

// syncFromLoaded resets volatile in-memory Raft nextIndex/nextTerm cursors to
// match the recovered WAL state on restart, preventing a killed in-flight Save
// from leaving a Raft-illegal index gap on the next incarnation.
func (o *dstGroupOracle) syncFromLoaded(st WALState) {
	var lastIdx uint64
	if st.Snapshot != nil && st.Snapshot.Metadata != nil {
		lastIdx = st.Snapshot.GetMetadata().GetIndex()
		if t := st.Snapshot.GetMetadata().GetTerm(); t > o.nextTerm {
			o.nextTerm = t
		}
	}
	for _, e := range st.Entries {
		if idx := e.GetIndex(); idx > lastIdx {
			lastIdx = idx
		}
		if t := e.GetTerm(); t > o.nextTerm {
			o.nextTerm = t
		}
	}
	if st.HardState != nil && st.HardState.GetTerm() > o.nextTerm {
		o.nextTerm = st.HardState.GetTerm()
	}
	o.nextIndex = lastIdx + 1
}

func runDiskWALDST(t *testing.T, opts dsttest.Options, disableSync bool, allowCorrupt bool, allowTransientOpenErr bool) dsttest.Report {
	t.Helper()
	body := func(h *dsttest.Harness) {
		const dir = "wal"
		var mu sync.Mutex
		oracle := newDSTGroupOracle(0xD15C0001)

		checkRecovery := func(w *dst.World, inFinal bool) error {
			wal, err := OpenDiskWALStore(dir, DiskWALOptions{
				MaxSegmentBytes: 1024,
				DisableSync:     disableSync,
				World:           w,
			})
			if err != nil {
				if allowCorrupt && errors.Is(err, ErrCorruptWAL) {
					return nil
				}
				if allowTransientOpenErr && !inFinal {
					return nil
				}
				return fmt.Errorf("OpenDiskWALStore failed: %w", err)
			}
			st, err := wal.Load()
			_ = wal.Close()
			if err != nil {
				if allowCorrupt && errors.Is(err, ErrCorruptWAL) {
					return nil
				}
				if allowTransientOpenErr && !inFinal {
					return nil
				}
				return fmt.Errorf("Load failed: %w", err)
			}
			mu.Lock()
			defer mu.Unlock()
			return oracle.checkLoaded(st, !allowCorrupt)
		}

		walHost := h.Host("wal", func(w *dst.World) {
			wal, err := OpenDiskWALStore(dir, DiskWALOptions{
				MaxSegmentBytes: 1024,
				DisableSync:     disableSync,
				World:           w,
			})
			if err != nil {
				if allowCorrupt && errors.Is(err, ErrCorruptWAL) {
					return
				}
				if allowTransientOpenErr {
					return
				}
				h.Failf("OpenDiskWALStore on startup/restart: %v", err)
				return
			}
			defer func() { _ = wal.Close() }()

			st, err := wal.Load()
			if err != nil {
				if allowCorrupt && errors.Is(err, ErrCorruptWAL) {
					return
				}
				if allowTransientOpenErr {
					return
				}
				h.Failf("Load on startup/restart: %v", err)
				return
			}

			mu.Lock()
			if err := oracle.checkLoaded(st, !allowCorrupt); err != nil {
				mu.Unlock()
				h.Failf("invariant on reopen: %v", err)
				return
			}
			oracle.syncFromLoaded(st)
			mu.Unlock()

			rng := w.Rand()
			for step := 0; step < 24; step++ {
				op := rng.IntN(10)
				mu.Lock()
				switch {
				case op < 5:
					// Save 1-2 new entries + optional term bump (MustSync).
					if rng.IntN(4) == 0 {
						oracle.nextTerm++
					}
					term := oracle.nextTerm
					vote := uint64(1 + (term % 3))
					oracle.allowedTerms[term] = vote
					count := 1 + rng.IntN(2)
					entries := make([]*raftpb.Entry, count)
					recs := make(map[uint64]dstEntryRec, count)
					var lastIdx uint64
					for i := 0; i < count; i++ {
						idx := oracle.nextIndex
						oracle.nextIndex++
						lastIdx = idx
						payload := makeDSTPayload(oracle.tag, term, idx, 320+rng.IntN(300))
						entries[i] = makeCompactTestEntry(term, idx, payload)
						recs[idx] = dstEntryRec{term: term, data: payload}
					}
					hs := makeCompactTestHS(term, vote, lastIdx)
					if lastIdx > oracle.maxAttemptedCommit {
						oracle.maxAttemptedCommit = lastIdx
					}
					mu.Unlock()

					if err := wal.Save(hs, nil, entries); err != nil {
						if allowTransientOpenErr || allowCorrupt {
							return
						}
						h.Failf("Save failed: %v", err)
						return
					}
					mu.Lock()
					if term > oracle.durableTerm {
						oracle.durableTerm = term
						oracle.durableVote = vote
					} else if term == oracle.durableTerm && oracle.durableVote == 0 {
						oracle.durableVote = vote
					}
					for idx, r := range recs {
						oracle.durableEntries[idx] = r
					}
					mu.Unlock()

				case op < 7:
					// SaveCompactSnapshot at an already durable index (if any).
					if oracle.nextIndex <= 1 {
						mu.Unlock()
						continue
					}
					snapIdx := oracle.nextIndex - 1
					term := oracle.nextTerm
					vote := uint64(1 + (term % 3))
					oracle.allowedTerms[term] = vote
					snapData := makeDSTPayload(oracle.tag, term, snapIdx, 64)
					hs := makeCompactTestHS(term, vote, snapIdx)
					if snapIdx > oracle.maxAttemptedCommit {
						oracle.maxAttemptedCommit = snapIdx
					}
					snap := makeCompactTestSnap(term, snapIdx, snapData)
					mu.Unlock()

					if err := wal.SaveCompactSnapshot(hs, snap); err != nil {
						if allowTransientOpenErr || allowCorrupt {
							return
						}
						h.Failf("SaveCompactSnapshot failed: %v", err)
						return
					}
					mu.Lock()
					if snapIdx > oracle.durableSnapIdx {
						oracle.durableSnapIdx = snapIdx
						oracle.snapData = snapData
						for idx := range oracle.durableEntries {
							if idx <= snapIdx {
								delete(oracle.durableEntries, idx)
							}
						}
					}
					if term > oracle.durableTerm {
						oracle.durableTerm = term
						oracle.durableVote = vote
					}
					mu.Unlock()

				case op < 9:
					// Compact up to durableSnapIdx.
					compactUpTo := oracle.durableSnapIdx
					if compactUpTo == 0 || compactUpTo <= oracle.compacted {
						mu.Unlock()
						continue
					}
					mu.Unlock()

					if err := wal.Compact(compactUpTo); err != nil {
						if allowTransientOpenErr || allowCorrupt {
							return
						}
						h.Failf("Compact(%d) failed: %v", compactUpTo, err)
						return
					}
					mu.Lock()
					if compactUpTo > oracle.compacted {
						oracle.compacted = compactUpTo
					}
					mu.Unlock()

				default:
					// Commit-only HardState update (no MustSync).
					term := oracle.durableTerm
					vote := oracle.durableVote
					if term == 0 {
						mu.Unlock()
						continue
					}
					commit := oracle.nextIndex - 1
					if commit > oracle.maxAttemptedCommit {
						oracle.maxAttemptedCommit = commit
					}
					hs := makeCompactTestHS(term, vote, commit)
					mu.Unlock()
					if err := wal.Save(hs, nil, nil); err != nil {
						if allowTransientOpenErr || allowCorrupt {
							return
						}
						h.Failf("Save commit-only HS failed: %v", err)
						return
					}
				}
				w.Sleep(10 * time.Millisecond)
			}
		})

		h.Final("durable_and_reopenable", func(_ *dst.World) error {
			return checkRecovery(walHost.World(), true)
		})
	}
	if disableSync {
		return dsttest.Sweep(t, opts, body)
	}
	dsttest.Run(t, opts, body)
	return dsttest.Report{}
}

func runGroupWALDST(t *testing.T, opts dsttest.Options, disableSync bool, allowTransientOpenErr bool) {
	t.Helper()
	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		const dir = "gwal"
		groupKeys := []string{"g1", "g2", "g3"}
		var mu sync.Mutex
		oracles := map[string]*dstGroupOracle{
			"g1": newDSTGroupOracle(0x67000001),
			"g2": newDSTGroupOracle(0x67000002),
			"g3": newDSTGroupOracle(0x67000003),
		}

		checkAllGroups := func(gw *GroupWALStore, syncCursors bool) error {
			mu.Lock()
			defer mu.Unlock()
			for _, gk := range groupKeys {
				st, err := gw.ForGroup(gk).Load()
				if err != nil {
					return fmt.Errorf("group %s Load: %w", gk, err)
				}
				if err := oracles[gk].checkLoaded(st, true); err != nil {
					return fmt.Errorf("group %s: %w", gk, err)
				}
				if syncCursors {
					oracles[gk].syncFromLoaded(st)
				}
			}
			return nil
		}

		gwalHost := h.Host("gwal", func(w *dst.World) {
			gw, err := OpenGroupWALStore(dir, DiskWALOptions{
				MaxSegmentBytes: 1024,
				DisableSync:     disableSync,
				World:           w,
			})
			if err != nil {
				if allowTransientOpenErr {
					return
				}
				h.Failf("OpenGroupWALStore on startup/restart: %v", err)
				return
			}
			defer func() { _ = gw.Close() }()

			if err := checkAllGroups(gw, true); err != nil {
				if allowTransientOpenErr {
					return
				}
				h.Failf("invariant on reopen: %v", err)
				return
			}

			rng := w.Rand()
			for step := 0; step < 30; step++ {
				gk := groupKeys[rng.IntN(len(groupKeys))]
				gs := gw.ForGroup(gk)
				o := oracles[gk]
				op := rng.IntN(10)

				mu.Lock()
				switch {
				case op < 5:
					if rng.IntN(4) == 0 {
						o.nextTerm++
					}
					term := o.nextTerm
					vote := uint64(1 + (term % 3))
					o.allowedTerms[term] = vote
					count := 1 + rng.IntN(2)
					entries := make([]*raftpb.Entry, count)
					recs := make(map[uint64]dstEntryRec, count)
					var lastIdx uint64
					for i := 0; i < count; i++ {
						idx := o.nextIndex
						o.nextIndex++
						lastIdx = idx
						payload := makeDSTPayload(o.tag, term, idx, 256+rng.IntN(256))
						entries[i] = makeCompactTestEntry(term, idx, payload)
						recs[idx] = dstEntryRec{term: term, data: payload}
					}
					hs := makeCompactTestHS(term, vote, lastIdx)
					if lastIdx > o.maxAttemptedCommit {
						o.maxAttemptedCommit = lastIdx
					}
					mu.Unlock()

					if err := gs.Save(hs, nil, entries); err != nil {
						if allowTransientOpenErr {
							return
						}
						h.Failf("group %s Save failed: %v", gk, err)
						return
					}
					mu.Lock()
					if term > o.durableTerm {
						o.durableTerm = term
						o.durableVote = vote
					} else if term == o.durableTerm && o.durableVote == 0 {
						o.durableVote = vote
					}
					for idx, r := range recs {
						o.durableEntries[idx] = r
					}
					mu.Unlock()

				case op < 8:
					if o.nextIndex <= 1 {
						mu.Unlock()
						continue
					}
					snapIdx := o.nextIndex - 1
					term := o.nextTerm
					vote := uint64(1 + (term % 3))
					o.allowedTerms[term] = vote
					snapData := makeDSTPayload(o.tag, term, snapIdx, 64)
					hs := makeCompactTestHS(term, vote, snapIdx)
					if snapIdx > o.maxAttemptedCommit {
						o.maxAttemptedCommit = snapIdx
					}
					snap := makeCompactTestSnap(term, snapIdx, snapData)
					mu.Unlock()

					if err := gs.SaveCompactSnapshot(hs, snap); err != nil {
						if allowTransientOpenErr {
							return
						}
						h.Failf("group %s SaveCompactSnapshot failed: %v", gk, err)
						return
					}
					mu.Lock()
					if snapIdx > o.durableSnapIdx {
						o.durableSnapIdx = snapIdx
						o.snapData = snapData
						for idx := range o.durableEntries {
							if idx <= snapIdx {
								delete(o.durableEntries, idx)
							}
						}
					}
					if term > o.durableTerm {
						o.durableTerm = term
						o.durableVote = vote
					}
					mu.Unlock()

				default:
					compactUpTo := o.durableSnapIdx
					if compactUpTo == 0 || compactUpTo <= o.compacted {
						mu.Unlock()
						continue
					}
					mu.Unlock()

					if err := gs.Compact(compactUpTo); err != nil {
						if allowTransientOpenErr {
							return
						}
						h.Failf("group %s Compact(%d) failed: %v", gk, compactUpTo, err)
						return
					}
					mu.Lock()
					if compactUpTo > o.compacted {
						o.compacted = compactUpTo
					}
					mu.Unlock()
				}
				w.Sleep(10 * time.Millisecond)
			}
		})

		h.Final("all_groups_durable_and_reopenable", func(_ *dst.World) error {
			gw, err := OpenGroupWALStore(dir, DiskWALOptions{
				MaxSegmentBytes: 1024,
				DisableSync:     disableSync,
				World:           gwalHost.World(),
			})
			if err != nil {
				return fmt.Errorf("OpenGroupWALStore final: %w", err)
			}
			defer func() { _ = gw.Close() }()
			return checkAllGroups(gw, false)
		})
	})
}

func strictPowerLossMix() fault.Mix {
	patterns := []string{"host.power-loss", "disk.fsync-strict", "disk.dirs-unordered"}
	patterns = append(patterns, faults.PowerLossEffects()...)
	patterns = append(patterns, faults.StrictPOSIX()...)
	return fault.Enable(patterns...)
}

func diskErrorsMix() fault.Mix {
	return fault.Enable(
		"disk.errors.fsync",
		"disk.errors.dir-fsync",
		"disk.errors.write",
		"disk.errors.read",
		"disk.errors.meta",
		"disk.errors.no-space",
		"disk.errors.close",
	)
}

func TestDiskWAL_DST_Strict2000(t *testing.T) {
	runDiskWALDST(t, dsttest.Options{
		Seeds:         2000,
		Faults:        strictPowerLossMix(),
		FaultPhase:    4 * time.Second,
		RecoveryPhase: 2 * time.Second,
	}, false, false, false)
}

func TestDiskWAL_DST_DiskErrors2000(t *testing.T) {
	runDiskWALDST(t, dsttest.Options{
		Seeds:         2000,
		Faults:        diskErrorsMix(),
		FaultPhase:    4 * time.Second,
		RecoveryPhase: 2 * time.Second,
	}, false, false, true)
}

func TestDiskWAL_DST_Corrupt500(t *testing.T) {
	runDiskWALDST(t, dsttest.Options{
		Seeds:         500,
		Faults:        fault.Enable("disk.corrupt"),
		FaultPhase:    4 * time.Second,
		RecoveryPhase: 2 * time.Second,
	}, false, true, false)
}

func TestDiskWAL_DST_DisableSyncPlant(t *testing.T) {
	rep := runDiskWALDST(t, dsttest.Options{
		Seeds:         20,
		Faults:        strictPowerLossMix(),
		FaultPhase:    4 * time.Second,
		RecoveryPhase: 2 * time.Second,
	}, true, false, false)
	if rep.OK() || len(rep.Failed) == 0 {
		t.Fatalf("expected DisableSync plant to fail under power loss + StrictPOSIX, but all %d seeds passed", rep.Runs)
	}
	t.Logf("DisableSync plant caught as expected: %d/%d seeds failed", len(rep.Failed), rep.Runs)
}

func TestGroupWAL_DST_Strict1000(t *testing.T) {
	runGroupWALDST(t, dsttest.Options{
		Seeds:         1000,
		Faults:        strictPowerLossMix(),
		FaultPhase:    4 * time.Second,
		RecoveryPhase: 2 * time.Second,
	}, false, false)
}

func TestGroupWAL_DST_DiskErrors1000(t *testing.T) {
	runGroupWALDST(t, dsttest.Options{
		Seeds:         1000,
		Faults:        diskErrorsMix(),
		FaultPhase:    4 * time.Second,
		RecoveryPhase: 2 * time.Second,
	}, false, true)
}

func TestSimWALDirLockExclusive(t *testing.T) {
	dsttest.Run(t, dsttest.Options{
		Seeds:         1,
		FaultPhase:    time.Second,
		RecoveryPhase: time.Second,
	}, func(h *dsttest.Harness) {
		h.Host("lock", func(w *dst.World) {
			w1, err := OpenDiskWALStore("dwal", DiskWALOptions{World: w})
			if err != nil {
				h.Failf("OpenDiskWALStore #1: %v", err)
				return
			}
			if w2, err := OpenDiskWALStore("dwal", DiskWALOptions{World: w}); !errors.Is(err, ErrWALLocked) {
				if w2 != nil {
					_ = w2.Close()
				}
				_ = w1.Close()
				h.Failf("expected ErrWALLocked on concurrent DiskWALStore open, got %v", err)
				return
			}
			if err := w1.Close(); err != nil {
				h.Failf("Close DiskWALStore #1: %v", err)
				return
			}
			w3, err := OpenDiskWALStore("dwal", DiskWALOptions{World: w})
			if err != nil {
				h.Failf("reopen DiskWALStore after Close: %v", err)
				return
			}
			_ = w3.Close()

			g1, err := OpenGroupWALStore("gwal", DiskWALOptions{World: w})
			if err != nil {
				h.Failf("OpenGroupWALStore #1: %v", err)
				return
			}
			if g2, err := OpenGroupWALStore("gwal", DiskWALOptions{World: w}); !errors.Is(err, ErrWALLocked) {
				if g2 != nil {
					_ = g2.Close()
				}
				_ = g1.Close()
				h.Failf("expected ErrWALLocked on concurrent GroupWALStore open, got %v", err)
				return
			}
			if err := g1.Close(); err != nil {
				h.Failf("Close GroupWALStore #1: %v", err)
				return
			}
			g3, err := OpenGroupWALStore("gwal", DiskWALOptions{World: w})
			if err != nil {
				h.Failf("reopen GroupWALStore after Close: %v", err)
				return
			}
			_ = g3.Close()
		})
	})
}

func TestDSTGroupOracleRejectsCorruptStates(t *testing.T) {
	newAckedOracle := func() *dstGroupOracle {
		o := newDSTGroupOracle(0xD15C0001)
		o.allowedTerms[2] = 1
		o.durableTerm = 2
		o.durableVote = 1
		o.maxAttemptedCommit = 5
		o.durableEntries[5] = dstEntryRec{term: 2, data: makeDSTPayload(o.tag, 2, 5, 32)}
		return o
	}

	t.Run("empty_after_acked_save", func(t *testing.T) {
		o := newAckedOracle()
		if err := o.checkLoaded(WALState{}, false); err == nil {
			t.Fatalf("expected error for silently cleared empty state after acked save")
		}
	})

	t.Run("cleared_vote", func(t *testing.T) {
		o := newAckedOracle()
		st := WALState{
			HardState: makeCompactTestHS(2, 0, 5),
			Entries:   []*raftpb.Entry{makeCompactTestEntry(2, 5, makeDSTPayload(o.tag, 2, 5, 32))},
		}
		if err := o.checkLoaded(st, false); err == nil {
			t.Fatalf("expected error for cleared vote in HardState")
		}
	})

	t.Run("invalid_commit_index", func(t *testing.T) {
		o := newAckedOracle()
		st := WALState{
			HardState: makeCompactTestHS(2, 1, 99),
			Entries:   []*raftpb.Entry{makeCompactTestEntry(2, 5, makeDSTPayload(o.tag, 2, 5, 32))},
		}
		if err := o.checkLoaded(st, false); err == nil {
			t.Fatalf("expected error for invalid commit index > maxAttemptedCommit")
		}
	})
}

type failFirstCloseFile struct {
	dst.File
	closeErr   error
	closeCalls atomic.Int64
}

func (f *failFirstCloseFile) Close() error {
	n := f.closeCalls.Add(1)
	if n == 1 {
		_ = f.File.Close()
		return f.closeErr
	}
	return f.File.Close()
}

func TestGroupWAL_RotateCloseErrorDoesNotDoubleClose(t *testing.T) {
	store, err := OpenGroupWALStore(t.TempDir(), DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenGroupWALStore: %v", err)
	}
	injected := errors.New("injected rotate close error")
	store.mu.Lock()
	prevSeq := store.lastSeq
	wrapped := &failFirstCloseFile{
		File:     store.activeFile,
		closeErr: injected,
	}
	store.activeFile = wrapped
	rotErr := store.rotateLocked()
	activeAfter := store.activeFile
	sizeAfter := store.activeSize
	unsyncedAfter := store.unsynced
	store.mu.Unlock()

	if !errors.Is(rotErr, injected) {
		_ = store.Close()
		t.Fatalf("rotateLocked err = %v, want wrapped %v", rotErr, injected)
	}
	if activeAfter != nil || sizeAfter != 0 || unsyncedAfter {
		_ = store.Close()
		t.Fatalf("state after failed rotateLocked close: activeFile=%v activeSize=%d unsynced=%v, want nil/0/false", activeAfter, sizeAfter, unsyncedAfter)
	}

	hs := makeCompactTestHS(1, 1, 1)
	entry := makeCompactTestEntry(1, 1, []byte("after-rotate-close-err"))
	if err := store.ForGroup("g1").Save(hs, nil, []*raftpb.Entry{entry}); err != nil {
		_ = store.Close()
		t.Fatalf("post-error Save failed: %v", err)
	}
	store.mu.Lock()
	seqAfterSave := store.lastSeq
	store.mu.Unlock()
	if seqAfterSave != prevSeq+1 {
		_ = store.Close()
		t.Fatalf("lastSeq after post-error Save = %d, want %d", seqAfterSave, prevSeq+1)
	}
	if got := wrapped.closeCalls.Load(); got != 1 {
		_ = store.Close()
		t.Fatalf("rotated activeFile Close() called %d times after post-error Save, want 1", got)
	}
	closeErr := store.Close()
	if got := wrapped.closeCalls.Load(); got != 1 {
		t.Fatalf("rotated activeFile Close() called %d times, want 1 (store.Close err=%v)", got, closeErr)
	}
	if closeErr != nil {
		t.Fatalf("Close after failed rotate: %v", closeErr)
	}
}

func TestDiskWAL_RotateCloseErrorDoesNotDoubleClose(t *testing.T) {
	store, err := OpenDiskWALStore(t.TempDir(), DiskWALOptions{})
	if err != nil {
		t.Fatalf("OpenDiskWALStore: %v", err)
	}
	injected := errors.New("injected rotate close error")
	store.mu.Lock()
	prevSeq := store.lastSeq
	wrapped := &failFirstCloseFile{
		File:     store.activeFile,
		closeErr: injected,
	}
	store.activeFile = wrapped
	rotErr := store.rotateLocked()
	activeAfter := store.activeFile
	sizeAfter := store.activeSize
	unsyncedAfter := store.unsynced
	store.mu.Unlock()

	if !errors.Is(rotErr, injected) {
		_ = store.Close()
		t.Fatalf("rotateLocked err = %v, want wrapped %v", rotErr, injected)
	}
	if activeAfter != nil || sizeAfter != 0 || unsyncedAfter {
		_ = store.Close()
		t.Fatalf("state after failed rotateLocked close: activeFile=%v activeSize=%d unsynced=%v, want nil/0/false", activeAfter, sizeAfter, unsyncedAfter)
	}

	hs := makeCompactTestHS(1, 1, 1)
	entry := makeCompactTestEntry(1, 1, []byte("after-rotate-close-err"))
	if err := store.Save(hs, nil, []*raftpb.Entry{entry}); err != nil {
		_ = store.Close()
		t.Fatalf("post-error Save failed: %v", err)
	}
	store.mu.Lock()
	seqAfterSave := store.lastSeq
	store.mu.Unlock()
	if seqAfterSave != prevSeq+1 {
		_ = store.Close()
		t.Fatalf("lastSeq after post-error Save = %d, want %d", seqAfterSave, prevSeq+1)
	}
	if got := wrapped.closeCalls.Load(); got != 1 {
		_ = store.Close()
		t.Fatalf("rotated activeFile Close() called %d times after post-error Save, want 1", got)
	}
	closeErr := store.Close()
	if got := wrapped.closeCalls.Load(); got != 1 {
		t.Fatalf("rotated activeFile Close() called %d times, want 1 (store.Close err=%v)", got, closeErr)
	}
	if closeErr != nil {
		t.Fatalf("Close after failed rotate: %v", closeErr)
	}
}

func TestGroupWAL_RotateCloseErrorCompactCarryForward(t *testing.T) {
	dir := t.TempDir()
	opts := DiskWALOptions{MaxSegmentBytes: 1024}
	store, err := OpenGroupWALStore(dir, opts)
	if err != nil {
		t.Fatalf("OpenGroupWALStore: %v", err)
	}
	g1 := store.ForGroup("g1")
	g2 := store.ForGroup("g2")

	// Step 1: g2 writes an entry in seg 1; g1 writes entry + snapshot at idx 10.
	if err := g2.Save(makeCompactTestHS(1, 1, 5), nil, []*raftpb.Entry{
		makeCompactTestEntry(1, 5, []byte("g2-entry-5")),
	}); err != nil {
		_ = store.Close()
		t.Fatalf("g2.Save in seg 1: %v", err)
	}
	if err := g1.Save(makeCompactTestHS(1, 1, 10), nil, []*raftpb.Entry{
		makeCompactTestEntry(1, 10, []byte("g1-entry-10")),
	}); err != nil {
		_ = store.Close()
		t.Fatalf("g1.Save in seg 1: %v", err)
	}
	if err := g1.SaveCompactSnapshot(makeCompactTestHS(1, 1, 10), makeCompactTestSnap(1, 10, []byte("g1-snap-10"))); err != nil {
		_ = store.Close()
		t.Fatalf("g1.SaveCompactSnapshot in seg 1: %v", err)
	}

	// Step 2: g1.Compact(10) rotates to seg 2 and leaves g1's checkpoint valid.
	if err := g1.Compact(10); err != nil {
		_ = store.Close()
		t.Fatalf("g1.Compact(10) initial: %v", err)
	}

	// Step 3: g2 raises compactedUpTo to 5 in seg 2 while retaining frameLoc in seg 1.
	if err := g2.SaveCompactSnapshot(makeCompactTestHS(1, 1, 5), makeCompactTestSnap(1, 5, []byte("g2-snap-5"))); err != nil {
		_ = store.Close()
		t.Fatalf("g2.SaveCompactSnapshot in seg 2: %v", err)
	}

	// Step 4: rotateLocked() fails Close() on seg 2, leaving activeFile == nil.
	injected := errors.New("injected seg2 rotate close error")
	store.mu.Lock()
	prevSeq := store.lastSeq
	segCountBefore := len(store.segments)
	g1Valid := store.groups["g1"].lastCheckpointValid
	g2FirstSeq := store.groups["g2"].frameLocs[0].segSeq
	g2Compacted := store.groups["g2"].compactedUpTo
	wrapped := &failFirstCloseFile{
		File:     store.activeFile,
		closeErr: injected,
	}
	store.activeFile = wrapped
	rotErr := store.rotateLocked()
	activeAfter := store.activeFile
	sizeAfter := store.activeSize
	unsyncedAfter := store.unsynced
	store.mu.Unlock()

	if !errors.Is(rotErr, injected) {
		_ = store.Close()
		t.Fatalf("rotateLocked err = %v, want wrapped %v", rotErr, injected)
	}
	if activeAfter != nil || sizeAfter != 0 || unsyncedAfter {
		_ = store.Close()
		t.Fatalf("state after failed rotateLocked close: activeFile=%v activeSize=%d unsynced=%v, want nil/0/false", activeAfter, sizeAfter, unsyncedAfter)
	}
	if segCountBefore < 2 || !g1Valid || g2FirstSeq != 1 || g2Compacted != 5 {
		_ = store.Close()
		t.Fatalf("precondition mismatch: segs=%d g1Valid=%v g2FirstSeq=%d g2Compacted=%d", segCountBefore, g1Valid, g2FirstSeq, g2Compacted)
	}

	// Step 5: g1.Compact(10) hits alreadyCheckpointed==true with len(carries)>0.
	if err := g1.Compact(10); err != nil {
		_ = store.Close()
		t.Fatalf("g1.Compact(10) carry-forward after failed rotate: %v", err)
	}

	store.mu.Lock()
	seqAfterCompact := store.lastSeq
	g2CarrySeq := store.groups["g2"].frameLocs[0].segSeq
	store.mu.Unlock()
	if seqAfterCompact != prevSeq+1 {
		_ = store.Close()
		t.Fatalf("lastSeq after carry-forward compact = %d, want %d", seqAfterCompact, prevSeq+1)
	}
	if g2CarrySeq != seqAfterCompact {
		_ = store.Close()
		t.Fatalf("g2 carried frame segSeq = %d, want %d", g2CarrySeq, seqAfterCompact)
	}
	if got := wrapped.closeCalls.Load(); got != 1 {
		_ = store.Close()
		t.Fatalf("rotated seg2 Close() called %d times after compact, want 1", got)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}
	if got := wrapped.closeCalls.Load(); got != 1 {
		t.Fatalf("rotated seg2 Close() called %d times after store.Close, want 1", got)
	}

	reopened, err := OpenGroupWALStore(dir, opts)
	if err != nil {
		t.Fatalf("reopen OpenGroupWALStore: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	st1, err := reopened.ForGroup("g1").Load()
	if err != nil {
		t.Fatalf("reopened g1.Load: %v", err)
	}
	if st1.Snapshot == nil || st1.Snapshot.GetMetadata().GetIndex() != 10 || !bytes.Equal(st1.Snapshot.Data, []byte("g1-snap-10")) {
		t.Fatalf("reopened g1 snapshot mismatch: %+v", st1.Snapshot)
	}
	if st1.HardState == nil || st1.HardState.GetCommit() != 10 {
		t.Fatalf("reopened g1 hardstate mismatch: %+v", st1.HardState)
	}

	st2, err := reopened.ForGroup("g2").Load()
	if err != nil {
		t.Fatalf("reopened g2.Load: %v", err)
	}
	if st2.Snapshot == nil || st2.Snapshot.GetMetadata().GetIndex() != 5 || !bytes.Equal(st2.Snapshot.Data, []byte("g2-snap-5")) {
		t.Fatalf("reopened g2 snapshot mismatch: %+v", st2.Snapshot)
	}
	if st2.HardState == nil || st2.HardState.GetCommit() != 5 {
		t.Fatalf("reopened g2 hardstate mismatch: %+v", st2.HardState)
	}
}
