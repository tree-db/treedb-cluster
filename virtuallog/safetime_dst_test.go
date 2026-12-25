package virtuallog_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestDST_SafeTime_NeverViolatesStalenessAcrossLeaderChanges(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 50}, func(h *dsttest.Harness) {
		markLocalSafeRead := h.Sometimes("local_safetime_read_served")
		markLeaderChanged := h.Sometimes("leader_changed_safetime_monotonic")
		markPartitionFault := h.Sometimes("partition_or_reorder_fault_injected")

		h.Host("safetime-cluster", func(w *dst.World) {
			ctx, cancel := dst.WithTimeout(w, context.Background(), 40*time.Second)
			defer cancel()

			rng := w.Rand()
			tr := safekeeper.NewWorldTransport(w, h.Seed(), 2*time.Millisecond)
			// Start 3 DISTINCT single-node Loglets sharing ONLY tr so SafeTime
			// flows exclusively via Raft MsgHeartbeat/MsgHeartbeatResp probes.
			// Start nodes 3, 2, then 1 so node 1's immediate bootstrap campaign
			// deterministically reaches registered peers before any randomized
			// election timeout fires.
			nodes := make([]*safekeeper.Loglet, 3)
			for _, id := range []uint64{3, 2, 1} {
				sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
					PartitionID:         "p-dst-st",
					Epoch:               1,
					NodeIDs:             []uint64{1, 2, 3},
					LocalNodeID:         id,
					WorkerCount:         1,
					TickInterval:        10 * time.Millisecond,
					ElectionTick:        10,
					HeartbeatTick:       1,
					QuiesceIdleTicks:    -1,
					Transport:           tr,
					SafeTimeCloseWindow: 30 * time.Millisecond,
					World:               w,
				})
				if err != nil {
					h.Failf("NewClusterLoglet node %d: %v", id, err)
					return
				}
				nodes[id-1] = sk
				defer func(l *safekeeper.Loglet) { _ = l.Close() }(sk)
			}

			leaderID, err := nodes[0].WaitLeader(ctx)
			if err != nil {
				h.Failf("WaitLeader: %v", err)
				return
			}
			followerID := (leaderID % 3) + 1

			primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID:            "p-dst-st",
				OwnerID:                "primary",
				DBDir:                  filepath.Join(t.TempDir(), fmt.Sprintf("p-%d", rng.Uint64())),
				Loglet:                 nodes[leaderID-1],
				ApplyFunc:              safeTimeKVApply,
				DefaultDBProfile:       treedb.ProfileNoWALFast,
				AllowNoSnapshotBackend: true,
				World:                  w,
			})
			if err != nil {
				h.Failf("OpenPartitionHost: %v", err)
				return
			}
			defer func() { _ = primary.CloseLocalOnly() }()

			follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
				PartitionID:            "p-dst-st",
				OwnerID:                "follower",
				DBDir:                  filepath.Join(t.TempDir(), fmt.Sprintf("f-%d", rng.Uint64())),
				Loglet:                 nodes[followerID-1],
				ApplyFunc:              safeTimeKVApply,
				DefaultDBProfile:       treedb.ProfileNoWALFast,
				AllowNoSnapshotBackend: true,
				World:                  w,
			}, virtuallog.ReplicaOptions{
				PollInterval:     10 * time.Millisecond,
				AutoStartTailing: true,
			})
			if err != nil {
				h.Failf("OpenReplicaHost: %v", err)
				return
			}
			defer func() { _ = follower.CloseLocalOnly() }()

			type commitRecord struct {
				val          int
				commitTimeNs int64
			}
			var history []commitRecord
			var lastObservedVal int
			var lastSafeTime int64

			const maxStaleness = 250 * time.Millisecond

			for step := 1; step <= 14; step++ {
				if _, err := primary.Propose(ctx, fmt.Sprintf("step-%d", step), encodeSafeTimeKV("counter", strconv.Itoa(step)), nil); err != nil {
					h.Failf("Propose step %d: %v", step, err)
					return
				}
				commitNow := w.Now().UnixNano()
				history = append(history, commitRecord{val: step, commitTimeNs: commitNow})

				// Inject seeded message reordering / follower isolation.
				if step == 4 || step == 10 {
					markPartitionFault()
					if rng.IntN(2) == 0 {
						tr.SetReorder(true)
						w.Sleep(25 * time.Millisecond)
						tr.SetReorder(false)
					} else {
						tr.Isolate(followerID)
						w.Sleep(40 * time.Millisecond)
						// Read while isolated MUST either satisfy bounded staleness
						// strictly within SafeTime or fail closed — NEVER return stale data!
						isoStartNs := w.Now().UnixNano()
						var isoVal int
						isoCtx, isoCancel := dst.WithTimeout(w, ctx, 60*time.Millisecond)
						isoErr := follower.Read(isoCtx, virtuallog.ReadOptions{
							Consistency:  virtuallog.ReadBoundedStaleness,
							MaxStaleness: maxStaleness,
						}, func(db *treedb.DB) error {
							raw, gerr := db.Get([]byte("counter"))
							if gerr != nil || len(raw) == 0 {
								return gerr
							}
							v, perr := strconv.Atoi(string(raw))
							if perr != nil {
								return perr
							}
							isoVal = v
							return nil
						})
						isoCancel()
						if isoErr == nil {
							cutoff := isoStartNs - int64(maxStaleness)
							minReq := 0
							for _, rec := range history {
								if rec.commitTimeNs <= cutoff && rec.val > minReq {
									minReq = rec.val
								}
							}
							if isoVal < minReq {
								h.Failf("isolated step %d: bounded staleness violated! got %d < %d", step, isoVal, minReq)
								return
							}
						}
						tr.Heal()
					}
				}

				// Advance simulated time so closed timestamps tick forward via
				// background tailing + MsgHeartbeat (NO manual SyncOnce before Read!).
				w.Sleep(time.Duration(25+rng.IntN(25)) * time.Millisecond)

				// Inject a real TransferLeader mid-run to prove SafeTime remains
				// monotonic and never violates bounded staleness across terms.
				if step == 7 {
					curLead := nodes[leaderID-1].LeaderID()
					if curLead == 0 {
						curLead = leaderID
					}
					nextLead := (curLead % 3) + 1
					tctx, tcancel := dst.WithTimeout(w, ctx, 2*time.Second)
					terr := nodes[curLead-1].TransferLeader(tctx, nextLead)
					tcancel()
					if terr == nil {
						markLeaderChanged()
					}
					w.Sleep(50 * time.Millisecond)
				}

				curST := follower.SafeTimeUnixNano()
				if curST < lastSafeTime {
					h.Failf("step %d: SafeTime regressed: %d < %d", step, curST, lastSafeTime)
					return
				}
				lastSafeTime = curST

				readStartNs := w.Now().UnixNano()
				var readVal int
				rerr := follower.Read(ctx, virtuallog.ReadOptions{
					Consistency:  virtuallog.ReadBoundedStaleness,
					MaxStaleness: maxStaleness,
				}, func(db *treedb.DB) error {
					raw, gerr := db.Get([]byte("counter"))
					if gerr != nil || len(raw) == 0 {
						return gerr
					}
					v, perr := strconv.Atoi(string(raw))
					if perr != nil {
						return perr
					}
					readVal = v
					return nil
				})
				if rerr != nil {
					h.Failf("step %d: ReadBoundedStaleness failed: %v", step, rerr)
					return
				}
				if readVal < lastObservedVal {
					h.Failf("step %d: non-monotonic follower read: %d < %d", step, readVal, lastObservedVal)
					return
				}
				lastObservedVal = readVal
				if curST > 0 && curST >= readStartNs-int64(maxStaleness) {
					markLocalSafeRead()
				}

				// Bounded-staleness linearizability invariant: EVERY write that
				// completed strictly before (readStartNs - maxStaleness) MUST be
				// visible in readVal!
				cutoff := readStartNs - int64(maxStaleness)
				minRequiredVal := 0
				for _, rec := range history {
					if rec.commitTimeNs <= cutoff && rec.val > minRequiredVal {
						minRequiredVal = rec.val
					}
				}
				if readVal < minRequiredVal {
					h.Failf("step %d: bounded staleness violated! got counter=%d, want >= %d (readStart=%d cutoff=%d safeTime=%d)",
						step, readVal, minRequiredVal, readStartNs, cutoff, curST)
					return
				}
			}
		})
	})
}
