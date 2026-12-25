package hlc

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

type skewedWorldClockSource struct {
	world           *dst.World
	baseEpochNano   int64
	offsetNano      atomic.Int64
	uncertaintyNano int64
}

func (s *skewedWorldClockSource) NowUnixNano() (int64, int64, bool) {
	return s.baseEpochNano + s.world.Now().UnixNano() + s.offsetNano.Load(), s.uncertaintyNano, true
}

func TestDST_HLC_SimulatedSkewAndUncertaintyBounds(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 100,
	}
	baseEpoch := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC).UnixNano()

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		markCausalHop := h.Sometimes("causal_hop_advanced")
		markRunawayFenced := h.Sometimes("runaway_node_self_fenced")

		h.Host("hlc-cluster", func(w *dst.World) {
			const (
				nodeCount = 5
				maxOffset = 250 * time.Millisecond
			)
			rng := w.Rand()

			type simNode struct {
				id     string
				src    *skewedWorldClockSource
				clk    *Clock
				mon    *OffsetMonitor
				fenced atomic.Bool
			}

			nodes := make([]*simNode, nodeCount)
			for i := 0; i < nodeCount; i++ {
				// Nodes 0..4 start with bounded NTP skew within [-100ms, +100ms] so pairwise
				// skew stays <= 200ms (< 250ms MaxOffset). Node 4 runs away to +600ms in Phase 2.
				offMs := int64(rng.IntN(201) - 100)
				src := &skewedWorldClockSource{
					world:           w,
					baseEpochNano:   baseEpoch,
					uncertaintyNano: int64(maxOffset),
				}
				src.offsetNano.Store(offMs * int64(time.Millisecond))

				clk, err := NewClock(Config{
					Source:    src,
					MaxOffset: maxOffset,
				})
				if err != nil {
					h.Failf("NewClock node %d: %v", i, err)
					return
				}
				sn := &simNode{
					id:  fmt.Sprintf("node-%d", i),
					src: src,
					clk: clk,
				}
				sn.mon = NewOffsetMonitor(OffsetMonitorConfig{
					MaxOffset: maxOffset,
					OnSelfFence: func(time.Duration) {
						sn.fenced.Store(true)
					},
				})
				nodes[i] = sn
			}

			// Phase 1: 40 random causal message hops among bounded nodes must preserve
			// strict send -> recv causal ordering with 0 self-fences and 0 skew rejections.
			for step := 0; step < 40; step++ {
				w.Sleep(time.Duration(rng.IntN(15)+1) * time.Millisecond)
				senderIdx := rng.IntN(nodeCount)
				receiverIdx := (senderIdx + 1 + rng.IntN(nodeCount-1)) % nodeCount
				sender := nodes[senderIdx]
				receiver := nodes[receiverIdx]

				sentTS := sender.clk.Now()
				recvTS, err := receiver.clk.Update(sentTS)
				if err != nil {
					h.Failf("step %d: unexpected skew error between bounded nodes: %v", step, err)
					return
				}
				if !sentTS.Less(recvTS) {
					h.Failf("step %d: causal inversion sent=%v recv=%v", step, sentTS, recvTS)
					return
				}
				markCausalHop()

				// Exchange pairwise heartbeat offset sample.
				now := time.Unix(0, baseEpoch+w.Now().UnixNano())
				trueSkew := time.Duration(receiver.src.offsetNano.Load() - sender.src.offsetNano.Load())
				receiver.mon.RecordPeerSample(sender.id, trueSkew, 2*time.Millisecond, now)
				if err := receiver.mon.CheckHealthy(now); err != nil {
					h.Failf("step %d: healthy node %s unexpectedly fenced: %v", step, receiver.id, err)
					return
				}
			}

			// Phase 2: Inject a +600ms runaway clock on node-4.
			// Healthy nodes 0..3 must reject node-4's future timestamp with ErrClockSkewExceeded
			// and remain unfenced; node-4 must self-fence when majority peers report its drift.
			runaway := nodes[4]
			runaway.src.offsetNano.Store(int64(600 * time.Millisecond))
			w.Sleep(5 * time.Millisecond)

			runawayTS := runaway.clk.Now()
			now := time.Unix(0, baseEpoch+w.Now().UnixNano())
			for i := 0; i < 4; i++ {
				healthy := nodes[i]
				if _, err := healthy.clk.Update(runawayTS); !errors.Is(err, ErrClockSkewExceeded) {
					h.Failf("healthy node %s accepted runaway timestamp %v (err=%v)", healthy.id, runawayTS, err)
					return
				}
				// Healthy peer refreshes samples from 3 healthy peers + 1 runaway peer.
				for j := 0; j < 4; j++ {
					if j == i {
						continue
					}
					peer := nodes[j]
					healthy.mon.RecordPeerSample(peer.id, time.Duration(healthy.src.offsetNano.Load()-peer.src.offsetNano.Load()), 2*time.Millisecond, now)
				}
				healthy.mon.RecordPeerSample(runaway.id, time.Duration(healthy.src.offsetNano.Load()-runaway.src.offsetNano.Load()), 2*time.Millisecond, now)
				if err := healthy.mon.CheckHealthy(now); err != nil {
					h.Failf("healthy node %s fenced due to single runaway peer: %v", healthy.id, err)
					return
				}
				// Runaway node sees all 4 healthy peers report it is ~600ms ahead.
				runaway.mon.RecordPeerSample(healthy.id, time.Duration(runaway.src.offsetNano.Load()-healthy.src.offsetNano.Load()), 2*time.Millisecond, now)
			}

			if err := runaway.mon.CheckHealthy(now); !errors.Is(err, ErrSelfFenced) {
				h.Failf("expected runaway node-4 to self-fence, got %v", err)
				return
			}
			if !runaway.fenced.Load() {
				h.Failf("OnSelfFence callback was not invoked on runaway node-4")
				return
			}
			markRunawayFenced()
			for i := 0; i < 4; i++ {
				if nodes[i].fenced.Load() {
					h.Failf("healthy node %s falsely self-fenced", nodes[i].id)
					return
				}
			}
		})
	})
}
