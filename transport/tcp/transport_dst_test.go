package tcp_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-cluster/transport/tcp"
)

func TestTCPTransport_DST_SimNetFaultsAndHeal(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 500,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		const numNodes = 3
		names := []string{"n1", "n2", "n3"}
		addrs := map[uint64]string{
			1: "n1:7400",
			2: "n2:7400",
			3: "n3:7400",
		}

		// Per-seed synchronization across the 3 simulated hosts.
		var (
			started      atomic.Int32
			sendDone     atomic.Int32
			allDone      atomic.Int32
			healed       atomic.Bool
			probeGot     [numNodes + 1][numNodes + 1]atomic.Bool
			corruptFound atomic.Bool
		)

		for idx, name := range names {
			nodeID := uint64(idx + 1)
			hostName := name

			h.Host(hostName, func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)

				initPeers := make(map[uint64]string, numNodes-1)
				for rid := uint64(1); rid <= numNodes; rid++ {
					if rid != nodeID {
						initPeers[rid] = addrs[rid]
					}
				}
				tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
					ListenAddr:       addrs[nodeID],
					Peers:            initPeers,
					DialTimeout:      150 * time.Millisecond,
					WriteTimeout:     150 * time.Millisecond,
					HandshakeTimeout: 150 * time.Millisecond,
					ReadTimeout:      2 * time.Second,
					SendQueueSize:    32,
					World:            w,
				})
				if err != nil {
					h.Failf("%s: NewTCPTransport: %v", hostName, err)
					return
				}
				defer func() {
					_ = tr.Close()
					if st := tr.Stats(); st.DecodeErrors != 0 {
						corruptFound.Store(true)
						h.Failf("%s: observed %d corrupt/decode errors", hostName, st.DecodeErrors)
					}
				}()

				scoped := tr.ScopedTransport("p1/e1")
				scoped.Register(nodeID, func(_ context.Context, msg *raftpb.Message) error {
					if msg.GetTo() != nodeID {
						corruptFound.Store(true)
						h.Failf("%s: delivered msg.To=%d != %d", hostName, msg.GetTo(), nodeID)
						return nil
					}
					if msg.GetFrom() < 1 || msg.GetFrom() > numNodes {
						corruptFound.Store(true)
						h.Failf("%s: invalid msg.From=%d", hostName, msg.GetFrom())
						return nil
					}
					wantCtx := fmt.Sprintf("f%d-t%d-i%d", msg.GetFrom(), msg.GetTo(), msg.GetIndex())
					if string(msg.Context) != wantCtx {
						corruptFound.Store(true)
						h.Failf("%s: corrupt payload got %q want %q", hostName, string(msg.Context), wantCtx)
						return nil
					}
					if msg.GetTerm() == 999 {
						probeGot[msg.GetFrom()][nodeID].Store(true)
					}
					return nil
				})

				// Register remote peers in deterministic ID order.
				for rid := uint64(1); rid <= numNodes; rid++ {
					if rid != nodeID {
						tr.AddScopedPeer("p1/e1", rid, addrs[rid])
					}
				}

				started.Add(1)
				for started.Load() < numNodes {
					w.Sleep(2 * time.Millisecond)
				}

				// Chaos phase: concurrent sends + occasional peer reconnect storm.
				for round := uint64(1); round <= 10; round++ {
					for rid := uint64(1); rid <= numNodes; rid++ {
						if rid == nodeID {
							continue
						}
						_ = scoped.Send(ctx, &raftpb.Message{
							Type:    raftpb.MsgHeartbeat.Enum(),
							From:    proto.Uint64(nodeID),
							To:      proto.Uint64(rid),
							Term:    proto.Uint64(1),
							Index:   proto.Uint64(round),
							Context: []byte(fmt.Sprintf("f%d-t%d-i%d", nodeID, rid, round)),
						})
					}
					// Randomly churn one peer route to exercise reconnect/close races.
					if nodeID == 1 && round == 5 && w.Rand().IntN(2) == 0 {
						target := uint64(2 + w.Rand().IntN(2))
						tr.RemoveScopedPeer("p1/e1", target)
						tr.AddScopedPeer("p1/e1", target, addrs[target])
					}
					// Randomly inject a transient partition from node 1.
					if nodeID == 1 && round == 3 && w.Rand().IntN(2) == 0 {
						h.Partition([]string{"n1"}, []string{"n2", "n3"})
					}
					w.Sleep(time.Duration(10+w.Rand().IntN(20)) * time.Millisecond)
				}

				sendDone.Add(1)
				for sendDone.Load() < numNodes {
					w.Sleep(5 * time.Millisecond)
				}

				// Heal network and verify every directed pair delivers a fresh probe frame.
				if nodeID == 1 {
					h.Heal()
					healed.Store(true)
				}
				for !healed.Load() {
					w.Sleep(5 * time.Millisecond)
				}

				// Re-send probes until all peers acknowledge (bounded retries).
				for attempt := uint64(1); attempt <= 40; attempt++ {
					allGot := true
					for rid := uint64(1); rid <= numNodes; rid++ {
						if rid == nodeID {
							continue
						}
						if !probeGot[nodeID][rid].Load() {
							allGot = false
							_ = scoped.Send(ctx, &raftpb.Message{
								Type:    raftpb.MsgHeartbeat.Enum(),
								From:    proto.Uint64(nodeID),
								To:      proto.Uint64(rid),
								Term:    proto.Uint64(999),
								Index:   proto.Uint64(attempt),
								Context: []byte(fmt.Sprintf("f%d-t%d-i%d", nodeID, rid, attempt)),
							})
						}
					}
					if allGot {
						break
					}
					w.Sleep(25 * time.Millisecond)
				}

				for rid := uint64(1); rid <= numNodes; rid++ {
					if rid != nodeID && !probeGot[nodeID][rid].Load() {
						st := tr.Stats()
						h.Failf("%s: probe from %d -> %d never delivered after heal (stats=%+v)", hostName, nodeID, rid, st)
					}
				}

				// Keep all listeners alive until every host finishes post-heal verification.
				allDone.Add(1)
				for allDone.Load() < numNodes {
					w.Sleep(5 * time.Millisecond)
				}
			})
		}

		h.Final("no_corrupt_frames", func(*dst.World) error {
			if corruptFound.Load() {
				return fmt.Errorf("corrupt frame detected")
			}
			return nil
		})
	})
}

func TestEmptyTLSConfigRejected(t *testing.T) {
	if _, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr: "127.0.0.1:0",
		TLSConfig:  &tls.Config{},
	}); err == nil {
		t.Fatalf("expected NewTCPTransport to reject empty tls.Config")
	}
	if _, err := tcp.NewP2PSnapshotServer(tcp.P2PSnapshotServerConfig{
		ListenAddr: "127.0.0.1:0",
		Backend:    objstore.NewMemoryBackend(),
		TLSConfig:  &tls.Config{},
	}); err == nil {
		t.Fatalf("expected NewP2PSnapshotServer to reject empty tls.Config")
	}
}

func TestP2PSnapshotServerRejectsSimulatedWorld(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 1}, func(h *dsttest.Harness) {
		h.Host("srv", func(w *dst.World) {
			if _, err := tcp.NewP2PSnapshotServer(tcp.P2PSnapshotServerConfig{
				ListenAddr: "srv:0",
				Backend:    objstore.NewMemoryBackend(),
				World:      w,
			}); err == nil {
				h.Failf("expected NewP2PSnapshotServer to reject simulated dst.World")
			}
		})
	})
}

func TestTCPTransport_DST_ConcurrentClose(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 20}, func(h *dsttest.Harness) {
		h.Host("node", func(w *dst.World) {
			tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
				ListenAddr: "node:7401",
				World:      w,
			})
			if err != nil {
				h.Failf("NewTCPTransport: %v", err)
				return
			}
			done := dst.MakeChan[struct{}](w, 2)
			for i := 0; i < 2; i++ {
				w.Go(func() {
					defer done.Send(struct{}{})
					_ = tr.Close()
				})
			}
			done.Recv()
			done.Recv()
		})
	})
}

func TestTCPTransport_DST_RejectsTLS(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 1}, func(h *dsttest.Harness) {
		h.Host("node", func(w *dst.World) {
			if _, err := tcp.NewTCPTransport(tcp.TCPConfig{
				ListenAddr: "node:7402",
				TLSConfig:  &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return nil, nil }},
				World:      w,
			}); err == nil {
				h.Failf("expected NewTCPTransport to reject server TLSConfig in simulated World")
			}
			if _, err := tcp.NewTCPTransport(tcp.TCPConfig{
				ListenAddr:      "node:7403",
				ClientTLSConfig: &tls.Config{},
				World:           w,
			}); err == nil {
				h.Failf("expected NewTCPTransport to reject ClientTLSConfig in simulated World")
			}
		})
	})
}
