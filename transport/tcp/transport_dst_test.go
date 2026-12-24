package tcp_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/transport/tcp"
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

func mustGenerateEd25519MTLS(t *testing.T, dnsNames []string) (*x509.CertPool, map[string]tls.Certificate) {
	t.Helper()
	notBefore := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	notAfter := time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC)

	caPub, caPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "treedb-dst-test-ca"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caPub, caPriv)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)

	certs := make(map[string]tls.Certificate, len(dnsNames))
	for i, name := range dnsNames {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatalf("generate peer key %q: %v", name, err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i + 2)),
			Subject:      pkix.Name{CommonName: name},
			DNSNames:     []string{name},
			NotBefore:    notBefore,
			NotAfter:     notAfter,
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, pub, caPriv)
		if err != nil {
			t.Fatalf("create peer cert %q: %v", name, err)
		}
		leaf, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatalf("parse peer cert %q: %v", name, err)
		}
		certs[name] = tls.Certificate{
			Certificate: [][]byte{der},
			PrivateKey:  priv,
			Leaf:        leaf,
		}
	}
	return pool, certs
}

func TestTCPTransport_DST_SimulatedTLS(t *testing.T) {
	names := []string{"n1", "n2"}
	caPool, certs := mustGenerateEd25519MTLS(t, names)

	opts := dsttest.Options{
		Seeds:             100,
		DeterminismChecks: 20,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		addrs := map[uint64]string{
			1: "n1:7402",
			2: "n2:7402",
		}
		const muteAddr = "mute:7499"

		var (
			started        atomic.Int32
			allDone        atomic.Int32
			muteReady      atomic.Bool
			gotFrom1       atomic.Bool
			gotFrom2       atomic.Bool
			authCalls      atomic.Int64
			getConfigCalls atomic.Int64
			muteDialed     atomic.Bool
		)

		// Accepting-but-mute peer: completes TCP accept and stalls without
		// sending a TLS ServerHello so dialPeer hits DialTimeout and exercises
		// dst.AfterDone's tc.NetConn().Close().
		h.Host("mute", func(w *dst.World) {
			ln, err := w.Net().Listen("tcp", muteAddr)
			if err != nil {
				h.Failf("mute listen: %v", err)
				return
			}
			muteReady.Store(true)

			accepted := dst.MakeChan[net.Conn](w, 16)
			var acceptWG dst.WaitGroup
			acceptWG.Add(1)
			w.Go(func() {
				defer acceptWG.Done()
				for {
					c, err := ln.Accept()
					if err != nil {
						return
					}
					if !accepted.TrySend(c) {
						_ = c.Close()
					}
				}
			})

			for allDone.Load() < 2 {
				w.Sleep(5 * time.Millisecond)
			}
			_ = ln.Close()
			acceptWG.Wait()
			for {
				c, _, ok := accepted.TryRecv()
				if !ok {
					break
				}
				_ = c.Close()
			}
		})

		for idx, name := range names {
			nodeID := uint64(idx + 1)
			peerID := uint64(2 - idx)
			hostName := name
			peerName := names[peerID-1]
			cert := certs[hostName]

			h.Host(hostName, func(w *dst.World) {
				ctx := dst.WithWorld(context.Background(), w)

				srvTLS := &tls.Config{
					Certificates: []tls.Certificate{cert},
					ClientCAs:    caPool,
					ClientAuth:   tls.RequireAndVerifyClientCert,
					MinVersion:   tls.VersionTLS13,
				}
				if nodeID == 2 {
					dynamicCfg := srvTLS
					srvTLS = &tls.Config{
						GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
							getConfigCalls.Add(1)
							// Intentionally return a config with Time == nil to verify
							// NewTCPTransport wraps GetConfigForClient and injects world.Now.
							return dynamicCfg, nil
						},
					}
				}
				cliTLS := &tls.Config{
					Certificates: []tls.Certificate{cert},
					RootCAs:      caPool,
					ServerName:   peerName,
					MinVersion:   tls.VersionTLS13,
				}

				tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
					ListenAddr:       addrs[nodeID],
					TLSConfig:        srvTLS,
					ClientTLSConfig:  cliTLS,
					DialTimeout:      120 * time.Millisecond,
					WriteTimeout:     120 * time.Millisecond,
					HandshakeTimeout: 120 * time.Millisecond,
					ReadTimeout:      2 * time.Second,
					SendQueueSize:    16,
					World:            w,
					PeerAuthorizer: func(state *tls.ConnectionState, groupKey string, msg *raftpb.Message) error {
						if state == nil || !state.HandshakeComplete {
							return fmt.Errorf("missing completed TLS state for group %q", groupKey)
						}
						if len(state.PeerCertificates) == 0 {
							return fmt.Errorf("missing client certificate for group %q", groupKey)
						}
						authCalls.Add(1)
						return nil
					},
				})
				if err != nil {
					h.Failf("%s: NewTCPTransport: %v", hostName, err)
					return
				}
				defer func() {
					_ = tr.Close()
					if st := tr.Stats(); st.DecodeErrors != 0 {
						h.Failf("%s: observed %d decode errors", hostName, st.DecodeErrors)
					}
				}()

				scoped := tr.ScopedTransport("tls/e1")
				scoped.Register(nodeID, func(_ context.Context, msg *raftpb.Message) error {
					want := fmt.Sprintf("tls-%d->%d", msg.GetFrom(), nodeID)
					if string(msg.Context) != want {
						h.Failf("%s: unexpected payload %q want %q", hostName, string(msg.Context), want)
						return nil
					}
					if msg.GetFrom() == 1 && nodeID == 2 {
						gotFrom1.Store(true)
					} else if msg.GetFrom() == 2 && nodeID == 1 {
						gotFrom2.Store(true)
					}
					return nil
				})
				tr.AddScopedPeer("tls/e1", peerID, addrs[peerID])

				started.Add(1)
				for started.Load() < 2 || !muteReady.Load() {
					w.Sleep(2 * time.Millisecond)
				}

				for attempt := uint64(1); attempt <= 40; attempt++ {
					done := (nodeID == 1 && gotFrom2.Load() && gotFrom1.Load()) ||
						(nodeID == 2 && gotFrom1.Load() && gotFrom2.Load())
					if done {
						break
					}
					_ = scoped.Send(ctx, &raftpb.Message{
						Type:    raftpb.MsgHeartbeat.Enum(),
						From:    proto.Uint64(nodeID),
						To:      proto.Uint64(peerID),
						Term:    proto.Uint64(1),
						Index:   proto.Uint64(attempt),
						Context: []byte(fmt.Sprintf("tls-%d->%d", nodeID, peerID)),
					})
					w.Sleep(25 * time.Millisecond)
				}

				if nodeID == 1 {
					// Exercise mid-handshake cancellation against the mute peer.
					muteTr, err := tcp.NewTCPTransport(tcp.TCPConfig{
						ListenAddr: "n1:7498",
						ClientTLSConfig: &tls.Config{
							Certificates: []tls.Certificate{cert},
							RootCAs:      caPool,
							ServerName:   "mute",
							MinVersion:   tls.VersionTLS13,
						},
						DialTimeout:      60 * time.Millisecond,
						HandshakeTimeout: 60 * time.Millisecond,
						SendQueueSize:    4,
						World:            w,
					})
					if err != nil {
						h.Failf("n1 mute dialer NewTCPTransport: %v", err)
					} else {
						muteTr.AddScopedPeer("tls/mute", 99, muteAddr)
						_ = muteTr.ScopedTransport("tls/mute").Send(ctx, &raftpb.Message{
							Type: raftpb.MsgHeartbeat.Enum(),
							From: proto.Uint64(1),
							To:   proto.Uint64(99),
							Term: proto.Uint64(1),
						})
						w.Sleep(150 * time.Millisecond)
						st := muteTr.Stats()
						_ = muteTr.Close()
						if st.Reconnects == 0 && st.Dropped == 0 {
							h.Failf("n1 mute dialer expected timeout reconnect/drop, got stats=%+v", st)
						}
						muteDialed.Store(true)
					}
				}

				allDone.Add(1)
				for allDone.Load() < 2 {
					w.Sleep(5 * time.Millisecond)
				}
			})
		}

		h.Final("mtls_delivered_and_authorized", func(*dst.World) error {
			if !gotFrom1.Load() || !gotFrom2.Load() {
				return fmt.Errorf("missing bidirectional mTLS delivery: gotFrom1=%v gotFrom2=%v", gotFrom1.Load(), gotFrom2.Load())
			}
			if authCalls.Load() < 2 {
				return fmt.Errorf("expected at least 2 authorized mTLS messages, got %d", authCalls.Load())
			}
			if getConfigCalls.Load() == 0 {
				return fmt.Errorf("expected GetConfigForClient callback to be invoked on node 2")
			}
			if !muteDialed.Load() {
				return fmt.Errorf("expected mute peer mid-handshake timeout check to run")
			}
			return nil
		})
	})
}
