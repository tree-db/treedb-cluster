package tcp_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
)

type testRangeProvider struct {
	mu      sync.RWMutex
	db      *treedb.DB
	entries map[string]*testHostedRange
}

type testHostedRange struct {
	partID  string
	bounds  replication.RangeBounds
	applier *replication.StateApplier
	epoch   atomic.Uint64
}

func (p *testRangeProvider) RangeSnapshotMeta(partitionID string) (tcp.RangeSnapshotMeta, error) {
	p.mu.RLock()
	r, ok := p.entries[partitionID]
	p.mu.RUnlock()
	if !ok {
		return tcp.RangeSnapshotMeta{}, tcp.ErrRangeNotFound
	}
	wm, err := r.applier.AppliedWatermark(partitionID)
	if err != nil {
		return tcp.RangeSnapshotMeta{}, err
	}
	return tcp.RangeSnapshotMeta{
		PartitionID: partitionID,
		Bounds:      r.bounds.Clone(),
		RangeEpoch:  r.epoch.Load(),
		Watermark:   wm,
	}, nil
}

func (p *testRangeProvider) ExportRangeSnapshot(ctx context.Context, partitionID string, w io.Writer) (replication.RangeSnapshotStats, error) {
	p.mu.RLock()
	r, ok := p.entries[partitionID]
	p.mu.RUnlock()
	if !ok {
		return replication.RangeSnapshotStats{}, tcp.ErrRangeNotFound
	}
	wm, err := r.applier.AppliedWatermark(partitionID)
	if err != nil {
		return replication.RangeSnapshotStats{}, err
	}
	return replication.ExportRangeSnapshotCutStream(ctx, p.db, w, wm, replication.RangeSnapshotCutOptions{
		Bounds:                  r.bounds.Clone(),
		UseSystemRangeNamespace: true,
		Applier:                 r.applier,
	})
}

func seedTestSharedRangeDB(t *testing.T, dir string, r1Bounds, r2Bounds replication.RangeBounds, r1Keys, r2Keys int, valSize int) (*treedb.DB, *testHostedRange, *testHostedRange) {
	t.Helper()
	ctx := context.Background()
	db, err := treedb.Open(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("treedb.Open(%s): %v", dir, err)
	}
	b1 := r1Bounds.Clone()
	ap1, err := replication.NewStateApplier(db, replication.Options{
		UseSystemRangeNamespace: true,
		Bounds:                  &b1,
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("NewStateApplier r1: %v", err)
	}
	b2 := r2Bounds.Clone()
	ap2, err := replication.NewStateApplier(db, replication.Options{
		UseSystemRangeNamespace: true,
		Bounds:                  &b2,
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("NewStateApplier r2: %v", err)
	}

	valPad := bytes.Repeat([]byte("V"), valSize)
	for i := 1; i <= r1Keys; i++ {
		k := fmt.Sprintf("k00/item-%05d", i)
		v := append([]byte(fmt.Sprintf("r1-%05d:", i)), valPad...)
		_, err := ap1.Apply(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "range-1", Epoch: 1, Term: 1, Index: uint64(i)},
			IdempotencyKey: fmt.Sprintf("r1-%d", i),
			Payload:        v,
		}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			return nil, batch.Set([]byte(k), env.Payload)
		})
		if err != nil {
			_ = db.Close()
			t.Fatalf("apply r1[%d]: %v", i, err)
		}
	}
	for i := 1; i <= r2Keys; i++ {
		k := fmt.Sprintf("k10/sib-%05d", i)
		v := fmt.Sprintf("r2-sibling-%05d", i)
		_, err := ap2.Apply(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "range-2", Epoch: 1, Term: 1, Index: uint64(i)},
			IdempotencyKey: fmt.Sprintf("r2-%d", i),
			Payload:        []byte(v),
		}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			return nil, batch.Set([]byte(k), env.Payload)
		})
		if err != nil {
			_ = db.Close()
			t.Fatalf("apply r2[%d]: %v", i, err)
		}
	}

	hr1 := &testHostedRange{partID: "range-1", bounds: r1Bounds.Clone(), applier: ap1}
	hr1.epoch.Store(5)
	hr2 := &testHostedRange{partID: "range-2", bounds: r2Bounds.Clone(), applier: ap2}
	hr2.epoch.Store(2)
	return db, hr1, hr2
}

func countRangeKeys(t *testing.T, db *treedb.DB, start, end []byte) int {
	t.Helper()
	it, err := db.Iterator(start, end)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	defer func() { _ = it.Close() }()
	n := 0
	for ; it.Valid(); it.Next() {
		n++
	}
	if err := it.Error(); err != nil {
		t.Fatalf("Iterator error: %v", err)
	}
	return n
}

func TestRangeStream_InterruptedTCPAndEpochFence(t *testing.T) {
	r1Bounds := replication.RangeBounds{StartKey: []byte("k00"), EndKey: []byte("k10")}
	r2Bounds := replication.RangeBounds{StartKey: []byte("k10"), EndKey: []byte("k20")}

	// Open real TreeDB instances outside the simulated World so go-dst-kit's
	// simnet deterministically controls the TCP sockets and framing while
	// SharedDB storage commits/rollbacks are verified against real TreeDB.
	srcDB, hr1, hr2 := seedTestSharedRangeDB(t, filepath.Join(t.TempDir(), "src-db"), r1Bounds, r2Bounds, 40, 12, 2048)
	defer func() { _ = srcDB.Close() }()

	dstDB, _, dstR2 := seedTestSharedRangeDB(t, filepath.Join(t.TempDir(), "dst-db"), r1Bounds, r2Bounds, 0, 12, 64)
	defer func() { _ = dstDB.Close() }()
	dstR1Applier, err := replication.NewStateApplier(dstDB, replication.Options{
		UseSystemRangeNamespace: true,
		Bounds:                  &r1Bounds,
	})
	if err != nil {
		t.Fatalf("dst NewStateApplier r1: %v", err)
	}

	provider := &testRangeProvider{
		db: srcDB,
		entries: map[string]*testHostedRange{
			"range-1": hr1,
			"range-2": hr2,
		},
	}

	var (
		injectResetAfterDataFrame atomic.Int32
		bumpSenderEpochAtFrame    atomic.Int32
		bumpReceiverEpochAtFrame  atomic.Int32
		receiverLocalEpoch        atomic.Uint64
		dataFramesSeen            atomic.Int32
	)

	// Deterministic simulation over go-dst-kit simnet with 2 hosts (sender & receiver).
	// Coordinate across simulated hosts strictly via atomics + w.Sleep (never raw
	// Go channels, which do not yield to go-dst-kit's deterministic scheduler).
	dsttest.Run(t, dsttest.Options{
		Seeds:             1,
		ExactTime:         true,
		DeterminismChecks: -1,
	}, func(h *dsttest.Harness) {
		markClean := h.Sometimes("clean_range_transfer_after_faults")
		const srvAddr = "sender:7450"
		var (
			srvReady atomic.Bool
			doneFlag atomic.Bool
		)

		h.Host("sender", func(w *dst.World) {
			srv, err := tcp.NewP2PRangeStreamServer(tcp.P2PRangeStreamServerConfig{
				ListenAddr: srvAddr,
				Provider:   provider,
				ChunkBytes: 4096, // small chunks so 40 * 2KiB spans ~20+ frames
				World:      w,
				BeforeFrameWrite: func(frameIdx int, frameType byte, conn net.Conn) error {
					if frameType == tcp.RangeFrameData {
						seen := dataFramesSeen.Add(1)
						if cut := injectResetAfterDataFrame.Load(); cut > 0 && seen == cut {
							_ = conn.Close()
							return io.ErrClosedPipe
						}
						if bump := bumpSenderEpochAtFrame.Load(); bump > 0 && seen == bump {
							hr1.epoch.Store(6)
						}
						if rbump := bumpReceiverEpochAtFrame.Load(); rbump > 0 && seen == rbump {
							receiverLocalEpoch.Store(7)
						}
					}
					return nil
				},
			})
			if err != nil {
				h.Failf("NewP2PRangeStreamServer: %v", err)
				srvReady.Store(true)
				return
			}
			srvReady.Store(true)
			for !doneFlag.Load() {
				w.Sleep(5 * time.Millisecond)
			}
			_ = srv.Close()
		})

		h.Host("receiver", func(w *dst.World) {
			defer doneFlag.Store(true)
			for !srvReady.Load() {
				w.Sleep(5 * time.Millisecond)
			}
			ctx := dst.WithWorld(context.Background(), w)

			client := tcp.NewP2PRangeStreamClient(tcp.P2PRangeStreamClientConfig{
				PeerAddrs: []string{srvAddr},
				World:     w,
			})

			installOpts := replication.RangeSnapshotCutOptions{
				Bounds:                  r1Bounds.Clone(),
				UseSystemRangeNamespace: true,
				Applier:                 dstR1Applier,
			}

			// 1. Mid-stream TCP reset after 3 data frames -> MUST abort atomically with ZERO partial keys!
			dataFramesSeen.Store(0)
			hr1.epoch.Store(5)
			injectResetAfterDataFrame.Store(3)
			_, err := client.FetchAndInstall(ctx, srvAddr, tcp.RangeStreamRequest{
				PartitionID: "range-1",
				StartKey:    r1Bounds.StartKey,
				EndKey:      r1Bounds.EndKey,
				RangeEpoch:  5,
			}, dstDB, installOpts, nil)
			injectResetAfterDataFrame.Store(0)
			if err == nil {
				h.Failf("expected error on mid-stream TCP reset, got nil")
				return
			}
			if n := countRangeKeys(t, dstDB, r1Bounds.StartKey, r1Bounds.EndKey); n != 0 {
				h.Failf("expected 0 partial keys in Range 1 after mid-stream TCP reset, got %d", n)
				return
			}
			if wm, werr := dstR1Applier.AppliedWatermark("range-1"); werr != nil || wm.Index != 0 {
				h.Failf("expected Range 1 watermark index 0 after aborted reset, got %+v (err=%v)", wm, werr)
				return
			}
			if n := countRangeKeys(t, dstDB, r2Bounds.StartKey, r2Bounds.EndKey); n != 12 {
				h.Failf("sibling Range 2 corrupted after Range 1 reset: got %d keys, want 12", n)
				return
			}

			// 2. Concurrent sender RangeEpoch bump mid-stream (5 -> 6) -> MUST fence with ErrRangeEpochMismatch & ZERO partial keys!
			dataFramesSeen.Store(0)
			hr1.epoch.Store(5)
			bumpSenderEpochAtFrame.Store(4)
			_, err = client.FetchAndInstall(ctx, srvAddr, tcp.RangeStreamRequest{
				PartitionID: "range-1",
				StartKey:    r1Bounds.StartKey,
				EndKey:      r1Bounds.EndKey,
				RangeEpoch:  5,
			}, dstDB, installOpts, nil)
			bumpSenderEpochAtFrame.Store(0)
			if !errors.Is(err, tcp.ErrRangeEpochMismatch) {
				h.Failf("expected ErrRangeEpochMismatch on mid-stream sender epoch bump, got %v", err)
				return
			}
			if n := countRangeKeys(t, dstDB, r1Bounds.StartKey, r1Bounds.EndKey); n != 0 {
				h.Failf("expected 0 partial keys after sender RangeEpoch fence, got %d", n)
				return
			}

			// 3. Pre-transfer RangeEpoch mismatch (client asks for 5, server is now at 6) -> immediate ErrRangeEpochMismatch!
			_, err = client.FetchAndInstall(ctx, srvAddr, tcp.RangeStreamRequest{
				PartitionID: "range-1",
				StartKey:    r1Bounds.StartKey,
				EndKey:      r1Bounds.EndKey,
				RangeEpoch:  5,
			}, dstDB, installOpts, nil)
			if !errors.Is(err, tcp.ErrRangeEpochMismatch) {
				h.Failf("expected ErrRangeEpochMismatch for stale requested epoch 5 vs 6, got %v", err)
				return
			}

			// 4. Concurrent receiver RangeEpoch bump mid-stream (6 -> 7 after 4 data
			// frames have already streamed!) -> MUST fence at EOF before commit with ZERO partial keys!
			dataFramesSeen.Store(0)
			receiverLocalEpoch.Store(6)
			bumpReceiverEpochAtFrame.Store(4)
			_, err = client.FetchAndInstall(ctx, srvAddr, tcp.RangeStreamRequest{
				PartitionID: "range-1",
				StartKey:    r1Bounds.StartKey,
				EndKey:      r1Bounds.EndKey,
				RangeEpoch:  6,
			}, dstDB, installOpts, func() uint64 {
				return receiverLocalEpoch.Load()
			})
			bumpReceiverEpochAtFrame.Store(0)
			if !errors.Is(err, tcp.ErrRangeEpochMismatch) {
				h.Failf("expected ErrRangeEpochMismatch on mid-stream receiver epoch bump, got %v", err)
				return
			}
			if gotFrames := dataFramesSeen.Load(); gotFrames < 4 {
				h.Failf("expected >= 4 data frames streamed before mid-stream receiver EOF fence, got %d", gotFrames)
				return
			}
			if n := countRangeKeys(t, dstDB, r1Bounds.StartKey, r1Bounds.EndKey); n != 0 {
				h.Failf("expected 0 partial keys after receiver RangeEpoch fence, got %d", n)
				return
			}

			// 5. Bounds mismatch -> ErrRangeBoundsMismatch!
			_, err = client.FetchAndInstall(ctx, srvAddr, tcp.RangeStreamRequest{
				PartitionID: "range-1",
				StartKey:    []byte("k00"),
				EndKey:      []byte("k09"),
				RangeEpoch:  6,
			}, dstDB, installOpts, nil)
			if !errors.Is(err, tcp.ErrRangeBoundsMismatch) {
				h.Failf("expected ErrRangeBoundsMismatch, got %v", err)
				return
			}

			// 6. Clean transfer at matching RangeEpoch=6 -> ALL 40 keys + watermark installed cleanly, sibling Range 2 untouched!
			stats, err := client.FetchAndInstall(ctx, srvAddr, tcp.RangeStreamRequest{
				PartitionID: "range-1",
				StartKey:    r1Bounds.StartKey,
				EndKey:      r1Bounds.EndKey,
				RangeEpoch:  6,
			}, dstDB, installOpts, func() uint64 { return 6 })
			if err != nil {
				h.Failf("clean FetchAndInstall: %v", err)
				return
			}
			if stats.RawKeys != 40 || stats.Watermark.Index != 40 {
				h.Failf("unexpected clean install stats: %+v", stats)
				return
			}
			if n := countRangeKeys(t, dstDB, r1Bounds.StartKey, r1Bounds.EndKey); n != 40 {
				h.Failf("Range 1 key count = %d, want 40", n)
				return
			}
			if wm, werr := dstR1Applier.AppliedWatermark("range-1"); werr != nil || wm.Index != 40 {
				h.Failf("Range 1 watermark after clean install = %+v (err=%v), want index 40", wm, werr)
				return
			}
			if wm2, werr := dstR2.applier.AppliedWatermark("range-2"); werr != nil || wm2.Index != 12 {
				h.Failf("sibling Range 2 watermark corrupted: %+v (err=%v)", wm2, werr)
				return
			}
			markClean()
		})
	})
}

func generateStreamTestPKI(t *testing.T, dir string) (caFile string, issueLeaf func(name string, role tlsconfig.Role, id string) (certFile, keyFile string)) {
	t.Helper()
	caPub, caPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	now := time.Now().Add(-time.Minute)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "range-stream-test-ca"},
		NotBefore:             now,
		NotAfter:              now.Add(24 * time.Hour),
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
	caFile = filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatalf("write CA cert: %v", err)
	}

	var serial atomic.Int64
	serial.Store(10)
	issueLeaf = func(name string, role tlsconfig.Role, id string) (string, string) {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatalf("generate leaf key: %v", err)
		}
		uri, err := url.Parse(tlsconfig.FormatRoleURI(role, id))
		if err != nil {
			t.Fatalf("parse role URI: %v", err)
		}
		leafTmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial.Add(1)),
			Subject:      pkix.Name{CommonName: name},
			NotBefore:    now,
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			DNSNames:     []string{"localhost"},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
			URIs:         []*url.URL{uri},
		}
		leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, pub, caPriv)
		if err != nil {
			t.Fatalf("create leaf cert: %v", err)
		}
		privDER, err := x509.MarshalPKCS8PrivateKey(priv)
		if err != nil {
			t.Fatalf("marshal leaf key: %v", err)
		}
		certPath := filepath.Join(dir, name+".crt")
		keyPath := filepath.Join(dir, name+".key")
		if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), 0o600); err != nil {
			t.Fatalf("write leaf cert: %v", err)
		}
		if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privDER}), 0o600); err != nil {
			t.Fatalf("write leaf key: %v", err)
		}
		return certPath, keyPath
	}
	return caFile, issueLeaf
}

func TestRangeStream_mTLSWithDynamicCertBundle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dir := t.TempDir()
	caCert, issueLeaf := generateStreamTestPKI(t, dir)
	srvCert, srvKey := issueLeaf("srv-node", tlsconfig.RoleNode, "node-1")
	cliCert, cliKey := issueLeaf("cli-node", tlsconfig.RoleNode, "node-2")
	badCert, badKey := issueLeaf("bad-client", tlsconfig.RoleClient, "client-1")

	srvBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: srvCert, KeyFile: srvKey, CAFile: caCert, RequireClientCert: true,
	})
	if err != nil {
		t.Fatalf("srv DynamicCertBundle: %v", err)
	}
	defer func() { _ = srvBundle.Close() }()

	cliBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: cliCert, KeyFile: cliKey, CAFile: caCert, RequireClientCert: true,
	})
	if err != nil {
		t.Fatalf("cli DynamicCertBundle: %v", err)
	}
	defer func() { _ = cliBundle.Close() }()

	badBundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
		CertFile: badCert, KeyFile: badKey, CAFile: caCert, RequireClientCert: true,
	})
	if err != nil {
		t.Fatalf("bad DynamicCertBundle: %v", err)
	}
	defer func() { _ = badBundle.Close() }()

	r1Bounds := replication.RangeBounds{StartKey: []byte("k00"), EndKey: []byte("k10")}
	r2Bounds := replication.RangeBounds{StartKey: []byte("k10"), EndKey: []byte("k20")}
	srcDB, hr1, hr2 := seedTestSharedRangeDB(t, filepath.Join(dir, "src"), r1Bounds, r2Bounds, 10, 4, 256)
	defer func() { _ = srcDB.Close() }()

	reqClient := true
	srv, err := tcp.NewP2PRangeStreamServer(tcp.P2PRangeStreamServerConfig{
		ListenAddr: "127.0.0.1:0",
		Provider: &testRangeProvider{
			db: srcDB,
			entries: map[string]*testHostedRange{
				"range-1": hr1,
				"range-2": hr2,
			},
		},
		TLSConfig: srvBundle.ServerTLSConfig(tlsconfig.ServerOptions{
			RequireClientCert:  &reqClient,
			AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
		}),
		AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
	})
	if err != nil {
		t.Fatalf("NewP2PRangeStreamServer mTLS: %v", err)
	}
	defer func() { _ = srv.Close() }()

	dstDB, err := treedb.Open(treedb.Options{Dir: filepath.Join(dir, "dst")})
	if err != nil {
		t.Fatalf("open dst: %v", err)
	}
	defer func() { _ = dstDB.Close() }()
	dstApplier, err := replication.NewStateApplier(dstDB, replication.Options{
		UseSystemRangeNamespace: true,
		Bounds:                  &r1Bounds,
	})
	if err != nil {
		t.Fatalf("dst applier: %v", err)
	}

	// Unauthorized role (RoleClient instead of RoleNode) MUST fail closed!
	badClient := tcp.NewP2PRangeStreamClient(tcp.P2PRangeStreamClientConfig{
		PeerAddrs:  []string{srv.Addr()},
		CertBundle: badBundle,
		TLSClientOpts: tlsconfig.ClientOptions{
			AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
		},
	})
	if _, err := badClient.FetchAndInstall(ctx, srv.Addr(), tcp.RangeStreamRequest{
		PartitionID: "range-1",
		StartKey:    r1Bounds.StartKey,
		EndKey:      r1Bounds.EndKey,
		RangeEpoch:  5,
	}, dstDB, replication.RangeSnapshotCutOptions{
		Bounds:                  r1Bounds.Clone(),
		UseSystemRangeNamespace: true,
		Applier:                 dstApplier,
	}, nil); err == nil {
		t.Fatalf("expected unauthorized RoleClient mTLS stream to fail closed")
	}

	// Authorized RoleNode client MUST succeed!
	goodClient := tcp.NewP2PRangeStreamClient(tcp.P2PRangeStreamClientConfig{
		PeerAddrs:  []string{srv.Addr()},
		CertBundle: cliBundle,
		TLSClientOpts: tlsconfig.ClientOptions{
			AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
		},
	})
	stats, err := goodClient.FetchAndInstall(ctx, srv.Addr(), tcp.RangeStreamRequest{
		PartitionID: "range-1",
		StartKey:    r1Bounds.StartKey,
		EndKey:      r1Bounds.EndKey,
		RangeEpoch:  5,
	}, dstDB, replication.RangeSnapshotCutOptions{
		Bounds:                  r1Bounds.Clone(),
		UseSystemRangeNamespace: true,
		Applier:                 dstApplier,
	}, nil)
	if err != nil {
		t.Fatalf("authorized mTLS FetchAndInstall: %v", err)
	}
	if stats.RawKeys != 10 {
		t.Fatalf("mTLS RawKeys = %d, want 10", stats.RawKeys)
	}
}
