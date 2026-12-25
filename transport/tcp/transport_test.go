package tcp_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
)

// multiListenerRouter adapts per-node TCPTransport listeners to a single
// safekeeper.Transport for in-process multi-listener Raft tests: each node
// registers on its own TCPTransport listener and sends outbound messages over
// its own TCPTransport (which delivers over real loopback TCP to peer listeners).
type multiListenerRouter struct {
	mu     sync.RWMutex
	scoped map[uint64]safekeeper.Transport
}

func newMultiListenerRouter(transports map[uint64]*tcp.TCPTransport, groupKey string) *multiListenerRouter {
	r := &multiListenerRouter{
		scoped: make(map[uint64]safekeeper.Transport, len(transports)),
	}
	for id, tr := range transports {
		r.scoped[id] = tr.ScopedTransport(groupKey)
	}
	return r
}

func (r *multiListenerRouter) Register(nodeID uint64, handler safekeeper.MessageHandler) {
	r.mu.RLock()
	st := r.scoped[nodeID]
	r.mu.RUnlock()
	if st != nil {
		st.Register(nodeID, handler)
	}
}

func (r *multiListenerRouter) Unregister(nodeID uint64) {
	r.mu.RLock()
	st := r.scoped[nodeID]
	r.mu.RUnlock()
	if st != nil {
		st.Unregister(nodeID)
	}
}

func (r *multiListenerRouter) Send(ctx context.Context, msg *raftpb.Message) error {
	r.mu.RLock()
	st := r.scoped[msg.GetFrom()]
	r.mu.RUnlock()
	if st == nil {
		return nil
	}
	return st.Send(ctx, msg)
}

func TestTCPTransport_MultiListenerGroupMuxReconnectAndCleanClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Create 3 independent loopback TCPTransport listeners.
	nodeIDs := []uint64{1, 2, 3}
	transports := make(map[uint64]*tcp.TCPTransport, len(nodeIDs))
	for _, id := range nodeIDs {
		tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr:    "127.0.0.1:0",
			SendQueueSize: 128,
			DialTimeout:   500 * time.Millisecond,
			WriteTimeout:  1 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewTCPTransport(%d): %v", id, err)
		}
		transports[id] = tr
		defer func(tr *tcp.TCPTransport) { _ = tr.Close() }(tr)
	}
	for _, fromID := range nodeIDs {
		for _, toID := range nodeIDs {
			if fromID == toID {
				continue
			}
			transports[fromID].AddPeer(toID, transports[toID].Addr())
		}
	}

	// Mount TWO independent Raft groups ("p1/e1" and "p1/e2") over the exact
	// same 3 TCP listeners to prove groupKey multiplexing isolation.
	r1 := newMultiListenerRouter(transports, "p1/e1")
	r2 := newMultiListenerRouter(transports, "p1/e2")

	sk1, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:  "p1",
		Epoch:        1,
		NodeIDs:      nodeIDs,
		Transport:    r1,
		TickInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(e1): %v", err)
	}
	defer func() { _ = sk1.Close() }()

	sk2, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:  "p1",
		Epoch:        2,
		NodeIDs:      nodeIDs,
		Transport:    r2,
		TickInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet(e2): %v", err)
	}
	defer func() { _ = sk2.Close() }()

	if _, err := sk1.WaitLeader(ctx); err != nil {
		t.Fatalf("sk1.WaitLeader: %v", err)
	}
	if _, err := sk2.WaitLeader(ctx); err != nil {
		t.Fatalf("sk2.WaitLeader: %v", err)
	}

	// Propose 20 commands to BOTH groups over real loopback TCP.
	for i := 1; i <= 20; i++ {
		if _, err := sk1.Append(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Index: 1},
			IdempotencyKey: fmt.Sprintf("e1-%d", i),
			Payload:        []byte(fmt.Sprintf("e1-val-%d", i)),
		}); err != nil {
			t.Fatalf("sk1.Append(%d): %v", i, err)
		}
		if _, err := sk2.Append(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 2, Index: 1},
			IdempotencyKey: fmt.Sprintf("e2-%d", i),
			Payload:        []byte(fmt.Sprintf("e2-val-%d", i)),
		}); err != nil {
			t.Fatalf("sk2.Append(%d): %v", i, err)
		}
	}

	// Disconnect peer 3 from peers 1 and 2, verify quorum continues, then reconnect.
	addr3 := transports[3].Addr()
	transports[1].RemovePeer(3)
	transports[2].RemovePeer(3)
	for i := 21; i <= 30; i++ {
		if _, err := sk1.Append(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Index: 1},
			IdempotencyKey: fmt.Sprintf("e1-%d", i),
			Payload:        []byte(fmt.Sprintf("e1-val-%d", i)),
		}); err != nil {
			t.Fatalf("sk1.Append(disconnected %d): %v", i, err)
		}
	}
	beforeReconnectPeer3 := transports[3].Stats().Delivered
	transports[1].AddPeer(3, addr3)
	transports[2].AddPeer(3, addr3)

	// Drive new replication events after re-adding peer 3 and assert peer 3
	// observes post-reconnection traffic before the test deadline.
	for i := 31; i <= 35; i++ {
		if _, err := sk1.Append(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Index: 1},
			IdempotencyKey: fmt.Sprintf("e1-%d", i),
			Payload:        []byte(fmt.Sprintf("e1-val-%d", i)),
		}); err != nil {
			t.Fatalf("sk1.Append(reconnected %d): %v", i, err)
		}
	}
	waitDeadline := time.Now().Add(5 * time.Second)
	for transports[3].Stats().Delivered <= beforeReconnectPeer3 {
		if time.Now().After(waitDeadline) {
			t.Fatalf("peer 3 did not receive post-reconnect frames: before=%d after=%d",
				beforeReconnectPeer3, transports[3].Stats().Delivered)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Verify both groups retain exact isolated records.
	recs1, err := sk1.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("sk1.ReadRange: %v", err)
	}
	if len(recs1) != 35 {
		t.Fatalf("sk1 record count = %d, want 35", len(recs1))
	}
	for i, rec := range recs1 {
		want := fmt.Sprintf("e1-val-%d", i+1)
		if string(rec.Payload) != want || rec.Watermark.Epoch != 1 {
			t.Fatalf("sk1 rec[%d] = (%q, epoch=%d), want (%q, epoch=1)", i, rec.Payload, rec.Watermark.Epoch, want)
		}
	}

	recs2, err := sk2.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("sk2.ReadRange: %v", err)
	}
	if len(recs2) != 20 {
		t.Fatalf("sk2 record count = %d, want 20", len(recs2))
	}
	for i, rec := range recs2 {
		want := fmt.Sprintf("e2-val-%d", i+1)
		if string(rec.Payload) != want || rec.Watermark.Epoch != 2 {
			t.Fatalf("sk2 rec[%d] = (%q, epoch=%d), want (%q, epoch=2)", i, rec.Payload, rec.Watermark.Epoch, want)
		}
	}

	// Verify real TCP delivery happened on all listeners.
	var totalDelivered uint64
	for _, id := range nodeIDs {
		totalDelivered += transports[id].Stats().Delivered
	}
	if totalDelivered == 0 {
		t.Fatal("expected non-zero TCP delivered messages")
	}
}

func TestTCPTransport_NonBlockingDropAndRaceFreeClose(t *testing.T) {
	tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:    "127.0.0.1:0",
		SendQueueSize: 4,
		DialTimeout:   50 * time.Millisecond,
		WriteTimeout:  50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewTCPTransport: %v", err)
	}
	// Point peer 99 at a closed port so outbound queue fills quickly.
	tr.AddPeer(99, "127.0.0.1:1")

	var wg sync.WaitGroup
	start := time.Now()
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			st := tr.ScopedTransport("drop-test")
			for i := 0; i < 100; i++ {
				_ = st.Send(context.Background(), &raftpb.Message{
					Type: raftpb.MsgHeartbeat.Enum(),
					From: proto.Uint64(1),
					To:   proto.Uint64(99),
					Term: proto.Uint64(uint64(i + 1)),
				})
			}
		}(g)
	}
	// Close concurrently while Sends are in flight — must NOT panic or hang!
	time.Sleep(5 * time.Millisecond)
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()
	if time.Since(start) > 5*time.Second {
		t.Fatalf("non-blocking Send + Close took too long: %v", time.Since(start))
	}
	if tr.Stats().Dropped == 0 {
		t.Fatal("expected dropped frames when peer queue saturated/closed")
	}
}

func TestP2PSnapshot_NoS3ExportAndInstallRoundTrip(t *testing.T) {
	ctx := context.Background()
	fsDir := filepath.Join(t.TempDir(), "primary-snap-store")
	fsBackend, err := objstore.NewFSBackend(fsDir)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	// Read-only P2P snapshot server (AllowWrites defaults to false).
	srv, err := tcp.NewP2PSnapshotServer(tcp.P2PSnapshotServerConfig{
		ListenAddr: "127.0.0.1:0",
		Backend:    fsBackend,
	})
	if err != nil {
		t.Fatalf("NewP2PSnapshotServer: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	client, err := tcp.NewP2PSnapshotClient(srv.URL(), nil)
	if err != nil {
		t.Fatalf("NewP2PSnapshotClient: %v", err)
	}

	// 1. PUT must be rejected when AllowWrites == false.
	if err := client.Put(ctx, "p1/blocked.bin", []byte("nope"), "application/octet-stream"); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("Put(AllowWrites=false) err=%v, want 403 error", err)
	}

	// 2. Stat/Get on missing key returns objstore.ErrNotFound.
	if _, err := client.Stat(ctx, "p1/missing.json"); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("Stat(missing) err=%v, want objstore.ErrNotFound", err)
	}
	if _, _, err := client.GetWithETag(ctx, "p1/missing.json"); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("GetWithETag(missing) err=%v, want objstore.ErrNotFound", err)
	}

	// 3. Populate a real TreeDB on primary, export snapshot cut to primary's
	// local FSBackend (zero S3!), and verify P2P range reads + full restore!
	srcDir := filepath.Join(t.TempDir(), "primary-db")
	srcOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, srcDir)
	srcOpts.ValueLog.PointerThreshold = 64
	srcDB, err := treedb.Open(srcOpts)
	if err != nil {
		t.Fatalf("treedb.Open(src): %v", err)
	}
	applier, err := replication.NewStateApplier(srcDB, replication.Options{Sync: true})
	if err != nil {
		_ = srcDB.Close()
		t.Fatalf("NewStateApplier: %v", err)
	}

	var lastWM replication.Watermark
	for i := uint64(1); i <= 10; i++ {
		wm := replication.Watermark{PartitionID: "p-nos3", Epoch: 1, Term: 1, Index: i}
		val := bytes.Repeat([]byte(fmt.Sprintf("val-%02d-", i)), 24)
		if _, err := applier.Apply(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      wm,
			IdempotencyKey: fmt.Sprintf("k-%d", i),
			Payload:        val,
		}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			return nil, batch.Set([]byte(fmt.Sprintf("user/k-%02d", env.Watermark.Index)), env.Payload)
		}); err != nil {
			_ = srcDB.Close()
			t.Fatalf("Apply(%d): %v", i, err)
		}
		lastWM = wm
	}

	const prefix = "nos3/p-nos3"
	exportedManifest, exportedETag, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, fsBackend, prefix, lastWM, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "p2p-cut-1"},
		Applier:     applier,
	})
	if err != nil {
		_ = srcDB.Close()
		t.Fatalf("ExportSnapshotCut: %v", err)
	}
	_ = srcDB.Close()

	// Verify HTTP 206 Partial Content GetRange against the published manifest.
	manifestKey := prefix + "/" + objstore.DefaultManifestFileName
	fullManifest, gotETag, err := client.GetWithETag(ctx, manifestKey)
	if err != nil {
		t.Fatalf("GetWithETag(manifest): %v", err)
	}
	if gotETag == "" || (exportedETag != "" && gotETag != strings.Trim(exportedETag, "\"")) {
		t.Fatalf("GetWithETag etag = %q, exported = %q", gotETag, exportedETag)
	}
	slice, err := client.GetRange(ctx, manifestKey, 5, 25)
	if err != nil {
		t.Fatalf("GetRange(manifest): %v", err)
	}
	if !bytes.Equal(slice, fullManifest[5:30]) {
		t.Fatalf("GetRange mismatch: got %q, want %q", slice, fullManifest[5:30])
	}

	// Restore on a peer directory directly via P2PSnapshotClient (zero S3!).
	dstDir := filepath.Join(t.TempDir(), "peer-db")
	restoredManifest, restoredWM, restoredETag, err := replication.InstallSnapshotCut(ctx, client, prefix, dstDir)
	if err != nil {
		t.Fatalf("InstallSnapshotCut(P2P): %v", err)
	}
	if restoredManifest.SnapshotID != exportedManifest.SnapshotID {
		t.Fatalf("SnapshotID = %q, want %q", restoredManifest.SnapshotID, exportedManifest.SnapshotID)
	}
	if restoredWM != lastWM {
		t.Fatalf("restoredWM = %+v, want %+v", restoredWM, lastWM)
	}
	if restoredETag != gotETag {
		t.Fatalf("restoredETag = %q, want %q", restoredETag, gotETag)
	}

	dstOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, dstDir)
	dstDB, err := treedb.Open(dstOpts)
	if err != nil {
		t.Fatalf("treedb.Open(dst): %v", err)
	}
	defer func() { _ = dstDB.Close() }()

	for i := uint64(1); i <= 10; i++ {
		got, err := dstDB.Get([]byte(fmt.Sprintf("user/k-%02d", i)))
		want := bytes.Repeat([]byte(fmt.Sprintf("val-%02d-", i)), 24)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("dstDB.Get(k-%02d): err=%v match=%v", i, err, bytes.Equal(got, want))
		}
	}
}

type plainBackendNoGWE struct {
	inner *objstore.MemoryBackend
}

func (b *plainBackendNoGWE) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *plainBackendNoGWE) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *plainBackendNoGWE) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *plainBackendNoGWE) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

type condBackendNoGWE struct {
	plainBackendNoGWE
}

func (b *condBackendNoGWE) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (b *condBackendNoGWE) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

func TestP2PSnapshot_NoSynthesizedETagAndConditionalFailClosed(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	if err := mem.Put(ctx, "p1/manifest.json", []byte(`{"ok":true}`), "application/json"); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Conditional backend without GetWithETagBackend must be rejected up front.
	if _, err := tcp.NewP2PSnapshotServer(tcp.P2PSnapshotServerConfig{
		ListenAddr: "127.0.0.1:0",
		Backend:    &condBackendNoGWE{plainBackendNoGWE{inner: mem}},
	}); err == nil {
		t.Fatal("expected NewP2PSnapshotServer to reject conditional backend without GetWithETagBackend")
	}

	// Non-conditional backend without GetWithETagBackend serves bytes with empty ETag (no racy Stat fallback).
	srv, err := tcp.NewP2PSnapshotServer(tcp.P2PSnapshotServerConfig{
		ListenAddr: "127.0.0.1:0",
		Backend:    &plainBackendNoGWE{inner: mem},
	})
	if err != nil {
		t.Fatalf("NewP2PSnapshotServer(plain): %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	client, err := tcp.NewP2PSnapshotClient(srv.URL(), nil)
	if err != nil {
		t.Fatalf("NewP2PSnapshotClient: %v", err)
	}
	data, etag, err := client.GetWithETag(ctx, "p1/manifest.json")
	if err != nil {
		t.Fatalf("GetWithETag: %v", err)
	}
	if string(data) != `{"ok":true}` {
		t.Fatalf("data = %q, want %q", data, `{"ok":true}`)
	}
	if etag != "" {
		t.Fatalf("etag = %q, want empty (must not synthesize ETag from separate Stat)", etag)
	}
}

func TestTCPTransport_CloseCancelsInboundHandlersAndStopsRemovedPeers(t *testing.T) {
	handlerEntered := make(chan struct{})
	handlerCanceled := make(chan struct{})

	srv, err := tcp.NewTCPTransport(tcp.TCPConfig{ListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewTCPTransport(srv): %v", err)
	}
	srv.ScopedTransport("g1").Register(2, func(ctx context.Context, _ *raftpb.Message) error {
		select {
		case <-handlerEntered:
		default:
			close(handlerEntered)
		}
		<-ctx.Done()
		select {
		case <-handlerCanceled:
		default:
			close(handlerCanceled)
		}
		return ctx.Err()
	})

	cli, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr: "127.0.0.1:0",
		Peers:      map[uint64]string{2: srv.Addr()},
	})
	if err != nil {
		_ = srv.Close()
		t.Fatalf("NewTCPTransport(cli): %v", err)
	}
	defer func() { _ = cli.Close() }()

	if err := cli.ScopedTransport("g1").Send(context.Background(), &raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(),
		From: proto.Uint64(1),
		To:   proto.Uint64(2),
		Term: proto.Uint64(1),
	}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	select {
	case <-handlerEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for inbound handler")
	}

	// RemovePeer must stop the writer cleanly before returning.
	cli.RemovePeer(2)

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- srv.Close()
	}()
	select {
	case <-handlerCanceled:
	case <-time.After(3 * time.Second):
		t.Fatal("Close() did not cancel inbound handler context")
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("srv.Close: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("srv.Close hung waiting for inbound handler")
	}
}

func TestTCPTransport_ScopedPeersAndAuthorizerAndInboundLimit(t *testing.T) {
	var g1Got, g2Got atomic.Int32
	dst1, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:      "127.0.0.1:0",
		MaxInboundConns: 1,
		PeerAuthorizer: func(_ *tls.ConnectionState, groupKey string, msg *raftpb.Message) error {
			if groupKey != "g1" || msg.GetFrom() != 1 {
				return errors.New("unauthorized peer")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(dst1): %v", err)
	}
	defer func() { _ = dst1.Close() }()
	dst1.ScopedTransport("g1").Register(2, func(_ context.Context, _ *raftpb.Message) error {
		g1Got.Add(1)
		return nil
	})

	dst2, err := tcp.NewTCPTransport(tcp.TCPConfig{ListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewTCPTransport(dst2): %v", err)
	}
	defer func() { _ = dst2.Close() }()
	dst2.ScopedTransport("g2").Register(2, func(_ context.Context, _ *raftpb.Message) error {
		g2Got.Add(1)
		return nil
	})

	src, err := tcp.NewTCPTransport(tcp.TCPConfig{ListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewTCPTransport(src): %v", err)
	}
	defer func() { _ = src.Close() }()
	// Same nodeID (2) routed to two distinct listeners via group-scoped peers.
	src.AddScopedPeer("g1", 2, dst1.Addr())
	src.AddScopedPeer("g2", 2, dst2.Addr())

	for _, pair := range []struct {
		group string
		want  *atomic.Int32
	}{{"g1", &g1Got}, {"g2", &g2Got}} {
		if err := src.ScopedTransport(pair.group).Send(context.Background(), &raftpb.Message{
			Type: raftpb.MsgHeartbeat.Enum(),
			From: proto.Uint64(1),
			To:   proto.Uint64(2),
			Term: proto.Uint64(1),
		}); err != nil {
			t.Fatalf("Send(%s): %v", pair.group, err)
		}
		deadline := time.Now().Add(3 * time.Second)
		for pair.want.Load() == 0 {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for scoped delivery to %s", pair.group)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// Verify MaxInboundConns=1 actually rejects excess raw connections with
	// immediate close/reset (never hanging until timeout) while the existing
	// authorized connection keeps delivering messages.
	extraConn, err := net.DialTimeout("tcp", dst1.Addr(), time.Second)
	if err != nil {
		t.Fatalf("Dial(extraConn): %v", err)
	}
	_ = extraConn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 1)
	n, readErr := extraConn.Read(buf)
	_ = extraConn.Close()
	if readErr == nil || n != 0 {
		t.Fatalf("expected excess inbound conn to be closed immediately, got n=%d err=%v", n, readErr)
	}
	var netErr net.Error
	if errors.As(readErr, &netErr) && netErr.Timeout() {
		t.Fatalf("excess inbound conn timed out instead of being rejected by MaxInboundConns=1: %v", readErr)
	}
	// Existing authorized connection must continue delivering messages.
	if err := src.ScopedTransport("g1").Send(context.Background(), &raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(),
		From: proto.Uint64(1),
		To:   proto.Uint64(2),
		Term: proto.Uint64(2),
	}); err != nil {
		t.Fatalf("Send(g1 after excess conn): %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for g1Got.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("existing authorized connection stopped delivering: g1Got=%d", g1Got.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Verify baseURL rejects empty '?' and '#' delimiters.
	for _, badURL := range []string{"http://127.0.0.1:8080?", "http://127.0.0.1:8080#", "http://127.0.0.1:8080/obj?key=fixed#frag"} {
		if _, err := tcp.NewP2PSnapshotClient(badURL, nil); err == nil {
			t.Fatalf("expected NewP2PSnapshotClient(%q) to fail", badURL)
		}
	}

	// Verify redirected PUT (302 -> GET 200) is rejected for both default and
	// redirect-following custom HTTP clients.
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ok" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(w, r, "/ok", http.StatusFound)
	}))
	defer redirSrv.Close()
	for _, tc := range []struct {
		name   string
		client *http.Client
	}{
		{"default_client", nil},
		{"redirect_following_client", redirSrv.Client()},
	} {
		c, err := tcp.NewP2PSnapshotClient(redirSrv.URL, tc.client)
		if err != nil {
			t.Fatalf("NewP2PSnapshotClient(%s): %v", tc.name, err)
		}
		if err := c.Put(context.Background(), "p1/redir.bin", []byte("payload"), "application/octet-stream"); err == nil {
			t.Fatalf("%s: expected redirected PUT to fail instead of falsely acknowledging write", tc.name)
		}
	}

	// Verify P2P PUT does not synthesize an ETag header via a separate Stat.
	mem := objstore.NewMemoryBackend()
	p2pSrv, err := tcp.NewP2PSnapshotServer(tcp.P2PSnapshotServerConfig{
		ListenAddr:     "127.0.0.1:0",
		Backend:        mem,
		AllowWrites:    true,
		PutReadTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewP2PSnapshotServer: %v", err)
	}
	defer func() { _ = p2pSrv.Close(context.Background()) }()

	req, err := http.NewRequest(http.MethodPut, p2pSrv.URL()+"/obj?key=p1/blob.bin", bytes.NewReader([]byte("hello-p2p")))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("PUT: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200", resp.StatusCode)
	}
	if et := resp.Header.Get("ETag"); et != "" {
		t.Fatalf("PUT response ETag = %q, want empty", et)
	}
}

func TestTCPTransport_DefaultSendQueueSizeSupports1024(t *testing.T) {
	caPool, certs := mustGenerateEd25519MTLS(t, []string{"cli", "srv"})

	// Raw TCP listener that accepts and stalls before TLS ServerHello so
	// peerWriteLoop stays blocked inside dialPeer for the first dequeued frame.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	accepted := make(chan net.Conn, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted <- c
		}
	}()
	defer func() {
		for {
			select {
			case c := <-accepted:
				_ = c.Close()
			default:
				return
			}
		}
	}()

	cli, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr: "127.0.0.1:0",
		ClientTLSConfig: &tls.Config{
			Certificates: []tls.Certificate{certs["cli"]},
			RootCAs:      caPool,
			ServerName:   "srv",
			MinVersion:   tls.VersionTLS13,
		},
		// SendQueueSize intentionally omitted (0) to test defaultSendQueueSize.
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(cli): %v", err)
	}
	cli.AddPeer(2, ln.Addr().String())
	scoped := cli.ScopedTransport("qsize")

	// Frame 0 triggers dialPeer and blocks in TLS handshake once accepted.
	if err := scoped.Send(context.Background(), &raftpb.Message{
		Type:  raftpb.MsgHeartbeat.Enum(),
		From:  proto.Uint64(1),
		To:    proto.Uint64(2),
		Term:  proto.Uint64(1),
		Index: proto.Uint64(0),
	}); err != nil {
		_ = cli.Close()
		t.Fatalf("Send(0): %v", err)
	}

	var stalledConn net.Conn
	select {
	case stalledConn = <-accepted:
	case <-time.After(3 * time.Second):
		_ = cli.Close()
		t.Fatal("timed out waiting for peer dial accept")
	}
	defer func() { _ = stalledConn.Close() }()

	// With peerWriteLoop blocked inside dialPeer, ps.ch must buffer all 1024
	// additional frames without dropping any, and drop the 1025th.
	for i := 1; i <= 1024; i++ {
		if err := scoped.Send(context.Background(), &raftpb.Message{
			Type:  raftpb.MsgHeartbeat.Enum(),
			From:  proto.Uint64(1),
			To:    proto.Uint64(2),
			Term:  proto.Uint64(1),
			Index: proto.Uint64(uint64(i)),
		}); err != nil {
			_ = cli.Close()
			t.Fatalf("Send(%d): %v", i, err)
		}
	}
	if got := cli.Stats().Dropped; got != 0 {
		_ = cli.Close()
		t.Fatalf("Dropped after 1024 queued frames = %d, want 0", got)
	}

	// 1025th queued frame overflows defaultSendQueueSize (1024) and drops once.
	if err := scoped.Send(context.Background(), &raftpb.Message{
		Type:  raftpb.MsgHeartbeat.Enum(),
		From:  proto.Uint64(1),
		To:    proto.Uint64(2),
		Term:  proto.Uint64(1),
		Index: proto.Uint64(1025),
	}); err != nil {
		_ = cli.Close()
		t.Fatalf("Send(1025): %v", err)
	}
	if got := cli.Stats().Dropped; got != 1 {
		_ = cli.Close()
		t.Fatalf("Dropped after 1025th queued frame = %d, want 1", got)
	}

	closeStart := time.Now()
	if err := cli.Close(); err != nil {
		t.Fatalf("cli.Close: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed > 2*time.Second {
		t.Fatalf("cli.Close took %v while canceling stalled dial", elapsed)
	}
}

func TestTCPTransport_CoalesceBurstFIFOAndWireCoalescing(t *testing.T) {
	caPool, certs := mustGenerateEd25519MTLS(t, []string{"cli", "srv"})

	t.Run("WireCoalescing", func(t *testing.T) {
		handshakeStarted := make(chan struct{}, 1)
		releaseHandshake := make(chan struct{})
		baseSrvTLS := &tls.Config{
			Certificates: []tls.Certificate{certs["srv"]},
			ClientCAs:    caPool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
			MinVersion:   tls.VersionTLS13,
		}
		srvTLS := &tls.Config{
			GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
				select {
				case handshakeStarted <- struct{}{}:
				default:
				}
				<-releaseHandshake
				return baseSrvTLS, nil
			},
		}

		rawLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen: %v", err)
		}
		defer func() { _ = rawLn.Close() }()
		tlsLn := tls.NewListener(rawLn, srvTLS)

		const burst = 64
		type readResult struct {
			readCalls int
			frames    int
			err       error
		}
		resCh := make(chan readResult, 1)
		go func() {
			conn, err := tlsLn.Accept()
			if err != nil {
				resCh <- readResult{err: err}
				return
			}
			defer func() { _ = conn.Close() }()
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))

			// Each tls.Conn.Read returns at most one TLS application-data
			// record. Coalescing 64 small frames (~4 KiB total) into one
			// writeAll emits a single TLS record, so readCalls must be <= 2.
			var (
				acc       []byte
				tmp       = make([]byte, 32*1024)
				readCalls int
				parsed    int
			)
			for parsed < burst {
				n, rerr := conn.Read(tmp)
				if n > 0 {
					readCalls++
					acc = append(acc, tmp[:n]...)
					for len(acc) >= 11 {
						gkLen := int(binary.BigEndian.Uint16(acc[5:7]))
						pLen := int(binary.BigEndian.Uint32(acc[7:11]))
						frameLen := 11 + gkLen + pLen + 4
						if len(acc) < frameLen {
							break
						}
						acc = acc[frameLen:]
						parsed++
					}
				}
				if rerr != nil {
					resCh <- readResult{readCalls: readCalls, frames: parsed, err: rerr}
					return
				}
			}
			resCh <- readResult{readCalls: readCalls, frames: parsed}
		}()

		cli, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr: "127.0.0.1:0",
			ClientTLSConfig: &tls.Config{
				Certificates: []tls.Certificate{certs["cli"]},
				RootCAs:      caPool,
				ServerName:   "srv",
				MinVersion:   tls.VersionTLS13,
			},
			SendQueueSize: 256,
		})
		if err != nil {
			close(releaseHandshake)
			t.Fatalf("NewTCPTransport(cli): %v", err)
		}
		defer func() { _ = cli.Close() }()
		cli.AddPeer(2, rawLn.Addr().String())
		scoped := cli.ScopedTransport("coal")

		// Send frame 1 to start TLS handshake, wait until peerWriteLoop is
		// paused inside dialPeer, then queue the remaining 63 frames.
		sendFrame := func(idx uint64) {
			if err := scoped.Send(context.Background(), &raftpb.Message{
				Type:    raftpb.MsgHeartbeat.Enum(),
				From:    proto.Uint64(1),
				To:      proto.Uint64(2),
				Term:    proto.Uint64(1),
				Index:   proto.Uint64(idx),
				Context: []byte(fmt.Sprintf("m-%03d", idx)),
			}); err != nil {
				t.Fatalf("Send(%d): %v", idx, err)
			}
		}
		sendFrame(1)
		select {
		case <-handshakeStarted:
		case <-time.After(3 * time.Second):
			close(releaseHandshake)
			t.Fatal("timed out waiting for TLS handshake start")
		}
		for i := uint64(2); i <= burst; i++ {
			sendFrame(i)
		}
		close(releaseHandshake)

		res := <-resCh
		if res.err != nil {
			t.Fatalf("server read error: %v (frames=%d readCalls=%d)", res.err, res.frames, res.readCalls)
		}
		if res.frames != burst {
			t.Fatalf("parsed frames = %d, want %d", res.frames, burst)
		}
		if res.readCalls > 2 {
			t.Fatalf("expected coalesced burst in <=2 TLS reads, got %d reads for %d frames", res.readCalls, burst)
		}
	})

	t.Run("MultiBatchFIFO", func(t *testing.T) {
		handshakeStarted := make(chan struct{}, 1)
		releaseHandshake := make(chan struct{})
		baseSrvTLS := &tls.Config{
			Certificates: []tls.Certificate{certs["srv"]},
			ClientCAs:    caPool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
			MinVersion:   tls.VersionTLS13,
		}
		srv, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr: "127.0.0.1:0",
			TLSConfig: &tls.Config{
				GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
					select {
					case handshakeStarted <- struct{}{}:
					default:
					}
					<-releaseHandshake
					return baseSrvTLS, nil
				},
			},
		})
		if err != nil {
			t.Fatalf("NewTCPTransport(srv): %v", err)
		}
		defer func() { _ = srv.Close() }()

		const total = 160 // > 2 * maxCoalesceFrames (64)
		var (
			mu   sync.Mutex
			got  = make([]uint64, 0, total)
			done = make(chan struct{})
		)
		srv.ScopedTransport("fifo").Register(2, func(_ context.Context, msg *raftpb.Message) error {
			mu.Lock()
			got = append(got, msg.GetIndex())
			if len(got) == total {
				close(done)
			}
			mu.Unlock()
			return nil
		})

		cli, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr: "127.0.0.1:0",
			ClientTLSConfig: &tls.Config{
				Certificates: []tls.Certificate{certs["cli"]},
				RootCAs:      caPool,
				ServerName:   "srv",
				MinVersion:   tls.VersionTLS13,
			},
		})
		if err != nil {
			close(releaseHandshake)
			t.Fatalf("NewTCPTransport(cli): %v", err)
		}
		defer func() { _ = cli.Close() }()
		cli.AddPeer(2, srv.Addr())
		scoped := cli.ScopedTransport("fifo")

		sendIdx := func(idx uint64) {
			if err := scoped.Send(context.Background(), &raftpb.Message{
				Type:    raftpb.MsgApp.Enum(),
				From:    proto.Uint64(1),
				To:      proto.Uint64(2),
				Term:    proto.Uint64(1),
				Index:   proto.Uint64(idx),
				Context: bytes.Repeat([]byte{byte(idx)}, 256),
			}); err != nil {
				t.Fatalf("Send(%d): %v", idx, err)
			}
		}

		sendIdx(1)
		select {
		case <-handshakeStarted:
		case <-time.After(3 * time.Second):
			close(releaseHandshake)
			t.Fatal("timed out waiting for handshake start")
		}
		for i := uint64(2); i <= total; i++ {
			sendIdx(i)
		}
		close(releaseHandshake)

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			mu.Lock()
			n := len(got)
			mu.Unlock()
			t.Fatalf("timed out waiting for FIFO burst: got %d/%d frames (cli=%+v srv=%+v)", n, total, cli.Stats(), srv.Stats())
		}

		mu.Lock()
		defer mu.Unlock()
		for i, idx := range got {
			want := uint64(i + 1)
			if idx != want {
				t.Fatalf("FIFO mismatch at pos %d: got index %d, want %d", i, idx, want)
			}
		}
		if st := cli.Stats(); st.Dropped != 0 {
			t.Fatalf("cli Dropped = %d, want 0", st.Dropped)
		}
		if st := srv.Stats(); st.DecodeErrors != 0 {
			t.Fatalf("srv DecodeErrors = %d, want 0", st.DecodeErrors)
		}
	})
}

func TestTCPTransport_CoalesceCarryoverAndOversizedFrame(t *testing.T) {
	caPool, certs := mustGenerateEd25519MTLS(t, []string{"cli", "srv"})

	handshakeStarted := make(chan struct{}, 1)
	releaseHandshake := make(chan struct{})
	baseSrvTLS := &tls.Config{
		Certificates: []tls.Certificate{certs["srv"]},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}
	srv, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr: "127.0.0.1:0",
		TLSConfig: &tls.Config{
			GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
				select {
				case handshakeStarted <- struct{}{}:
				default:
				}
				<-releaseHandshake
				return baseSrvTLS, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(srv): %v", err)
	}
	defer func() { _ = srv.Close() }()

	type gotFrame struct {
		index uint64
		body  []byte
	}
	var (
		mu       sync.Mutex
		received []gotFrame
		notifyCh = make(chan int, 32)
	)
	srv.ScopedTransport("carry").Register(2, func(_ context.Context, msg *raftpb.Message) error {
		cp := append([]byte(nil), msg.Context...)
		mu.Lock()
		received = append(received, gotFrame{index: msg.GetIndex(), body: cp})
		n := len(received)
		mu.Unlock()
		notifyCh <- n
		return nil
	})

	cli, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr: "127.0.0.1:0",
		ClientTLSConfig: &tls.Config{
			Certificates: []tls.Certificate{certs["cli"]},
			RootCAs:      caPool,
			ServerName:   "srv",
			MinVersion:   tls.VersionTLS13,
		},
	})
	if err != nil {
		close(releaseHandshake)
		t.Fatalf("NewTCPTransport(cli): %v", err)
	}
	defer func() { _ = cli.Close() }()
	cli.AddPeer(2, srv.Addr())
	scoped := cli.ScopedTransport("carry")

	// Payload sizes chosen around maxCoalesceBytes (256 KiB):
	// - Frames 1+2 (~200 KiB) coalesce; Frame 3 (+100 KiB > 256 KiB) carries over.
	// - Frame 5 (320 KiB > 256 KiB) carries over after Frame 4, then writes
	//   directly with zero copy bypassing coalescing.
	// - Frame 6 (320 KiB) tests consecutive oversized frames.
	// - Frames 7-8 verify normal coalescing resumes after oversized frames.
	burstSizes := []int{
		100 << 10, // 1
		100 << 10, // 2
		100 << 10, // 3 (carryover)
		100 << 10, // 4
		320 << 10, // 5 (oversized via carryover)
		320 << 10, // 6 (consecutive oversized)
		64 << 10,  // 7
		100 << 10, // 8
	}
	makePayload := func(idx uint64, sz int) []byte {
		b := bytes.Repeat([]byte{byte(idx + 17)}, sz)
		if len(b) >= 8 {
			binary.BigEndian.PutUint64(b[:8], idx)
		}
		return b
	}
	sendOne := func(idx uint64, sz int) {
		if err := scoped.Send(context.Background(), &raftpb.Message{
			Type:    raftpb.MsgApp.Enum(),
			From:    proto.Uint64(1),
			To:      proto.Uint64(2),
			Term:    proto.Uint64(1),
			Index:   proto.Uint64(idx),
			Context: makePayload(idx, sz),
		}); err != nil {
			t.Fatalf("Send(%d, %d bytes): %v", idx, sz, err)
		}
	}

	sendOne(1, burstSizes[0])
	select {
	case <-handshakeStarted:
	case <-time.After(3 * time.Second):
		close(releaseHandshake)
		t.Fatal("timed out waiting for handshake start")
	}
	for i := 1; i < len(burstSizes); i++ {
		sendOne(uint64(i+1), burstSizes[i])
	}
	close(releaseHandshake)

	waitForCount := func(want int) {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case n := <-notifyCh:
				if n >= want {
					return
				}
			case <-deadline:
				mu.Lock()
				cur := len(received)
				mu.Unlock()
				t.Fatalf("timed out waiting for %d frames, got %d (cli=%+v srv=%+v)", want, cur, cli.Stats(), srv.Stats())
			}
		}
	}
	waitForCount(len(burstSizes))

	// Also test a standalone oversized frame arriving directly via Select3
	// (when pendingFrame == nil), followed by a normal frame.
	standaloneSizes := []int{400 << 10, 1024}
	allSizes := append(append([]int(nil), burstSizes...), standaloneSizes...)
	sendOne(9, standaloneSizes[0])
	sendOne(10, standaloneSizes[1])
	waitForCount(len(allSizes))

	mu.Lock()
	defer mu.Unlock()
	if len(received) != len(allSizes) {
		t.Fatalf("received %d frames, want %d", len(received), len(allSizes))
	}
	for i, sz := range allSizes {
		wantIdx := uint64(i + 1)
		if received[i].index != wantIdx {
			t.Fatalf("frame[%d].index = %d, want %d", i, received[i].index, wantIdx)
		}
		wantBody := makePayload(wantIdx, sz)
		if !bytes.Equal(received[i].body, wantBody) {
			t.Fatalf("frame[%d] payload mismatch (got %d bytes, want %d bytes)", i, len(received[i].body), len(wantBody))
		}
	}
	if st := cli.Stats(); st.Dropped != 0 {
		t.Fatalf("cli Dropped = %d, want 0", st.Dropped)
	}
	if st := srv.Stats(); st.DecodeErrors != 0 {
		t.Fatalf("srv DecodeErrors = %d, want 0", st.DecodeErrors)
	}
}

func TestTCPTransport_CoalescedBatchReconnectRetry(t *testing.T) {
	srv, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(srv): %v", err)
	}
	defer func() { _ = srv.Close() }()

	var (
		mu       sync.Mutex
		gotIdx   []uint64
		notifyCh = make(chan int, 256)
	)
	srv.ScopedTransport("retry").Register(2, func(_ context.Context, msg *raftpb.Message) error {
		mu.Lock()
		gotIdx = append(gotIdx, msg.GetIndex())
		n := len(gotIdx)
		mu.Unlock()
		notifyCh <- n
		return nil
	})

	// Loopback TCP proxy that forwards to srv and lets the test force an
	// abrupt TCP RST (SetLinger(0)) on the client-facing connection.
	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy Listen: %v", err)
	}
	defer func() { _ = proxyLn.Close() }()

	var (
		proxyMu     sync.Mutex
		activeFront net.Conn
		activeBack  net.Conn
		proxyConns  []net.Conn
	)
	resetFrontConn := func() {
		proxyMu.Lock()
		f, b := activeFront, activeBack
		activeFront, activeBack = nil, nil
		proxyMu.Unlock()
		if tc, ok := f.(*net.TCPConn); ok {
			_ = tc.SetLinger(0)
		}
		if f != nil {
			_ = f.Close()
		}
		if b != nil {
			_ = b.Close()
		}
	}
	var proxyWG sync.WaitGroup
	proxyWG.Add(1)
	go func() {
		defer proxyWG.Done()
		for {
			front, err := proxyLn.Accept()
			if err != nil {
				return
			}
			back, err := net.DialTimeout("tcp", srv.Addr(), 2*time.Second)
			if err != nil {
				_ = front.Close()
				continue
			}
			proxyMu.Lock()
			activeFront = front
			activeBack = back
			proxyConns = append(proxyConns, front, back)
			proxyMu.Unlock()

			proxyWG.Add(2)
			go func(f, b net.Conn) {
				defer proxyWG.Done()
				_, _ = io.Copy(b, f)
				_ = b.Close()
			}(front, back)
			go func(f, b net.Conn) {
				defer proxyWG.Done()
				_, _ = io.Copy(f, b)
				_ = f.Close()
			}(front, back)
		}
	}()
	defer func() {
		_ = proxyLn.Close()
		proxyMu.Lock()
		conns := append([]net.Conn(nil), proxyConns...)
		proxyMu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
		proxyWG.Wait()
	}()

	cli, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:   "127.0.0.1:0",
		DialTimeout:  time.Second,
		WriteTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(cli): %v", err)
	}
	defer func() { _ = cli.Close() }()
	cli.AddPeer(2, proxyLn.Addr().String())
	scoped := cli.ScopedTransport("retry")

	waitForCount := func(want int) {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case n := <-notifyCh:
				if n >= want {
					return
				}
			case <-deadline:
				mu.Lock()
				cur := len(gotIdx)
				mu.Unlock()
				t.Fatalf("timed out waiting for %d frames, got %d (cli=%+v srv=%+v)", want, cur, cli.Stats(), srv.Stats())
			}
		}
	}

	// Warm up connection 1 with frame 0.
	if err := scoped.Send(context.Background(), &raftpb.Message{
		Type:  raftpb.MsgHeartbeat.Enum(),
		From:  proto.Uint64(1),
		To:    proto.Uint64(2),
		Term:  proto.Uint64(1),
		Index: proto.Uint64(0),
	}); err != nil {
		t.Fatalf("Send(warmup): %v", err)
	}
	waitForCount(1)

	const (
		rounds    = 3
		perRound  = 32
		payloadSz = 4 << 10
	)
	nextIdx := uint64(1)
	body := bytes.Repeat([]byte("r"), payloadSz)
	for round := 0; round < rounds; round++ {
		resetFrontConn()
		// Allow loopback TCP RST to settle in the client socket before burst.
		time.Sleep(25 * time.Millisecond)

		for j := 0; j < perRound; j++ {
			if err := scoped.Send(context.Background(), &raftpb.Message{
				Type:    raftpb.MsgApp.Enum(),
				From:    proto.Uint64(1),
				To:      proto.Uint64(2),
				Term:    proto.Uint64(1),
				Index:   proto.Uint64(nextIdx),
				Context: body,
			}); err != nil {
				t.Fatalf("Send(round=%d idx=%d): %v", round, nextIdx, err)
			}
			nextIdx++
		}
		waitForCount(int(nextIdx))
	}

	mu.Lock()
	defer mu.Unlock()
	if len(gotIdx) != int(nextIdx) {
		t.Fatalf("delivered count = %d, want %d", len(gotIdx), nextIdx)
	}
	for i, idx := range gotIdx {
		if idx != uint64(i) {
			t.Fatalf("FIFO mismatch after reconnect retry at pos %d: got %d, want %d", i, idx, i)
		}
	}
	st := cli.Stats()
	if st.Reconnects < rounds {
		t.Fatalf("cli Reconnects = %d, want >= %d", st.Reconnects, rounds)
	}
	if st.Dropped != 0 {
		t.Fatalf("cli Dropped = %d, want 0", st.Dropped)
	}
	if srv.Stats().DecodeErrors != 0 {
		t.Fatalf("srv DecodeErrors = %d, want 0", srv.Stats().DecodeErrors)
	}
}

func TestTCPTransport_DroppedAccountingDialAndDisconnect(t *testing.T) {
	t.Run("DialFailureDropsSingleFrameEach", func(t *testing.T) {
		// Reserve and immediately close a loopback port for fast ECONNREFUSED.
		closedLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen: %v", err)
		}
		closedAddr := closedLn.Addr().String()
		_ = closedLn.Close()

		cli, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr:    "127.0.0.1:0",
			SendQueueSize: 64,
			DialTimeout:   50 * time.Millisecond,
			WriteTimeout:  50 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewTCPTransport(cli): %v", err)
		}
		defer func() { _ = cli.Close() }()
		cli.AddPeer(2, closedAddr)
		scoped := cli.ScopedTransport("drop-dial")

		const wantFrames = 4
		for i := uint64(1); i <= wantFrames; i++ {
			if err := scoped.Send(context.Background(), &raftpb.Message{
				Type:  raftpb.MsgHeartbeat.Enum(),
				From:  proto.Uint64(1),
				To:    proto.Uint64(2),
				Term:  proto.Uint64(1),
				Index: proto.Uint64(i),
			}); err != nil {
				t.Fatalf("Send(%d): %v", i, err)
			}
		}

		deadline := time.Now().Add(5 * time.Second)
		for cli.Stats().Reconnects < wantFrames {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %d dial failures: stats=%+v", wantFrames, cli.Stats())
			}
			time.Sleep(10 * time.Millisecond)
		}
		st := cli.Stats()
		if st.Sent != wantFrames || st.Dropped != wantFrames || st.Reconnects != wantFrames {
			t.Fatalf("dial failure stats = %+v, want Sent=%d Dropped=%d Reconnects=%d", st, wantFrames, wantFrames, wantFrames)
		}
	})

	t.Run("DisconnectedPeerDropsExactFrameCountWithCarryover", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen: %v", err)
		}
		addr := ln.Addr().String()

		warmupRead := make(chan struct{})
		connClosed := make(chan struct{})
		go func() {
			defer close(connClosed)
			c, err := ln.Accept()
			if err != nil {
				return
			}
			// Read warmup frame header + body so peerWriteLoop has an
			// established connection.
			_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
			var hdr [11]byte
			if _, err := io.ReadFull(c, hdr[:]); err == nil {
				gkLen := int(binary.BigEndian.Uint16(hdr[5:7]))
				pLen := int(binary.BigEndian.Uint32(hdr[7:11]))
				rest := make([]byte, gkLen+pLen+4)
				_, _ = io.ReadFull(c, rest)
			}
			close(warmupRead)
			// Close listener first so reconnect fails fast with ECONNREFUSED,
			// then send TCP RST on the established socket.
			_ = ln.Close()
			if tc, ok := c.(*net.TCPConn); ok {
				_ = tc.SetLinger(0)
			}
			_ = c.Close()
		}()

		cli, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr:    "127.0.0.1:0",
			SendQueueSize: 64,
			DialTimeout:   50 * time.Millisecond,
			WriteTimeout:  50 * time.Millisecond,
		})
		if err != nil {
			_ = ln.Close()
			t.Fatalf("NewTCPTransport(cli): %v", err)
		}
		defer func() { _ = cli.Close() }()
		cli.AddPeer(2, addr)
		scoped := cli.ScopedTransport("drop-disc")

		if err := scoped.Send(context.Background(), &raftpb.Message{
			Type:  raftpb.MsgHeartbeat.Enum(),
			From:  proto.Uint64(1),
			To:    proto.Uint64(2),
			Term:  proto.Uint64(1),
			Index: proto.Uint64(0),
		}); err != nil {
			t.Fatalf("Send(warmup): %v", err)
		}
		select {
		case <-warmupRead:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for warmup frame")
		}
		<-connClosed
		// Allow loopback TCP RST to settle in the client socket.
		time.Sleep(25 * time.Millisecond)

		// Send 4 frames of 100 KiB each (> maxCoalesceBytes = 256 KiB total)
		// so coalescing + carryover + write/reconnect failure accounting are
		// all exercised when the peer is gone.
		const burst = 4
		payload := bytes.Repeat([]byte("d"), 100<<10)
		for i := uint64(1); i <= burst; i++ {
			if err := scoped.Send(context.Background(), &raftpb.Message{
				Type:    raftpb.MsgApp.Enum(),
				From:    proto.Uint64(1),
				To:      proto.Uint64(2),
				Term:    proto.Uint64(1),
				Index:   proto.Uint64(i),
				Context: payload,
			}); err != nil {
				t.Fatalf("Send(%d): %v", i, err)
			}
		}

		deadline := time.Now().Add(5 * time.Second)
		for cli.Stats().Dropped < burst {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %d dropped frames: stats=%+v", burst, cli.Stats())
			}
			time.Sleep(10 * time.Millisecond)
		}
		// Give peerWriteLoop a moment to confirm no extra phantom drops occur.
		time.Sleep(30 * time.Millisecond)
		st := cli.Stats()
		if st.Sent != burst+1 {
			t.Fatalf("Sent = %d, want %d", st.Sent, burst+1)
		}
		if st.Dropped != burst {
			t.Fatalf("Dropped = %d, want exact %d (stats=%+v)", st.Dropped, burst, st)
		}
		if st.Reconnects == 0 {
			t.Fatalf("Reconnects = 0, want >= 1")
		}
	})
}

func BenchmarkTCPTransport_SendBurst(b *testing.B) {
	const payloadBytes = 1024
	payload := bytes.Repeat([]byte("x"), payloadBytes)
	msg := &raftpb.Message{
		Type:    raftpb.MsgApp.Enum(),
		From:    proto.Uint64(1),
		To:      proto.Uint64(2),
		Term:    proto.Uint64(1),
		Index:   proto.Uint64(1),
		Context: payload,
	}

	for _, burstSize := range []int{1, 16, 64} {
		b.Run(fmt.Sprintf("burst=%d", burstSize), func(b *testing.B) {
			var (
				delivered  atomic.Int64
				wantTarget atomic.Int64
				burstDone  = make(chan struct{}, 1)
			)

			dst, err := tcp.NewTCPTransport(tcp.TCPConfig{
				ListenAddr: "127.0.0.1:0",
			})
			if err != nil {
				b.Fatalf("NewTCPTransport(dst): %v", err)
			}
			defer func() { _ = dst.Close() }()
			dst.ScopedTransport("bench").Register(2, func(_ context.Context, _ *raftpb.Message) error {
				if delivered.Add(1) == wantTarget.Load() {
					burstDone <- struct{}{}
				}
				return nil
			})

			src, err := tcp.NewTCPTransport(tcp.TCPConfig{
				ListenAddr: "127.0.0.1:0",
			})
			if err != nil {
				b.Fatalf("NewTCPTransport(src): %v", err)
			}
			defer func() { _ = src.Close() }()
			src.AddPeer(2, dst.Addr())
			scoped := src.ScopedTransport("bench")
			ctx := context.Background()

			// Warm up persistent TCP connection before timing.
			wantTarget.Store(1)
			if err := scoped.Send(ctx, msg); err != nil {
				b.Fatalf("warmup Send: %v", err)
			}
			<-burstDone

			b.ReportAllocs()
			b.SetBytes(int64(burstSize * payloadBytes))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				target := delivered.Load() + int64(burstSize)
				wantTarget.Store(target)
				for j := 0; j < burstSize; j++ {
					if err := scoped.Send(ctx, msg); err != nil {
						b.Fatalf("Send: %v", err)
					}
				}
				<-burstDone
			}
			b.StopTimer()

			if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
				b.ReportMetric(float64(int64(burstSize)*int64(b.N))/elapsed, "frames/s")
			}
			if dropped := src.Stats().Dropped; dropped != 0 {
				b.Fatalf("unexpected dropped frames during benchmark: %d", dropped)
			}
		})
	}
}

type rotatingTestCA struct {
	cert   *x509.Certificate
	key    ed25519.PrivateKey
	caPEM  []byte
	serial atomic.Int64
}

func newRotatingTestCA(t testing.TB) *rotatingTestCA {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "tcp-test-ca"},
		NotBefore:             now,
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	ca := &rotatingTestCA{
		cert:  caCert,
		key:   priv,
		caPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
	ca.serial.Store(1000)
	return ca
}

func (c *rotatingTestCA) issue(t testing.TB, role tlsconfig.Role, id string) (certPEM, keyPEM []byte, serial *big.Int) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	serial = big.NewInt(c.serial.Add(1))
	u, err := url.Parse(tlsconfig.FormatRoleURI(role, id))
	if err != nil {
		t.Fatalf("parse role URI: %v", err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: id},
		NotBefore:    now,
		NotAfter:     now.Add(2 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
		URIs:         []*url.URL{u},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, c.cert, pub, c.key)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
		serial
}

func writePEMAtomic(t testing.TB, path string, data []byte) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatalf("rename %s -> %s: %v", tmp, path, err)
	}
}

func TestTCPTransport_mTLSReconnectAfterCertRotation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	dir := t.TempDir()
	ca := newRotatingTestCA(t)
	caPath := filepath.Join(dir, "ca.pem")
	writePEMAtomic(t, caPath, ca.caPEM)

	nodeIDs := []uint64{1, 2, 3}
	certPaths := make(map[uint64]string)
	keyPaths := make(map[uint64]string)
	bundles := make(map[uint64]*tlsconfig.DynamicCertBundle)
	transports := make(map[uint64]*tcp.TCPTransport)

	for _, id := range nodeIDs {
		cPEM, kPEM, _ := ca.issue(t, tlsconfig.RoleNode, fmt.Sprintf("node-%d", id))
		cp := filepath.Join(dir, fmt.Sprintf("node-%d.crt", id))
		kp := filepath.Join(dir, fmt.Sprintf("node-%d.key", id))
		writePEMAtomic(t, cp, cPEM)
		writePEMAtomic(t, kp, kPEM)
		certPaths[id] = cp
		keyPaths[id] = kp

		b, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
			CertFile:            cp,
			KeyFile:             kp,
			CAFile:              caPath,
			RequireClientCert:   true,
			ReloadCheckInterval: 20 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewDynamicCertBundle(%d): %v", id, err)
		}
		bundles[id] = b
		defer func(b *tlsconfig.DynamicCertBundle) { _ = b.Close() }(b)

		tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr:    "127.0.0.1:0",
			SendQueueSize: 256,
			DialTimeout:   time.Second,
			WriteTimeout:  2 * time.Second,
			TLSConfig: b.ServerTLSConfig(tlsconfig.ServerOptions{
				AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
			}),
			GetClientTLSConfig: func(addr string) (*tls.Config, error) {
				return b.ClientTLSConfigForAddr(addr, tlsconfig.ClientOptions{
					AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
				})
			},
			PeerAuthorizer: tcp.RolePeerAuthorizer(tlsconfig.RoleNode),
		})
		if err != nil {
			t.Fatalf("NewTCPTransport(%d): %v", id, err)
		}
		transports[id] = tr
		defer func(tr *tcp.TCPTransport) { _ = tr.Close() }(tr)
	}
	for _, fromID := range nodeIDs {
		for _, toID := range nodeIDs {
			if fromID != toID {
				transports[fromID].AddPeer(toID, transports[toID].Addr())
			}
		}
	}

	router := newMultiListenerRouter(transports, "p-rot/e1")
	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:  "p-rot",
		Epoch:        1,
		NodeIDs:      nodeIDs,
		Transport:    router,
		TickInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClusterLoglet: %v", err)
	}
	defer func() { _ = sk.Close() }()

	if _, err := sk.WaitLeader(ctx); err != nil {
		t.Fatalf("WaitLeader: %v", err)
	}

	// Phase 1: Propose 15 entries under initial certificates.
	const totalProposals = 45
	propose := func(i int) {
		t.Helper()
		if _, err := sk.Append(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "p-rot", Epoch: 1, Index: 1},
			IdempotencyKey: fmt.Sprintf("rot-k-%d", i),
			Payload:        []byte(fmt.Sprintf("rot-v-%d", i)),
		}); err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
	}
	for i := 1; i <= 15; i++ {
		propose(i)
	}

	// Phase 2: Rotate all 3 nodes' certificates atomically on disk while Raft is live.
	wantSerials := make(map[uint64]*big.Int)
	for _, id := range nodeIDs {
		cPEM, kPEM, ser := ca.issue(t, tlsconfig.RoleNode, fmt.Sprintf("node-%d", id))
		wantSerials[id] = ser
		writePEMAtomic(t, certPaths[id], cPEM)
		writePEMAtomic(t, keyPaths[id], kPEM)
	}
	deadline := time.Now().Add(3 * time.Second)
	for _, id := range nodeIDs {
		for bundles[id].CurrentLeaf().SerialNumber.Cmp(wantSerials[id]) != 0 {
			if time.Now().After(deadline) {
				t.Fatalf("node %d did not hot-reload cert in time", id)
			}
			time.Sleep(15 * time.Millisecond)
		}
	}

	// Propose 15 entries while existing TCP/TLS connections are still alive (zero dropped connections!).
	for i := 16; i <= 30; i++ {
		propose(i)
	}

	// Phase 3: Force link drops and reconnects across all peers so new mTLS 1.3
	// handshakes run using the rotated certificates!
	for _, fromID := range nodeIDs {
		for _, toID := range nodeIDs {
			if fromID != toID {
				transports[fromID].RemovePeer(toID)
			}
		}
	}
	for _, fromID := range nodeIDs {
		for _, toID := range nodeIDs {
			if fromID != toID {
				transports[fromID].AddPeer(toID, transports[toID].Addr())
			}
		}
	}

	// Verify fresh dials to each node present the rotated certificate serial number.
	for _, id := range nodeIDs {
		probeCfg, err := bundles[1].ClientTLSConfigForAddr(transports[id].Addr(), tlsconfig.ClientOptions{
			AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
		})
		if err != nil {
			t.Fatalf("ClientTLSConfigForAddr(%d): %v", id, err)
		}
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", transports[id].Addr(), probeCfg)
		if err != nil {
			t.Fatalf("post-rotation dial to node %d: %v", id, err)
		}
		gotSer := conn.ConnectionState().PeerCertificates[0].SerialNumber
		ver := conn.ConnectionState().Version
		_ = conn.Close()
		if ver != tls.VersionTLS13 {
			t.Fatalf("node %d negotiated TLS version 0x%x, want TLS 1.3", id, ver)
		}
		if gotSer.Cmp(wantSerials[id]) != 0 {
			t.Fatalf("node %d cert serial = %s, want rotated %s", id, gotSer, wantSerials[id])
		}
	}

	// Phase 4: Propose final 15 entries over the reconnected rotated-cert mTLS 1.3 links.
	for i := 31; i <= totalProposals; i++ {
		propose(i)
	}

	recs, err := sk.ReadRange(ctx, 1, 0)
	if err != nil {
		t.Fatalf("ReadRange: %v", err)
	}
	if len(recs) != totalProposals {
		t.Fatalf("committed record count = %d, want %d (0 lost proposals)", len(recs), totalProposals)
	}
	for i, rec := range recs {
		want := fmt.Sprintf("rot-v-%d", i+1)
		if string(rec.Payload) != want {
			t.Fatalf("rec[%d] payload = %q, want %q", i, rec.Payload, want)
		}
	}
}

func BenchmarkTCPTransport_PlaintextVsMTLS13(b *testing.B) {
	const payloadBytes = 1024
	payload := bytes.Repeat([]byte("m"), payloadBytes)
	msg := &raftpb.Message{
		Type:    raftpb.MsgApp.Enum(),
		From:    proto.Uint64(1),
		To:      proto.Uint64(2),
		Term:    proto.Uint64(1),
		Index:   proto.Uint64(1),
		Context: payload,
	}

	dir := b.TempDir()
	ca := newRotatingTestCA(b)
	caPath := filepath.Join(dir, "ca.pem")
	writePEMAtomic(b, caPath, ca.caPEM)
	makeBundle := func(id string) *tlsconfig.DynamicCertBundle {
		cPEM, kPEM, _ := ca.issue(b, tlsconfig.RoleNode, id)
		cp := filepath.Join(dir, id+".crt")
		kp := filepath.Join(dir, id+".key")
		writePEMAtomic(b, cp, cPEM)
		writePEMAtomic(b, kp, kPEM)
		bundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
			CertFile:            cp,
			KeyFile:             kp,
			CAFile:              caPath,
			RequireClientCert:   true,
			ReloadCheckInterval: -1,
		})
		if err != nil {
			b.Fatalf("NewDynamicCertBundle(%s): %v", id, err)
		}
		return bundle
	}
	srvBundle := makeBundle("bench-srv")
	defer func() { _ = srvBundle.Close() }()
	cliBundle := makeBundle("bench-cli")
	defer func() { _ = cliBundle.Close() }()

	modes := []struct {
		name string
		mtls bool
	}{
		{name: "plaintext", mtls: false},
		{name: "mtls13", mtls: true},
	}

	for _, mode := range modes {
		for _, burstSize := range []int{1, 16, 64} {
			b.Run(fmt.Sprintf("%s/burst=%d", mode.name, burstSize), func(b *testing.B) {
				var (
					delivered  atomic.Int64
					wantTarget atomic.Int64
					handshakes atomic.Int64
					burstDone  = make(chan struct{}, 1)
				)

				dstCfg := tcp.TCPConfig{ListenAddr: "127.0.0.1:0"}
				srcCfg := tcp.TCPConfig{ListenAddr: "127.0.0.1:0"}
				if mode.mtls {
					srvTLS := srvBundle.ServerTLSConfig(tlsconfig.ServerOptions{
						AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
					})
					origGetCfg := srvTLS.GetConfigForClient
					srvTLS.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
						handshakes.Add(1)
						return origGetCfg(hello)
					}
					dstCfg.TLSConfig = srvTLS
					dstCfg.PeerAuthorizer = tcp.RolePeerAuthorizer(tlsconfig.RoleNode)
					srcCfg.GetClientTLSConfig = func(addr string) (*tls.Config, error) {
						return cliBundle.ClientTLSConfigForAddr(addr, tlsconfig.ClientOptions{
							AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
						})
					}
				}

				dst, err := tcp.NewTCPTransport(dstCfg)
				if err != nil {
					b.Fatalf("NewTCPTransport(dst): %v", err)
				}
				defer func() { _ = dst.Close() }()
				dst.ScopedTransport("bench").Register(2, func(_ context.Context, _ *raftpb.Message) error {
					if delivered.Add(1) == wantTarget.Load() {
						burstDone <- struct{}{}
					}
					return nil
				})

				src, err := tcp.NewTCPTransport(srcCfg)
				if err != nil {
					b.Fatalf("NewTCPTransport(src): %v", err)
				}
				defer func() { _ = src.Close() }()
				src.AddPeer(2, dst.Addr())
				scoped := src.ScopedTransport("bench")
				ctx := context.Background()

				// Warm up persistent TCP/TLS connection before timing.
				wantTarget.Store(1)
				if err := scoped.Send(ctx, msg); err != nil {
					b.Fatalf("warmup Send: %v", err)
				}
				select {
				case <-burstDone:
				case <-time.After(5 * time.Second):
					b.Fatalf("warmup timed out (src=%+v dst=%+v)", src.Stats(), dst.Stats())
				}
				warmHandshakes := handshakes.Load()

				b.ReportAllocs()
				b.SetBytes(int64(burstSize * payloadBytes))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					target := delivered.Load() + int64(burstSize)
					wantTarget.Store(target)
					for j := 0; j < burstSize; j++ {
						if err := scoped.Send(ctx, msg); err != nil {
							b.Fatalf("Send: %v", err)
						}
					}
					<-burstDone
				}
				b.StopTimer()

				if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
					b.ReportMetric(float64(int64(burstSize)*int64(b.N))/elapsed, "frames/s")
				}
				if mode.mtls {
					extraHandshakes := handshakes.Load() - warmHandshakes
					b.ReportMetric(float64(extraHandshakes), "handshakes")
					if extraHandshakes != 0 {
						b.Fatalf("expected 0 per-frame TLS handshakes on persistent connection, got %d", extraHandshakes)
					}
				}
				if dropped := src.Stats().Dropped; dropped != 0 {
					b.Fatalf("unexpected dropped frames during benchmark: %d", dropped)
				}
			})
		}
	}
}
