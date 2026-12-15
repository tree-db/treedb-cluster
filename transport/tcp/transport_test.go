package tcp_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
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

	"github.com/tree-db/treedb-cluster/loglet/safekeeper"
	"github.com/tree-db/treedb-cluster/transport/tcp"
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
