package tcp_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/transport/tcp"
)

// wanLinkProxy models a shared bottleneck WAN link over real loopback TCP
// connections: all TCP connections (single-lane or dual-lane Express+Bulk)
// contend for the exact same physical bandwidth pipe (with bounded router
// queueing / bufferbloat) plus symmetric one-way propagation delay (RTT = 2*oneWayDelay).
type wanLinkProxy struct {
	ln            net.Listener
	targetAddr    string
	oneWayDelay   time.Duration
	bwBytesPerSec int64
	maxQueueDelay time.Duration

	mu           sync.Mutex
	nextWireFree time.Time
	conns        map[net.Conn]struct{}

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newWANLinkProxy(tb testing.TB, targetAddr string, oneWayDelay time.Duration, bwBytesPerSec int64, maxQueueDelay time.Duration) *wanLinkProxy {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("wanLinkProxy listen: %v", err)
	}
	if maxQueueDelay <= 0 {
		maxQueueDelay = 250 * time.Millisecond
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &wanLinkProxy{
		ln:            ln,
		targetAddr:    targetAddr,
		oneWayDelay:   oneWayDelay,
		bwBytesPerSec: bwBytesPerSec,
		maxQueueDelay: maxQueueDelay,
		conns:         make(map[net.Conn]struct{}),
		ctx:           ctx,
		cancel:        cancel,
	}
	p.wg.Add(1)
	go p.acceptLoop()
	return p
}

func (p *wanLinkProxy) Addr() string {
	return p.ln.Addr().String()
}

func (p *wanLinkProxy) Close() error {
	p.cancel()
	err := p.ln.Close()
	p.mu.Lock()
	for c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
	return err
}

func (p *wanLinkProxy) track(c net.Conn) {
	p.mu.Lock()
	p.conns[c] = struct{}{}
	p.mu.Unlock()
}

func (p *wanLinkProxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
}

func (p *wanLinkProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		clientConn, err := p.ln.Accept()
		if err != nil {
			return
		}
		if tc, ok := clientConn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		p.track(clientConn)
		p.wg.Add(1)
		go func(cc net.Conn) {
			defer p.wg.Done()
			p.handleConn(cc)
		}(clientConn)
	}
}

type wanPacket struct {
	deliverAt time.Time
	data      []byte
}

// reserveForwardSlot reserves transmission time on the shared forward WAN
// bottleneck pipe. If the simulated router queue is already at maxQueueDelay,
// the caller blocks briefly (simulating TCP backpressure on the saturated socket).
func (p *wanLinkProxy) reserveForwardSlot(n int) (deliverAt time.Time, ok bool) {
	for {
		if p.ctx.Err() != nil {
			return time.Time{}, false
		}
		now := time.Now()
		var sleepFor time.Duration

		p.mu.Lock()
		start := p.nextWireFree
		if start.Before(now) {
			start = now
		}
		queueWait := start.Sub(now)
		if queueWait >= p.maxQueueDelay {
			sleepFor = queueWait - p.maxQueueDelay/2
			if sleepFor < time.Millisecond {
				sleepFor = time.Millisecond
			}
			p.mu.Unlock()
			t := time.NewTimer(sleepFor)
			select {
			case <-t.C:
			case <-p.ctx.Done():
				t.Stop()
				return time.Time{}, false
			}
			continue
		}
		var txDur time.Duration
		if p.bwBytesPerSec > 0 && n > 0 {
			txDur = time.Duration(float64(n) / float64(p.bwBytesPerSec) * float64(time.Second))
		}
		end := start.Add(txDur)
		p.nextWireFree = end
		p.mu.Unlock()
		return end.Add(p.oneWayDelay), true
	}
}

func (p *wanLinkProxy) handleConn(clientConn net.Conn) {
	defer func() {
		p.untrack(clientConn)
		_ = clientConn.Close()
	}()

	dialer := net.Dialer{Timeout: 2 * time.Second}
	serverConn, err := dialer.DialContext(p.ctx, "tcp", p.targetAddr)
	if err != nil {
		return
	}
	if tc, ok := serverConn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	p.track(serverConn)
	defer func() {
		p.untrack(serverConn)
		_ = serverConn.Close()
	}()

	var wg sync.WaitGroup
	wg.Add(2)

	// Forward direction: client -> server (shared bottleneck + oneWayDelay).
	go func() {
		defer wg.Done()
		p.pipeDelayed(clientConn, serverConn, true)
		_ = serverConn.Close()
	}()

	// Reverse direction: server -> client (oneWayDelay propagation).
	go func() {
		defer wg.Done()
		p.pipeDelayed(serverConn, clientConn, false)
		_ = clientConn.Close()
	}()

	wg.Wait()
}

func (p *wanLinkProxy) pipeDelayed(src, dstConn net.Conn, rateLimited bool) {
	pktCh := make(chan wanPacket, 256)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for pkt := range pktCh {
			if wait := time.Until(pkt.deliverAt); wait > 0 {
				t := time.NewTimer(wait)
				select {
				case <-t.C:
				case <-p.ctx.Done():
					t.Stop()
					return
				}
			}
			data := pkt.data
			for len(data) > 0 {
				n, err := dstConn.Write(data)
				if err != nil {
					return
				}
				data = data[n:]
			}
		}
	}()

	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			var deliverAt time.Time
			if rateLimited {
				var ok bool
				deliverAt, ok = p.reserveForwardSlot(n)
				if !ok {
					break
				}
			} else {
				deliverAt = time.Now().Add(p.oneWayDelay)
			}
			cp := make([]byte, n)
			copy(cp, buf[:n])
			select {
			case pktCh <- wanPacket{deliverAt: deliverAt, data: cp}:
			case <-writerDone:
				close(pktCh)
				return
			case <-p.ctx.Done():
				close(pktCh)
				<-writerDone
				return
			}
		}
		if err != nil {
			break
		}
	}
	close(pktCh)
	<-writerDone
}

func TestClassifyRaftMessage(t *testing.T) {
	controlTypes := []raftpb.MessageType{
		raftpb.MsgHeartbeat,
		raftpb.MsgHeartbeatResp,
		raftpb.MsgReadIndex,
		raftpb.MsgReadIndexResp,
		raftpb.MsgVote,
		raftpb.MsgVoteResp,
		raftpb.MsgPreVote,
		raftpb.MsgPreVoteResp,
		raftpb.MsgTransferLeader,
		raftpb.MsgTimeoutNow,
	}
	for _, mt := range controlTypes {
		msg := &raftpb.Message{Type: mt.Enum()}
		if got := tcp.ClassifyRaftMessage(msg); got != tcp.ClassControl {
			t.Fatalf("ClassifyRaftMessage(%v) = %v, want %v", mt, got, tcp.ClassControl)
		}
	}

	// Small OLTP MsgProp / MsgApp / MsgAppResp (<= 64 KiB).
	exact64K := &raftpb.Message{
		Type: raftpb.MsgApp.Enum(),
		Entries: []*raftpb.Entry{
			{Data: make([]byte, 64<<10)},
		},
	}
	if got := tcp.ClassifyRaftMessage(exact64K); got != tcp.ClassOLTP {
		t.Fatalf("ClassifyRaftMessage(MsgApp 64KiB) = %v, want %v", got, tcp.ClassOLTP)
	}

	smallProp := &raftpb.Message{
		Type: raftpb.MsgProp.Enum(),
		Entries: []*raftpb.Entry{
			{Data: make([]byte, 4<<10)},
		},
	}
	if got := tcp.ClassifyRaftMessage(smallProp); got != tcp.ClassOLTP {
		t.Fatalf("ClassifyRaftMessage(MsgProp 4KiB) = %v, want %v", got, tcp.ClassOLTP)
	}

	appResp := &raftpb.Message{Type: raftpb.MsgAppResp.Enum()}
	if got := tcp.ClassifyRaftMessage(appResp); got != tcp.ClassOLTP {
		t.Fatalf("ClassifyRaftMessage(MsgAppResp) = %v, want %v", got, tcp.ClassOLTP)
	}

	// Large MsgApp (> 64 KiB) and MsgSnap must classify as ClassBulk.
	largeApp := &raftpb.Message{
		Type: raftpb.MsgApp.Enum(),
		Entries: []*raftpb.Entry{
			{Data: make([]byte, (64<<10)+1)},
		},
	}
	if got := tcp.ClassifyRaftMessage(largeApp); got != tcp.ClassBulk {
		t.Fatalf("ClassifyRaftMessage(MsgApp 64KiB+1) = %v, want %v", got, tcp.ClassBulk)
	}

	snap := &raftpb.Message{
		Type:     raftpb.MsgSnap.Enum(),
		Snapshot: &raftpb.Snapshot{Data: make([]byte, 1024)},
	}
	if got := tcp.ClassifyRaftMessage(snap); got != tcp.ClassBulk {
		t.Fatalf("ClassifyRaftMessage(MsgSnap) = %v, want %v", got, tcp.ClassBulk)
	}
}

func TestBulkPacer_CongestionBackoff(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 1, ExactTime: true}, func(h *dsttest.Harness) {
		markPacer := h.Sometimes("pacer_backoff_and_recovery")
		h.Host("pacer", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			const maxRate int64 = 10 << 20 // 10 MiB/s

			pacer := tcp.NewBulkPacer(tcp.BulkPacerConfig{
				MaxBytesPerSec: maxRate,
				BurstBytes:     64 << 10,
				World:          w,
			})
			if pacer.ChunkSize() > 64<<10 || pacer.ChunkSize() <= 0 {
				h.Failf("ChunkSize = %d, want in (0, 64KiB]", pacer.ChunkSize())
				return
			}

			// 1. Verify token-bucket pacing accuracy: 5 MiB at 10 MiB/s takes ~500ms.
			start := w.Now()
			for i := 0; i < 80; i++ { // 80 * 64 KiB = 5 MiB
				if err := pacer.Wait(ctx, 64<<10); err != nil {
					h.Failf("Wait(%d): %v", i, err)
					return
				}
			}
			elapsed := w.Now().Sub(start)
			if elapsed < 450*time.Millisecond || elapsed > 560*time.Millisecond {
				h.Failf("5 MiB at 10 MiB/s took %v, want ~500ms", elapsed)
				return
			}

			// 2. Establish baseline EWMA RTT = 50ms.
			for i := 0; i < 6; i++ {
				pacer.ObserveControlRTT(50 * time.Millisecond)
			}
			st := pacer.Stats()
			if st.EffectiveBytesPerSec != maxRate {
				h.Failf("baseline EffectiveBytesPerSec = %d, want %d", st.EffectiveBytesPerSec, maxRate)
				return
			}
			if st.BaselineRTT < 45*time.Millisecond || st.BaselineRTT > 55*time.Millisecond {
				h.Failf("BaselineRTT = %v, want ~50ms", st.BaselineRTT)
				return
			}

			// 3. Inject >2x baseline RTT spikes (125ms, 130ms, 140ms) -> dynamic backoff.
			pacer.ObserveControlRTT(125 * time.Millisecond)
			afterOne := pacer.EffectiveBytesPerSec()
			if afterOne >= maxRate {
				h.Failf("expected backoff after 2.5x RTT spike, rate still %d", afterOne)
				return
			}
			pacer.ObserveControlRTT(130 * time.Millisecond)
			pacer.ObserveControlRTT(140 * time.Millisecond)

			backedOff := pacer.Stats()
			if backedOff.CongestionEvents < 3 {
				h.Failf("CongestionEvents = %d, want >= 3", backedOff.CongestionEvents)
				return
			}
			if backedOff.EffectiveBytesPerSec > maxRate/4 {
				h.Failf("backed-off EffectiveBytesPerSec = %d, want <= %d", backedOff.EffectiveBytesPerSec, maxRate/4)
				return
			}
			if backedOff.BaselineRTT > 60*time.Millisecond {
				h.Failf("BaselineRTT poisoned during congestion: %v", backedOff.BaselineRTT)
				return
			}

			// Verify Wait honors the backed-off rate (1 MiB at <= 2.5 MiB/s takes >= 350ms).
			t1 := w.Now()
			for i := 0; i < 16; i++ {
				if err := pacer.Wait(ctx, 64<<10); err != nil {
					h.Failf("backed-off Wait(%d): %v", i, err)
					return
				}
			}
			backedDur := w.Now().Sub(t1)
			if backedDur < 350*time.Millisecond {
				h.Failf("1 MiB while backed off took only %v, expected >= 350ms", backedDur)
				return
			}

			// 4. Smooth recovery when control RTT returns to normal (~50ms).
			prevRate := backedOff.EffectiveBytesPerSec
			sawIntermediate := false
			for i := 0; i < 12; i++ {
				pacer.ObserveControlRTT(50 * time.Millisecond)
				cur := pacer.EffectiveBytesPerSec()
				if cur < prevRate {
					h.Failf("rate regressed during recovery step %d: %d < %d", i, cur, prevRate)
					return
				}
				if cur > backedOff.EffectiveBytesPerSec && cur < maxRate {
					sawIntermediate = true
				}
				prevRate = cur
			}
			if !sawIntermediate {
				h.Failf("expected smooth multi-step recovery, jumped directly from %d to %d", backedOff.EffectiveBytesPerSec, prevRate)
				return
			}
			if prevRate != maxRate {
				h.Failf("rate did not recover to maxRate: got %d want %d", prevRate, maxRate)
				return
			}

			// 5. Context cancellation aborts Wait cleanly.
			cancelCtx, cancel := dst.WithTimeout(w, ctx, 5*time.Millisecond)
			defer cancel()
			// Drain burst first then expect deadline exceeded on large wait.
			_ = pacer.Wait(cancelCtx, 64<<10)
			if err := pacer.Wait(cancelCtx, 512<<10); !errors.Is(err, context.DeadlineExceeded) {
				h.Failf("Wait with tight timeout err = %v, want DeadlineExceeded", err)
				return
			}
			markPacer()
		})
	})
}

func TestWANMux_BulkSnapshotFloodZeroHeartbeatStarvation(t *testing.T) {
	const (
		oneWayDelay       = 50 * time.Millisecond // 100ms RTT link
		linkBWBytesPerSec = 64 << 20              // 64 MiB/s rate-limited WAN link
		maxBulkRate       = 44 << 20              // 44 MiB/s paced bulk leaving headroom for 200 groups
		totalBulkBytes    = 128 << 20             // 128 MiB snapshot flood
		bulkFrameBytes    = 64 << 10              // 64 KiB snapshot frames
		numRaftGroups     = 200
		hbInterval        = 10 * time.Millisecond
		electionDeadline  = 150 * time.Millisecond
		maxControlJitter  = 15 * time.Millisecond
	)

	receiver, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:     "127.0.0.1:0",
		EnableWANLanes: true,
		SendQueueSize:  4096,
		ReadTimeout:    10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(receiver): %v", err)
	}
	defer func() { _ = receiver.Close() }()

	proxy := newWANLinkProxy(t, receiver.Addr(), oneWayDelay, linkBWBytesPerSec, 150*time.Millisecond)
	defer func() { _ = proxy.Close() }()

	sender, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:         "127.0.0.1:0",
		EnableWANLanes:     true,
		MaxBulkBytesPerSec: maxBulkRate,
		SendQueueSize:      4096,
		ControlQueueSize:   8192,
		BulkQueueSize:      4096,
		WriteTimeout:       10 * time.Second,
		ReadTimeout:        10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(sender): %v", err)
	}
	defer func() { _ = sender.Close() }()

	sender.AddPeer(2, proxy.Addr())

	var (
		hbMu            sync.Mutex
		jitters         []time.Duration
		lastRecvByGroup = make([]time.Time, numRaftGroups)
		missedDeadlines atomic.Int64
		hbReceived      atomic.Int64
		bulkBytesRecv   atomic.Int64
		bulkDone        = make(chan struct{})
	)
	var bulkDoneOnce sync.Once

	for g := 0; g < numRaftGroups; g++ {
		groupIdx := g
		groupKey := fmt.Sprintf("grp-%03d", g)
		receiver.ScopedTransport(groupKey).Register(2, func(_ context.Context, msg *raftpb.Message) error {
			now := time.Now()
			if msg.GetType() == raftpb.MsgHeartbeat {
				if len(msg.Context) == 8 {
					sentNs := int64(binary.BigEndian.Uint64(msg.Context))
					oneWay := now.Sub(time.Unix(0, sentNs))
					jitter := oneWay - oneWayDelay
					if jitter < 0 {
						jitter = 0
					}
					hbMu.Lock()
					if !lastRecvByGroup[groupIdx].IsZero() {
						if gap := now.Sub(lastRecvByGroup[groupIdx]); gap > electionDeadline {
							missedDeadlines.Add(1)
						}
					}
					lastRecvByGroup[groupIdx] = now
					jitters = append(jitters, jitter)
					hbMu.Unlock()
					hbReceived.Add(1)
				}
				return nil
			}
			if msg.GetType() == raftpb.MsgSnap {
				got := bulkBytesRecv.Add(int64(len(msg.GetSnapshot().GetData())))
				if got >= totalBulkBytes {
					bulkDoneOnce.Do(func() { close(bulkDone) })
				}
			}
			return nil
		})
	}

	// Warm up Express socket so connection handshake latency isn't counted as queueing jitter.
	ctx := context.Background()
	warmCh := make(chan struct{}, 1)
	receiver.ScopedTransport("warmup").Register(2, func(_ context.Context, _ *raftpb.Message) error {
		select {
		case warmCh <- struct{}{}:
		default:
		}
		return nil
	})
	_ = sender.ScopedTransport("warmup").Send(ctx, &raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(),
		From: proto.Uint64(1),
		To:   proto.Uint64(2),
		Term: proto.Uint64(1),
	})
	select {
	case <-warmCh:
	case <-time.After(3 * time.Second):
		t.Fatal("express lane warmup timed out")
	}

	// Start 10ms ClassControl heartbeats for all 200 Raft groups concurrently.
	stopHB := make(chan struct{})
	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		ticker := time.NewTicker(hbInterval)
		defer ticker.Stop()
		scoped := make([]interface {
			Send(context.Context, *raftpb.Message) error
		}, numRaftGroups)
		for g := 0; g < numRaftGroups; g++ {
			scoped[g] = sender.ScopedTransport(fmt.Sprintf("grp-%03d", g))
		}
		var seq uint64
		for {
			select {
			case <-stopHB:
				return
			case <-ticker.C:
				seq++
				var ts [8]byte
				binary.BigEndian.PutUint64(ts[:], uint64(time.Now().UnixNano()))
				for g := 0; g < numRaftGroups; g++ {
					payload := make([]byte, 8)
					copy(payload, ts[:])
					_ = scoped[g].Send(ctx, &raftpb.Message{
						Type:    raftpb.MsgHeartbeat.Enum(),
						From:    proto.Uint64(1),
						To:      proto.Uint64(2),
						Term:    proto.Uint64(1),
						Index:   proto.Uint64(seq),
						Context: payload,
					})
				}
			}
		}
	}()

	// Saturate ClassBulk with 128 MiB of snapshot frames (2048 x 64 KiB).
	bulkScoped := sender.ScopedTransport("grp-000")
	snapChunk := bytes.Repeat([]byte("S"), bulkFrameBytes)
	const numFrames = totalBulkBytes / bulkFrameBytes
	for i := 0; i < numFrames; i++ {
		for {
			// Avoid overflowing sender BulkQueueSize faster than paced drain so all 128 MiB actually ship.
			stBefore := sender.Stats().BulkDropped
			_ = bulkScoped.Send(ctx, &raftpb.Message{
				Type: raftpb.MsgSnap.Enum(),
				From: proto.Uint64(1),
				To:   proto.Uint64(2),
				Term: proto.Uint64(1),
				Snapshot: &raftpb.Snapshot{
					Data: snapChunk,
					Metadata: &raftpb.SnapshotMetadata{
						Index: proto.Uint64(uint64(i + 1)),
						Term:  proto.Uint64(1),
					},
				},
			})
			if sender.Stats().BulkDropped == stBefore {
				break
			}
			time.Sleep(1 * time.Millisecond)
		}
	}

	select {
	case <-bulkDone:
	case <-time.After(20 * time.Second):
		t.Fatalf("timed out waiting for 128 MiB bulk flood: received=%d/%d stats=%+v",
			bulkBytesRecv.Load(), totalBulkBytes, sender.Stats())
	}

	close(stopHB)
	hbWG.Wait()

	// Verify metrics.
	hbMu.Lock()
	sortedJitters := append([]time.Duration(nil), jitters...)
	hbMu.Unlock()
	if len(sortedJitters) < numRaftGroups*5 {
		t.Fatalf("too few heartbeats received during bulk flood: %d", len(sortedJitters))
	}
	sort.Slice(sortedJitters, func(i, j int) bool { return sortedJitters[i] < sortedJitters[j] })
	p50 := sortedJitters[len(sortedJitters)*50/100]
	p95 := sortedJitters[len(sortedJitters)*95/100]
	p99 := sortedJitters[len(sortedJitters)*99/100]
	maxJ := sortedJitters[len(sortedJitters)-1]

	sStats := sender.Stats()
	rStats := receiver.Stats()
	t.Logf("128MiB bulk flood + 200 Raft groups @ 100ms RTT: hbRecv=%d p50=%v p95=%v p99=%v max=%v missedDeadlines=%d senderStats=%+v",
		len(sortedJitters), p50, p95, p99, maxJ, missedDeadlines.Load(), sStats)

	if missed := missedDeadlines.Load(); missed != 0 {
		t.Fatalf("missed %d election deadlines (> %v) during 128 MiB bulk flood", missed, electionDeadline)
	}
	if p99 >= maxControlJitter {
		t.Fatalf("ClassControl p99 queueing jitter = %v, want < %v (p50=%v p95=%v max=%v)", p99, maxControlJitter, p50, p95, maxJ)
	}
	if sStats.ControlDropped != 0 {
		t.Fatalf("ControlDropped = %d, want 0", sStats.ControlDropped)
	}
	if rStats.DecodeErrors != 0 {
		t.Fatalf("receiver DecodeErrors = %d, want 0", rStats.DecodeErrors)
	}
}

func TestWANMux_RangeStreamPacedWithSharedBulkPacer(t *testing.T) {
	r1Bounds := replication.RangeBounds{StartKey: []byte("k00"), EndKey: []byte("k10")}
	r2Bounds := replication.RangeBounds{StartKey: []byte("k10"), EndKey: []byte("k20")}
	srcDB, hr1, hr2 := seedTestSharedRangeDB(t, filepath.Join(t.TempDir(), "src"), r1Bounds, r2Bounds, 256, 4, 4096)
	defer func() { _ = srcDB.Close() }()
	dstDB, _, _ := seedTestSharedRangeDB(t, filepath.Join(t.TempDir(), "dst"), r1Bounds, r2Bounds, 0, 4, 64)
	defer func() { _ = dstDB.Close() }()

	provider := &testRangeProvider{
		db: srcDB,
		entries: map[string]*testHostedRange{
			"range-1": hr1,
			"range-2": hr2,
		},
	}

	const maxBulkRate = 2 << 20 // 2 MiB/s
	tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:         "127.0.0.1:0",
		EnableWANLanes:     true,
		MaxBulkBytesPerSec: maxBulkRate,
	})
	if err != nil {
		t.Fatalf("NewTCPTransport: %v", err)
	}
	defer func() { _ = tr.Close() }()

	pacer := tr.BulkPacer()
	if pacer == nil {
		t.Fatal("expected non-nil BulkPacer when EnableWANLanes is true")
	}

	srv, err := tcp.NewP2PRangeStreamServer(tcp.P2PRangeStreamServerConfig{
		ListenAddr: "127.0.0.1:0",
		Provider:   provider,
		BulkPacer:  pacer,
	})
	if err != nil {
		t.Fatalf("NewP2PRangeStreamServer: %v", err)
	}
	defer func() { _ = srv.Close() }()

	cli := tcp.NewP2PRangeStreamClient(tcp.P2PRangeStreamClientConfig{
		PeerAddrs: []string{srv.Addr()},
	})

	start := time.Now()
	_, err = cli.FetchAndInstall(context.Background(), srv.Addr(), tcp.RangeStreamRequest{
		PartitionID: "range-1",
		StartKey:    r1Bounds.StartKey,
		EndKey:      r1Bounds.EndKey,
		RangeEpoch:  5,
	}, dstDB, replication.RangeSnapshotCutOptions{
		Bounds:                  r1Bounds,
		UseSystemRangeNamespace: true,
	}, nil)
	if err != nil {
		t.Fatalf("FetchAndInstall: %v", err)
	}
	elapsed := time.Since(start)
	if got := countRangeKeys(t, dstDB, r1Bounds.StartKey, r1Bounds.EndKey); got != 256 {
		t.Fatalf("unexpected installed key count: %d, want 256", got)
	}
	pst := pacer.Stats()
	if pst.BytesPaced < 512<<10 {
		t.Fatalf("expected BulkPacer to pace range snapshot bytes, got BytesPaced=%d", pst.BytesPaced)
	}
	if elapsed < 250*time.Millisecond {
		t.Fatalf("paced 1MiB+ range stream completed too quickly (%v) for 2 MiB/s limit", elapsed)
	}
}

func TestWANMux_LegacyWireCompatibility(t *testing.T) {
	// WAN-enabled sender -> legacy single-lane receiver AND legacy sender -> WAN-enabled receiver.
	legacy, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:     "127.0.0.1:0",
		EnableWANLanes: false,
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(legacy): %v", err)
	}
	defer func() { _ = legacy.Close() }()

	wan, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:         "127.0.0.1:0",
		EnableWANLanes:     true,
		MaxBulkBytesPerSec: 32 << 20,
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(wan): %v", err)
	}
	defer func() { _ = wan.Close() }()

	wan.AddPeer(1, legacy.Addr())
	legacy.AddPeer(2, wan.Addr())

	var gotLegacyControl, gotLegacyOLTP, gotLegacyBulk atomic.Int32
	var gotWANControl atomic.Int32
	legacy.ScopedTransport("compat").Register(1, func(_ context.Context, msg *raftpb.Message) error {
		switch tcp.ClassifyRaftMessage(msg) {
		case tcp.ClassControl:
			gotLegacyControl.Add(1)
		case tcp.ClassOLTP:
			gotLegacyOLTP.Add(1)
		case tcp.ClassBulk:
			gotLegacyBulk.Add(1)
		}
		return nil
	})
	wan.ScopedTransport("compat").Register(2, func(_ context.Context, _ *raftpb.Message) error {
		gotWANControl.Add(1)
		return nil
	})

	ctx := context.Background()
	ws := wan.ScopedTransport("compat")
	ls := legacy.ScopedTransport("compat")
	_ = ws.Send(ctx, &raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(1)})
	_ = ws.Send(ctx, &raftpb.Message{Type: raftpb.MsgProp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Entries: []*raftpb.Entry{{Data: []byte("oltp")}}})
	_ = ws.Send(ctx, &raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Snapshot: &raftpb.Snapshot{Data: bytes.Repeat([]byte("B"), 80<<10)}})
	_ = ls.Send(ctx, &raftpb.Message{Type: raftpb.MsgHeartbeatResp.Enum(), From: proto.Uint64(1), To: proto.Uint64(2), Term: proto.Uint64(1)})

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if gotLegacyControl.Load() == 1 && gotLegacyOLTP.Load() == 1 && gotLegacyBulk.Load() == 1 && gotWANControl.Load() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if gotLegacyControl.Load() != 1 || gotLegacyOLTP.Load() != 1 || gotLegacyBulk.Load() != 1 || gotWANControl.Load() != 1 {
		t.Fatalf("compat delivery incomplete: legacy=(ctrl=%d oltp=%d bulk=%d) wan=(ctrl=%d)",
			gotLegacyControl.Load(), gotLegacyOLTP.Load(), gotLegacyBulk.Load(), gotWANControl.Load())
	}
	if legacy.Stats().DecodeErrors != 0 || wan.Stats().DecodeErrors != 0 {
		t.Fatalf("unexpected decode errors: legacy=%+v wan=%+v", legacy.Stats(), wan.Stats())
	}
}

type wanContentionResult struct {
	hbReceived        int64
	spuriousElections int64
	hbJitterP50       time.Duration
	hbJitterP99       time.Duration
	oltpCompleted     int64
	oltpTimeouts      int64
	oltpP50           time.Duration
	oltpP99           time.Duration
	bulkBytesRecv     int64
	elapsed           time.Duration
}

func runWANContentionScenario(tb testing.TB, enableWANLanes bool, maxBulkRate int64, streamBulk bool) wanContentionResult {
	tb.Helper()
	const (
		oneWayDelay        = 60 * time.Millisecond  // 120ms RTT WAN link
		linkBWBytesPerSec  = 25_000_000             // 200 Mbps WAN link (25 MB/s)
		numRaftGroups      = 500                    // 500 Raft groups sending heartbeats
		hbInterval         = 50 * time.Millisecond  // 50ms Raft heartbeat interval
		electionTimeout    = 350 * time.Millisecond // spurious election threshold
		oltpConcurrency    = 32                     // c=32 OLTP concurrent writers
		oltpTimeout        = 600 * time.Millisecond
		numSnapshotStreams = 4        // 4 concurrent 64 MiB range snapshots
		perStreamBytes     = 64 << 20 // 64 MiB each -> 256 MiB total
		bulkChunkBytes     = 64 << 10 // 64 KiB bulk frames
		idleRunDuration    = 2500 * time.Millisecond
	)

	nodeB, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:     "127.0.0.1:0",
		EnableWANLanes: enableWANLanes,
		SendQueueSize:  2048,
		ReadTimeout:    15 * time.Second,
		WriteTimeout:   15 * time.Second,
	})
	if err != nil {
		tb.Fatalf("NewTCPTransport(nodeB): %v", err)
	}
	defer func() { _ = nodeB.Close() }()

	// Symmetric WAN link proxies: A->B (200 Mbps, 60ms one-way) and B->A (200 Mbps, 60ms one-way).
	proxyAtoB := newWANLinkProxy(tb, nodeB.Addr(), oneWayDelay, linkBWBytesPerSec, 200*time.Millisecond)
	defer func() { _ = proxyAtoB.Close() }()

	nodeA, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:         "127.0.0.1:0",
		EnableWANLanes:     enableWANLanes,
		MaxBulkBytesPerSec: maxBulkRate,
		SendQueueSize:      1024,
		ControlQueueSize:   8192,
		BulkQueueSize:      1024,
		ReadTimeout:        15 * time.Second,
		WriteTimeout:       15 * time.Second,
	})
	if err != nil {
		tb.Fatalf("NewTCPTransport(nodeA): %v", err)
	}
	defer func() { _ = nodeA.Close() }()

	proxyBtoA := newWANLinkProxy(tb, nodeA.Addr(), oneWayDelay, linkBWBytesPerSec, 200*time.Millisecond)
	defer func() { _ = proxyBtoA.Close() }()

	nodeA.AddPeer(2, proxyAtoB.Addr())
	nodeB.AddPeer(1, proxyBtoA.Addr())

	var (
		hbMu              sync.Mutex
		hbJitters         []time.Duration
		lastHB            = make([]time.Time, numRaftGroups)
		spuriousElections atomic.Int64
		hbReceived        atomic.Int64

		oltpMu        sync.Mutex
		oltpLats      []time.Duration
		oltpWaiters   sync.Map // uint64 reqID -> chan time.Time
		oltpCompleted atomic.Int64
		oltpTimeouts  atomic.Int64

		bulkBytesRecv atomic.Int64
		bulkDone      = make(chan struct{})
		bulkDoneOnce  sync.Once
	)
	const totalBulkTarget = int64(numSnapshotStreams) * int64(perStreamBytes)

	// Register 500 Raft group handlers on nodeB + OLTP responder.
	bOLTP := nodeB.ScopedTransport("oltp")
	bOLTP.Register(2, func(ctx context.Context, msg *raftpb.Message) error {
		if msg.GetType() == raftpb.MsgProp {
			return bOLTP.Send(ctx, &raftpb.Message{
				Type:  raftpb.MsgAppResp.Enum(),
				From:  proto.Uint64(2),
				To:    proto.Uint64(1),
				Term:  proto.Uint64(1),
				Index: proto.Uint64(msg.GetIndex()),
			})
		}
		return nil
	})
	aOLTP := nodeA.ScopedTransport("oltp")
	aOLTP.Register(1, func(_ context.Context, msg *raftpb.Message) error {
		if msg.GetType() == raftpb.MsgAppResp {
			if chAny, ok := oltpWaiters.LoadAndDelete(msg.GetIndex()); ok {
				chAny.(chan time.Time) <- time.Now()
			}
		}
		return nil
	})

	for g := 0; g < numRaftGroups; g++ {
		idx := g
		gk := fmt.Sprintf("r-%03d", g)
		bScoped := nodeB.ScopedTransport(gk)
		bScoped.Register(2, func(ctx context.Context, msg *raftpb.Message) error {
			now := time.Now()
			if msg.GetType() == raftpb.MsgHeartbeat {
				if len(msg.Context) == 8 {
					sentNs := int64(binary.BigEndian.Uint64(msg.Context))
					j := now.Sub(time.Unix(0, sentNs)) - oneWayDelay
					if j < 0 {
						j = 0
					}
					hbMu.Lock()
					if !lastHB[idx].IsZero() && now.Sub(lastHB[idx]) > electionTimeout {
						spuriousElections.Add(1)
					}
					lastHB[idx] = now
					hbJitters = append(hbJitters, j)
					hbMu.Unlock()
					hbReceived.Add(1)
				}
				return nil
			}
			if msg.GetType() == raftpb.MsgSnap {
				if bulkBytesRecv.Add(int64(len(msg.GetSnapshot().GetData()))) >= totalBulkTarget {
					bulkDoneOnce.Do(func() { close(bulkDone) })
				}
			}
			return nil
		})
	}

	// Warm up both directions before measuring.
	ctx := context.Background()
	warmDone := make(chan time.Time, 1)
	oltpWaiters.Store(uint64(1), warmDone)
	_ = aOLTP.Send(ctx, &raftpb.Message{
		Type:    raftpb.MsgProp.Enum(),
		From:    proto.Uint64(1),
		To:      proto.Uint64(2),
		Term:    proto.Uint64(1),
		Index:   proto.Uint64(1),
		Entries: []*raftpb.Entry{{Data: []byte("warm")}},
	})
	select {
	case <-warmDone:
	case <-time.After(3 * time.Second):
		tb.Fatal("warmup OLTP round-trip timed out")
	}

	start := time.Now()
	stop := make(chan struct{})
	var bgWG sync.WaitGroup

	// 1. 500 Raft groups sending heartbeats every 50ms (staggered across 10 buckets of 50 groups every 5ms).
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		scoped := make([]interface {
			Send(context.Context, *raftpb.Message) error
		}, numRaftGroups)
		for g := 0; g < numRaftGroups; g++ {
			scoped[g] = nodeA.ScopedTransport(fmt.Sprintf("r-%03d", g))
		}
		ticker := time.NewTicker(hbInterval / 10)
		defer ticker.Stop()
		bucket := 0
		var seq uint64
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				seq++
				var ts [8]byte
				binary.BigEndian.PutUint64(ts[:], uint64(time.Now().UnixNano()))
				lo := bucket * (numRaftGroups / 10)
				hi := lo + (numRaftGroups / 10)
				for g := lo; g < hi; g++ {
					p := make([]byte, 8)
					copy(p, ts[:])
					_ = scoped[g].Send(ctx, &raftpb.Message{
						Type:    raftpb.MsgHeartbeat.Enum(),
						From:    proto.Uint64(1),
						To:      proto.Uint64(2),
						Term:    proto.Uint64(1),
						Index:   proto.Uint64(seq),
						Context: p,
					})
				}
				bucket = (bucket + 1) % 10
			}
		}
	}()

	// 2. c=32 concurrent OLTP writers measuring round-trip MsgProp -> MsgAppResp latency.
	var reqSeq atomic.Uint64
	reqSeq.Store(10)
	oltpPayload := bytes.Repeat([]byte("O"), 512)
	for c := 0; c < oltpConcurrency; c++ {
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				id := reqSeq.Add(1)
				ch := make(chan time.Time, 1)
				oltpWaiters.Store(id, ch)
				t0 := time.Now()
				_ = aOLTP.Send(ctx, &raftpb.Message{
					Type:    raftpb.MsgProp.Enum(),
					From:    proto.Uint64(1),
					To:      proto.Uint64(2),
					Term:    proto.Uint64(1),
					Index:   proto.Uint64(id),
					Entries: []*raftpb.Entry{{Data: oltpPayload}},
				})
				timer := time.NewTimer(oltpTimeout)
				select {
				case t1 := <-ch:
					timer.Stop()
					oltpMu.Lock()
					oltpLats = append(oltpLats, t1.Sub(t0))
					oltpMu.Unlock()
					oltpCompleted.Add(1)
				case <-timer.C:
					oltpWaiters.Delete(id)
					oltpMu.Lock()
					oltpLats = append(oltpLats, oltpTimeout)
					oltpMu.Unlock()
					oltpTimeouts.Add(1)
				case <-stop:
					timer.Stop()
					oltpWaiters.Delete(id)
					return
				}
			}
		}()
	}

	// 3. Four concurrent 64 MiB range snapshot streams (256 MiB total) when streamBulk=true.
	if streamBulk {
		var bulkWG sync.WaitGroup
		snapChunk := bytes.Repeat([]byte("R"), bulkChunkBytes)
		framesPerStream := perStreamBytes / bulkChunkBytes
		for s := 0; s < numSnapshotStreams; s++ {
			streamIdx := s
			bulkWG.Add(1)
			go func() {
				defer bulkWG.Done()
				bs := nodeA.ScopedTransport(fmt.Sprintf("r-%03d", streamIdx))
				for i := 0; i < framesPerStream; i++ {
					for {
						select {
						case <-stop:
							return
						default:
						}
						var prevDrops uint64
						if enableWANLanes {
							prevDrops = nodeA.Stats().BulkDropped
						} else {
							prevDrops = nodeA.Stats().Dropped
						}
						_ = bs.Send(ctx, &raftpb.Message{
							Type: raftpb.MsgSnap.Enum(),
							From: proto.Uint64(1),
							To:   proto.Uint64(2),
							Term: proto.Uint64(1),
							Snapshot: &raftpb.Snapshot{
								Data: snapChunk,
								Metadata: &raftpb.SnapshotMetadata{
									Index: proto.Uint64(uint64(i + 1)),
									Term:  proto.Uint64(1),
								},
							},
						})
						var curDrops uint64
						if enableWANLanes {
							curDrops = nodeA.Stats().BulkDropped
						} else {
							curDrops = nodeA.Stats().Dropped
						}
						if curDrops == prevDrops {
							break
						}
						time.Sleep(1 * time.Millisecond)
					}
				}
			}()
		}
		select {
		case <-bulkDone:
		case <-time.After(35 * time.Second):
		}
		close(stop)
		bulkWG.Wait()
	} else {
		time.Sleep(idleRunDuration)
		close(stop)
	}
	bgWG.Wait()
	elapsed := time.Since(start)

	// Check for any groups that stopped receiving heartbeats for > electionTimeout by the end.
	endTime := time.Now()
	hbMu.Lock()
	for g := 0; g < numRaftGroups; g++ {
		if lastHB[g].IsZero() || endTime.Sub(lastHB[g]) > electionTimeout {
			spuriousElections.Add(1)
		}
	}
	sortedHB := append([]time.Duration(nil), hbJitters...)
	hbMu.Unlock()

	oltpMu.Lock()
	sortedOLTP := append([]time.Duration(nil), oltpLats...)
	oltpMu.Unlock()

	pct := func(s []time.Duration, p int) time.Duration {
		if len(s) == 0 {
			return 0
		}
		sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
		idx := len(s) * p / 100
		if idx >= len(s) {
			idx = len(s) - 1
		}
		return s[idx]
	}

	return wanContentionResult{
		hbReceived:        hbReceived.Load(),
		spuriousElections: spuriousElections.Load(),
		hbJitterP50:       pct(sortedHB, 50),
		hbJitterP99:       pct(sortedHB, 99),
		oltpCompleted:     oltpCompleted.Load(),
		oltpTimeouts:      oltpTimeouts.Load(),
		oltpP50:           pct(sortedOLTP, 50),
		oltpP99:           pct(sortedOLTP, 99),
		bulkBytesRecv:     bulkBytesRecv.Load(),
		elapsed:           elapsed,
	}
}

func BenchmarkWANMux_ContentionBeforeAfter(b *testing.B) {
	b.Run("IdleBaseline_120msRTT_200Mbps", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			res := runWANContentionScenario(b, true, 18_000_000, false)
			b.ReportMetric(float64(res.spuriousElections), "spurious_elections")
			b.ReportMetric(float64(res.hbJitterP99.Microseconds())/1000.0, "hb_jitter_p99_ms")
			b.ReportMetric(float64(res.oltpP99.Microseconds())/1000.0, "oltp_p99_ms")
			b.Logf("IDLE: hbRecv=%d spuriousElections=%d hbJitter(p50=%v p99=%v) oltp(ok=%d to=%d p50=%v p99=%v) elapsed=%v",
				res.hbReceived, res.spuriousElections, res.hbJitterP50, res.hbJitterP99,
				res.oltpCompleted, res.oltpTimeouts, res.oltpP50, res.oltpP99, res.elapsed)
		}
	})
	b.Run("Before_SingleLane_4x64MiB_500Groups_c32OLTP", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			res := runWANContentionScenario(b, false, 0, true)
			b.ReportMetric(float64(res.spuriousElections), "spurious_elections")
			b.ReportMetric(float64(res.hbJitterP99.Microseconds())/1000.0, "hb_jitter_p99_ms")
			b.ReportMetric(float64(res.oltpP99.Microseconds())/1000.0, "oltp_p99_ms")
			b.ReportMetric(float64(res.bulkBytesRecv)/(1<<20), "bulk_mib")
			b.Logf("BEFORE (single-lane): hbRecv=%d spuriousElections=%d hbJitter(p50=%v p99=%v) oltp(ok=%d to=%d p50=%v p99=%v) bulkMiB=%.1f elapsed=%v",
				res.hbReceived, res.spuriousElections, res.hbJitterP50, res.hbJitterP99,
				res.oltpCompleted, res.oltpTimeouts, res.oltpP50, res.oltpP99, float64(res.bulkBytesRecv)/(1<<20), res.elapsed)
		}
	})
	b.Run("After_WANMuxDualLane_4x64MiB_500Groups_c32OLTP", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			idle := runWANContentionScenario(b, true, 18_000_000, false)
			res := runWANContentionScenario(b, true, 18_000_000, true)
			deltaPct := 0.0
			if idle.oltpP99 > 0 {
				deltaPct = (float64(res.oltpP99-idle.oltpP99) / float64(idle.oltpP99)) * 100.0
			}
			b.ReportMetric(float64(res.spuriousElections), "spurious_elections")
			b.ReportMetric(float64(res.hbJitterP99.Microseconds())/1000.0, "hb_jitter_p99_ms")
			b.ReportMetric(float64(res.oltpP99.Microseconds())/1000.0, "oltp_p99_ms")
			b.ReportMetric(deltaPct, "oltp_p99_delta_pct")
			b.ReportMetric(float64(res.bulkBytesRecv)/(1<<20), "bulk_mib")
			b.Logf("AFTER (WAN-mux dual-lane): hbRecv=%d spuriousElections=%d hbJitter(p50=%v p99=%v) oltp(ok=%d to=%d p50=%v p99=%v idleP99=%v delta=%.2f%%) bulkMiB=%.1f elapsed=%v",
				res.hbReceived, res.spuriousElections, res.hbJitterP50, res.hbJitterP99,
				res.oltpCompleted, res.oltpTimeouts, res.oltpP50, res.oltpP99, idle.oltpP99, deltaPct,
				float64(res.bulkBytesRecv)/(1<<20), res.elapsed)
			if res.spuriousElections != 0 {
				b.Fatalf("expected 0 spurious elections with WAN-mux dual-lane, got %d", res.spuriousElections)
			}
			if deltaPct >= 10.0 {
				b.Fatalf("expected <10%% OLTP p99 delta, got %.2f%% (idle=%v contended=%v)", deltaPct, idle.oltpP99, res.oltpP99)
			}
		}
	})
}
