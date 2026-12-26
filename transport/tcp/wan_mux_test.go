package tcp_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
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
	)
	// Non-race builds enforce the strict <15ms ClassControl p99 queueing jitter and
	// 150ms election-deadline budgets; -race builds on contended 2-vCPU CI runners
	// get consistent scheduling headroom (sending 200 heartbeats/tick averages ~37ms/tick
	// under -race, so a single ~146ms jitter spike can push inter-arrival gaps past 150ms
	// even with 0 control drops and p99 < 100ms). Both thresholds remain ~5-11x tighter
	// than single-lane HoL blocking while strictly asserting 0 missed deadlines, 0 control
	// drops, and 0 decode errors.
	electionDeadline := 150 * time.Millisecond
	maxControlJitter := 15 * time.Millisecond
	if raceDetectorEnabled {
		electionDeadline = 500 * time.Millisecond
		maxControlJitter = 250 * time.Millisecond
	}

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
				for g := 0; g < numRaftGroups; g++ {
					payload := make([]byte, 8)
					binary.BigEndian.PutUint64(payload, uint64(time.Now().UnixNano()))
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

func TestBulkPacer_OverflowEdgeCases(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 1, ExactTime: true}, func(h *dsttest.Harness) {
		markOverflow := h.Sometimes("bulk_pacer_overflow_guards_verified")
		h.Host("pacer-edge", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)

			// 1. math.MaxInt64 rate must not overflow float64->int64 and clamp to 1 B/s.
			maxPacer := tcp.NewBulkPacer(tcp.BulkPacerConfig{
				MaxBytesPerSec: math.MaxInt64,
				World:          w,
			})
			if got := maxPacer.EffectiveBytesPerSec(); got != math.MaxInt64 {
				h.Failf("MaxInt64 EffectiveBytesPerSec = %d, want %d", got, int64(math.MaxInt64))
				return
			}
			// Trigger backoff (0.5x) and recovery back to 1.0x without overflow.
			maxPacer.ObserveControlRTT(50 * time.Millisecond)
			maxPacer.ObserveControlRTT(150 * time.Millisecond)
			backed := maxPacer.EffectiveBytesPerSec()
			if backed <= math.MaxInt64/4 || backed >= math.MaxInt64 {
				h.Failf("MaxInt64 backed-off rate out of expected range: %d", backed)
				return
			}
			for i := 0; i < 8; i++ {
				maxPacer.ObserveControlRTT(50 * time.Millisecond)
			}
			if got := maxPacer.EffectiveBytesPerSec(); got != math.MaxInt64 {
				h.Failf("MaxInt64 recovered EffectiveBytesPerSec = %d, want %d", got, int64(math.MaxInt64))
				return
			}

			// 2. Extreme token debt at 1 B/s must not wrap waitDur negative to 1us;
			// it must block until context deadline instead of returning immediately.
			tinyPacer := tcp.NewBulkPacer(tcp.BulkPacerConfig{
				MaxBytesPerSec: 1,
				BurstBytes:     64 << 10,
				World:          w,
			})
			// Drain initial burst.
			if err := tinyPacer.Wait(ctx, 64<<10); err != nil {
				h.Failf("initial burst Wait: %v", err)
				return
			}
			t0 := w.Now()
			waitCtx, cancel := dst.WithTimeout(w, ctx, 25*time.Millisecond)
			err := tinyPacer.Wait(waitCtx, 64<<10)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				h.Failf("tiny rate Wait err = %v, want DeadlineExceeded", err)
				return
			}
			if elapsed := w.Now().Sub(t0); elapsed < 20*time.Millisecond {
				h.Failf("tiny rate Wait returned too early (%v), possible duration overflow", elapsed)
				return
			}

			// 3. NaN config fields must fall back cleanly to valid defaults.
			nan := math.NaN()
			nanPacer := tcp.NewBulkPacer(tcp.BulkPacerConfig{
				MaxBytesPerSec:  10 << 20,
				MinRateFraction: nan,
				CongestionRatio: nan,
				RecoveryRatio:   nan,
				BackoffFactor:   nan,
				RecoveryStep:    nan,
				EWMAAlpha:       nan,
				World:           w,
			})
			nanPacer.ObserveControlRTT(50 * time.Millisecond)
			nanPacer.ObserveControlRTT(150 * time.Millisecond)
			if nanPacer.EffectiveBytesPerSec() >= 10<<20 {
				h.Failf("NaN-configured pacer failed to fall back to default congestion backoff: %+v", nanPacer.Stats())
				return
			}
			markOverflow()
		})
	})
}

func TestWANMux_ControlRingEvictsOldestPreservesNewest(t *testing.T) {
	// Gate outbound Express connection so frames accumulate in controlRing before writing.
	gate := make(chan struct{})
	var gateOpened atomic.Bool
	var gateCloseOnce sync.Once
	openGate := func() {
		gateOpened.Store(true)
		gateCloseOnce.Do(func() { close(gate) })
	}
	var connCount atomic.Int32

	receiver, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:     "127.0.0.1:0",
		EnableWANLanes: true,
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(receiver): %v", err)
	}
	defer func() { _ = receiver.Close() }()

	var (
		mu          sync.Mutex
		receivedIdx []uint64
	)
	receiver.ScopedTransport("ring").Register(2, func(_ context.Context, msg *raftpb.Message) error {
		mu.Lock()
		receivedIdx = append(receivedIdx, msg.GetIndex())
		mu.Unlock()
		return nil
	})

	sender, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:       "127.0.0.1:0",
		EnableWANLanes:   true,
		ControlQueueSize: 4,
		SendQueueSize:    16,
		WriteTimeout:     5 * time.Second,
		WrapOutboundConn: func(lane tcp.TrafficClass, _ string, conn net.Conn) net.Conn {
			if lane != tcp.ClassBulk {
				connCount.Add(1)
				return &gatedWriteConn{Conn: conn, gate: gate, opened: &gateOpened}
			}
			return conn
		},
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(sender): %v", err)
	}
	defer func() { _ = sender.Close() }()
	defer openGate()

	sender.AddPeer(2, receiver.Addr())
	scoped := sender.ScopedTransport("ring")
	ctx := context.Background()

	// Enqueue frame 1 to trigger Express dial and pause inside gated Write.
	if err := scoped.Send(ctx, &raftpb.Message{
		Type:  raftpb.MsgHeartbeat.Enum(),
		From:  proto.Uint64(1),
		To:    proto.Uint64(2),
		Term:  proto.Uint64(1),
		Index: proto.Uint64(1),
	}); err != nil {
		t.Fatalf("Send(1): %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for connCount.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	// Let expressWriteLoop block inside gated Write on frame 1.
	time.Sleep(25 * time.Millisecond)

	// Overflow ControlQueueSize=4 with frames 2..20 -> oldest stale frames evicted, newest 17..20 preserved!
	for i := uint64(2); i <= 20; i++ {
		if err := scoped.Send(ctx, &raftpb.Message{
			Type:  raftpb.MsgHeartbeat.Enum(),
			From:  proto.Uint64(1),
			To:    proto.Uint64(2),
			Term:  proto.Uint64(1),
			Index: proto.Uint64(i),
		}); err != nil {
			t.Fatalf("Send(%d): %v", i, err)
		}
	}

	stBeforeOpen := sender.Stats()
	if stBeforeOpen.ControlEvicted < 14 {
		t.Fatalf("ControlEvicted = %d, want >= 14 after overflowing ControlQueueSize=4 with 19 frames", stBeforeOpen.ControlEvicted)
	}
	if stBeforeOpen.ControlDropped != 0 {
		t.Fatalf("ControlDropped = %d, want 0 (ring evicts oldest stale frame instead of dropping newest)", stBeforeOpen.ControlDropped)
	}

	// Release Express write gate and verify newest frames (17..20) are delivered intact.
	openGate()

	waitDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(waitDeadline) {
		mu.Lock()
		has20 := len(receivedIdx) > 0 && receivedIdx[len(receivedIdx)-1] == 20
		mu.Unlock()
		if has20 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	mu.Lock()
	got := append([]uint64(nil), receivedIdx...)
	mu.Unlock()
	if len(got) < 4 {
		t.Fatalf("expected >= 4 delivered frames including newest 17..20, got %v", got)
	}
	tail := got[len(got)-4:]
	wantTail := []uint64{17, 18, 19, 20}
	for i := range wantTail {
		if tail[i] != wantTail[i] {
			t.Fatalf("newest control frames not preserved: tail=%v want=%v (all=%v)", tail, wantTail, got)
		}
	}
	if receiver.Stats().DecodeErrors != 0 {
		t.Fatalf("unexpected DecodeErrors=%d", receiver.Stats().DecodeErrors)
	}
}

type gatedWriteConn struct {
	net.Conn
	gate   <-chan struct{}
	opened *atomic.Bool
}

func (g *gatedWriteConn) Write(p []byte) (int, error) {
	if !g.opened.Load() {
		<-g.gate
	}
	return g.Conn.Write(p)
}

func TestWANMux_ControlStrictlyPreemptsQueuedOLTP(t *testing.T) {
	gate := make(chan struct{})
	var gateOpened atomic.Bool
	var gateCloseOnce sync.Once
	openGate := func() {
		gateOpened.Store(true)
		gateCloseOnce.Do(func() { close(gate) })
	}
	var connCount atomic.Int32

	receiver, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:     "127.0.0.1:0",
		EnableWANLanes: true,
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(receiver): %v", err)
	}
	defer func() { _ = receiver.Close() }()

	type deliveredMsg struct {
		class tcp.TrafficClass
		index uint64
	}
	var (
		mu       sync.Mutex
		order    []deliveredMsg
		doneCh   = make(chan struct{})
		doneOnce sync.Once
	)
	const (
		oltpCount = 12
		ctrlCount = 4
		totalWant = 1 + oltpCount + ctrlCount
	)
	receiver.ScopedTransport("prio").Register(2, func(_ context.Context, msg *raftpb.Message) error {
		mu.Lock()
		order = append(order, deliveredMsg{class: tcp.ClassifyRaftMessage(msg), index: msg.GetIndex()})
		if len(order) >= totalWant {
			doneOnce.Do(func() { close(doneCh) })
		}
		mu.Unlock()
		return nil
	})

	sender, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:       "127.0.0.1:0",
		EnableWANLanes:   true,
		SendQueueSize:    64,
		ControlQueueSize: 64,
		WriteTimeout:     5 * time.Second,
		WrapOutboundConn: func(lane tcp.TrafficClass, _ string, conn net.Conn) net.Conn {
			if lane != tcp.ClassBulk {
				connCount.Add(1)
				return &gatedWriteConn{Conn: conn, gate: gate, opened: &gateOpened}
			}
			return conn
		},
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(sender): %v", err)
	}
	defer func() { _ = sender.Close() }()
	defer openGate()

	sender.AddPeer(2, receiver.Addr())
	scoped := sender.ScopedTransport("prio")
	ctx := context.Background()

	// Send initial OLTP frame 0 to trigger Express dial and pause inside gated Write.
	_ = scoped.Send(ctx, &raftpb.Message{
		Type:    raftpb.MsgProp.Enum(),
		From:    proto.Uint64(1),
		To:      proto.Uint64(2),
		Index:   proto.Uint64(1000),
		Entries: []*raftpb.Entry{{Data: []byte("init")}},
	})
	deadline := time.Now().Add(2 * time.Second)
	for connCount.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(25 * time.Millisecond)

	// Queue 12 OLTP frames FIRST, then queue 4 Control heartbeats AFTER them.
	for i := uint64(1); i <= oltpCount; i++ {
		_ = scoped.Send(ctx, &raftpb.Message{
			Type:    raftpb.MsgProp.Enum(),
			From:    proto.Uint64(1),
			To:      proto.Uint64(2),
			Index:   proto.Uint64(i),
			Entries: []*raftpb.Entry{{Data: bytes.Repeat([]byte("O"), 1024)}},
		})
	}
	for i := uint64(1); i <= ctrlCount; i++ {
		_ = scoped.Send(ctx, &raftpb.Message{
			Type:  raftpb.MsgHeartbeat.Enum(),
			From:  proto.Uint64(1),
			To:    proto.Uint64(2),
			Term:  proto.Uint64(1),
			Index: proto.Uint64(100 + i),
		})
	}

	// Open the gate; after in-flight init frame (index=1000), ALL 4 Control frames MUST
	// be delivered strictly BEFORE any of the 12 queued OLTP frames!
	openGate()

	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		mu.Lock()
		gotLen := len(order)
		mu.Unlock()
		t.Fatalf("timed out waiting for %d frames, got %d", totalWant, gotLen)
	}

	mu.Lock()
	got := append([]deliveredMsg(nil), order...)
	mu.Unlock()
	if got[0].index != 1000 {
		t.Fatalf("first delivered frame = %+v, want init index 1000", got[0])
	}
	for i := 1; i <= ctrlCount; i++ {
		if got[i].class != tcp.ClassControl {
			t.Fatalf("expected ClassControl at position %d ahead of queued OLTP, got %+v (full=%+v)", i, got[i], got)
		}
	}
	for i := 1 + ctrlCount; i < totalWant; i++ {
		if got[i].class != tcp.ClassOLTP {
			t.Fatalf("expected ClassOLTP at position %d, got %+v", i, got[i])
		}
	}
}

func TestWANMux_EndToEndHeartbeatRTTBackoffMultiGroup(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 1, ExactTime: true}, func(h *dsttest.Harness) {
		markRTT := h.Sometimes("e2e_multigroup_heartbeat_rtt_backoff_and_recovery")
		const (
			addr1     = "n1:7600"
			addr2     = "n2:7600"
			numGroups = 10
			maxRate   = int64(20 << 20)
		)

		var (
			started        atomic.Int32
			done           atomic.Bool
			respDelayNs    atomic.Int64
			respsProcessed atomic.Int64
		)
		respDelayNs.Store(int64(40 * time.Millisecond))

		h.Host("n2", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			tr2, err := tcp.NewTCPTransport(tcp.TCPConfig{
				ListenAddr:     addr2,
				EnableWANLanes: true,
				World:          w,
			})
			if err != nil {
				h.Failf("n2 NewTCPTransport: %v", err)
				return
			}
			defer func() { _ = tr2.Close() }()
			tr2.AddPeer(1, addr1)

			for g := 0; g < numGroups; g++ {
				gk := fmt.Sprintf("mg-%02d", g)
				scoped := tr2.ScopedTransport(gk)
				scoped.Register(2, func(_ context.Context, msg *raftpb.Message) error {
					if msg.GetType() != raftpb.MsgHeartbeat {
						return nil
					}
					delay := time.Duration(respDelayNs.Load())
					idx := msg.GetIndex()
					w.Go(func() {
						w.Sleep(delay)
						_ = scoped.Send(ctx, &raftpb.Message{
							Type:  raftpb.MsgHeartbeatResp.Enum(),
							From:  proto.Uint64(2),
							To:    proto.Uint64(1),
							Term:  proto.Uint64(1),
							Index: proto.Uint64(idx),
						})
					})
					return nil
				})
			}

			started.Add(1)
			for !done.Load() {
				w.Sleep(10 * time.Millisecond)
			}
		})

		h.Host("n1", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			tr1, err := tcp.NewTCPTransport(tcp.TCPConfig{
				ListenAddr:         addr1,
				EnableWANLanes:     true,
				MaxBulkBytesPerSec: maxRate,
				World:              w,
			})
			if err != nil {
				h.Failf("n1 NewTCPTransport: %v", err)
				return
			}
			defer func() {
				done.Store(true)
				_ = tr1.Close()
			}()
			tr1.AddPeer(2, addr2)

			scoped := make([]interface {
				Send(context.Context, *raftpb.Message) error
			}, numGroups)
			for g := 0; g < numGroups; g++ {
				gk := fmt.Sprintf("mg-%02d", g)
				s := tr1.ScopedTransport(gk)
				s.Register(1, func(_ context.Context, msg *raftpb.Message) error {
					if msg.GetType() == raftpb.MsgHeartbeatResp {
						respsProcessed.Add(1)
					}
					return nil
				})
				scoped[g] = s
			}

			started.Add(1)
			for started.Load() < 2 {
				w.Sleep(2 * time.Millisecond)
			}

			// Phase 1: Steady 40ms RTT with 10 multiplexed groups sending every 10ms
			// (heartbeat interval < RTT AND multiple groups active simultaneously!).
			// Cross-group heartbeats MUST NOT overwrite the in-flight probe or poison baseline RTT!
			for tick := uint64(1); tick <= 20; tick++ {
				for g := 0; g < numGroups; g++ {
					_ = scoped[g].Send(ctx, &raftpb.Message{
						Type:  raftpb.MsgHeartbeat.Enum(),
						From:  proto.Uint64(1),
						To:    proto.Uint64(2),
						Term:  proto.Uint64(1),
						Index: proto.Uint64(tick),
					})
				}
				w.Sleep(10 * time.Millisecond)
			}
			w.Sleep(80 * time.Millisecond)

			pacer := tr1.BulkPacer()
			st1 := pacer.Stats()
			if st1.BaselineRTT < 35*time.Millisecond || st1.BaselineRTT > 55*time.Millisecond {
				h.Failf("Phase 1 BaselineRTT = %v, want ~40ms (cross-group overwrite poisoned baseline!)", st1.BaselineRTT)
				return
			}
			if st1.CongestionEvents != 0 || st1.EffectiveBytesPerSec != maxRate {
				h.Failf("Phase 1 false congestion on steady 40ms RTT: stats=%+v", st1)
				return
			}

			// Phase 2: Congestion spike -> RTT jumps to 150ms (> 2x 40ms AND >> 20ms heartbeat interval!).
			// Subsequent heartbeats every 20ms MUST NOT overwrite the in-flight probe, so returning
			// MsgHeartbeatResp observes true 150ms RTT and triggers BulkPacer congestion backoff!
			respDelayNs.Store(int64(150 * time.Millisecond))
			for tick := uint64(21); tick <= 45; tick++ {
				for g := 0; g < numGroups; g++ {
					_ = scoped[g].Send(ctx, &raftpb.Message{
						Type:  raftpb.MsgHeartbeat.Enum(),
						From:  proto.Uint64(1),
						To:    proto.Uint64(2),
						Term:  proto.Uint64(1),
						Index: proto.Uint64(tick),
					})
				}
				w.Sleep(20 * time.Millisecond)
			}
			w.Sleep(200 * time.Millisecond)

			st2 := pacer.Stats()
			if st2.CongestionEvents < 2 {
				h.Failf("Phase 2 missed congestion when RTT (150ms) > heartbeat interval (20ms): stats=%+v", st2)
				return
			}
			if st2.EffectiveBytesPerSec >= maxRate {
				h.Failf("Phase 2 BulkPacer did not back off: rate=%d max=%d stats=%+v", st2.EffectiveBytesPerSec, maxRate, st2)
				return
			}

			// Phase 3: Congestion clears -> RTT returns to 40ms; BulkPacer recovers smoothly to maxRate.
			respDelayNs.Store(int64(40 * time.Millisecond))
			for tick := uint64(46); tick <= 110; tick++ {
				for g := 0; g < numGroups; g++ {
					_ = scoped[g].Send(ctx, &raftpb.Message{
						Type:  raftpb.MsgHeartbeat.Enum(),
						From:  proto.Uint64(1),
						To:    proto.Uint64(2),
						Term:  proto.Uint64(1),
						Index: proto.Uint64(tick),
					})
				}
				w.Sleep(20 * time.Millisecond)
			}
			w.Sleep(100 * time.Millisecond)

			st3 := pacer.Stats()
			if st3.EffectiveBytesPerSec != maxRate {
				h.Failf("Phase 3 BulkPacer did not recover to maxRate: got %d want %d stats=%+v", st3.EffectiveBytesPerSec, maxRate, st3)
				return
			}
			if respsProcessed.Load() < 50 {
				h.Failf("expected >= 50 heartbeat responses processed, got %d", respsProcessed.Load())
				return
			}
			markRTT()
		})
	})
}

func TestWANMux_PreemptingControlOverflowPreservesDeferredOLTP(t *testing.T) {
	// Exercise the exact dual-overflow path:
	// 1) Coalescing two 40 KiB OLTP frames overflows maxExpressCoalesceBytes (64 KiB)
	//    and defers the 2nd OLTP frame into pendingOLTP.
	// 2) While the 1st OLTP write is paused in pauseFirstWriteConn, enqueue three 30 KiB
	//    ClassControl frames (> 64 KiB total) so preemption overflows into pendingControl.
	// 3) Verify ZERO frames are dropped or leaked — both pendingOLTP and pendingControl
	//    deliver cleanly with DecodeErrors == 0!
	var writeCount atomic.Int32
	gate := make(chan struct{})
	var gateOpened atomic.Bool
	var gateCloseOnce sync.Once
	openGate := func() {
		gateOpened.Store(true)
		gateCloseOnce.Do(func() { close(gate) })
	}

	receiver, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:     "127.0.0.1:0",
		EnableWANLanes: true,
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(receiver): %v", err)
	}
	defer func() { _ = receiver.Close() }()

	var (
		mu       sync.Mutex
		gotOLTP  = make(map[uint64]bool)
		gotCtrl  = make(map[uint64]bool)
		doneCh   = make(chan struct{})
		doneOnce sync.Once
	)
	const (
		oltpCount = 3 // 3 x 40 KiB -> 1st written, 2nd deferred into pendingOLTP, 3rd in oltpRing
		ctrlCount = 3 // 3 x 30 KiB -> 1st+2nd coalesced (60 KiB), 3rd deferred into pendingControl
	)
	receiver.ScopedTransport("dual-overflow").Register(2, func(_ context.Context, msg *raftpb.Message) error {
		mu.Lock()
		if tcp.ClassifyRaftMessage(msg) == tcp.ClassControl {
			gotCtrl[msg.GetIndex()] = true
		} else {
			gotOLTP[msg.GetIndex()] = true
		}
		if len(gotOLTP) == oltpCount && len(gotCtrl) == ctrlCount {
			doneOnce.Do(func() { close(doneCh) })
		}
		mu.Unlock()
		return nil
	})

	sender, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr:       "127.0.0.1:0",
		EnableWANLanes:   true,
		SendQueueSize:    32,
		ControlQueueSize: 32,
		WriteTimeout:     5 * time.Second,
		WrapOutboundConn: func(lane tcp.TrafficClass, _ string, conn net.Conn) net.Conn {
			if lane != tcp.ClassBulk {
				return &pauseFirstWriteConn{Conn: conn, writes: &writeCount, gate: gate, opened: &gateOpened}
			}
			return conn
		},
	})
	if err != nil {
		t.Fatalf("NewTCPTransport(sender): %v", err)
	}
	defer func() { _ = sender.Close() }()
	defer openGate()

	sender.AddPeer(2, receiver.Addr())
	scoped := sender.ScopedTransport("dual-overflow")
	ctx := context.Background()

	// Enqueue 3 x 40 KiB OLTP frames at once: expressWriteLoop pops #1, tries to coalesce #2
	// (40+40=80 KiB > 64 KiB) -> stores #2 in pendingOLTP, then blocks inside Write(#1).
	oltpPad := bytes.Repeat([]byte("L"), 40<<10)
	for i := uint64(1); i <= oltpCount; i++ {
		if err := scoped.Send(ctx, &raftpb.Message{
			Type:    raftpb.MsgApp.Enum(),
			From:    proto.Uint64(1),
			To:      proto.Uint64(2),
			Index:   proto.Uint64(i),
			Entries: []*raftpb.Entry{{Data: oltpPad}},
		}); err != nil {
			t.Fatalf("Send OLTP(%d): %v", i, err)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for writeCount.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if writeCount.Load() == 0 {
		t.Fatal("expressWriteLoop never entered first OLTP write")
	}

	// Now enqueue 3 x 30 KiB ClassControl frames (90 KiB > 64 KiB coalesce cap) while
	// Write(#1) is blocked and #2 sits in pendingOLTP.
	ctrlPad := bytes.Repeat([]byte("C"), 30<<10)
	for i := uint64(1); i <= ctrlCount; i++ {
		if err := scoped.Send(ctx, &raftpb.Message{
			Type:    raftpb.MsgHeartbeat.Enum(),
			From:    proto.Uint64(1),
			To:      proto.Uint64(2),
			Term:    proto.Uint64(1),
			Index:   proto.Uint64(100 + i),
			Context: ctrlPad,
		}); err != nil {
			t.Fatalf("Send Control(%d): %v", i, err)
		}
	}

	openGate()

	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		mu.Lock()
		t.Fatalf("timed out waiting for dual-overflow frames: gotOLTP=%v gotCtrl=%v senderStats=%+v", gotOLTP, gotCtrl, sender.Stats())
		mu.Unlock()
	}
	if st := sender.Stats(); st.Dropped != 0 {
		t.Fatalf("unexpected sender drops: %+v", st)
	}
	if st := receiver.Stats(); st.DecodeErrors != 0 {
		t.Fatalf("unexpected receiver DecodeErrors: %+v", st)
	}
}

type pauseFirstWriteConn struct {
	net.Conn
	writes *atomic.Int32
	gate   <-chan struct{}
	opened *atomic.Bool
}

func (p *pauseFirstWriteConn) Write(b []byte) (int, error) {
	if p.writes.Add(1) == 1 && !p.opened.Load() {
		<-p.gate
	}
	return p.Conn.Write(b)
}

func TestWANMux_UnscopedHeartbeatRTTBackoffAndRingOverflow(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 1, ExactTime: true}, func(h *dsttest.Harness) {
		markUnscoped := h.Sometimes("unscoped_rtt_backoff_and_overflow_exact_pairing")
		const (
			addr1   = "u1:7610"
			addr2   = "u2:7610"
			maxRate = int64(20 << 20)
		)
		var (
			started     atomic.Int32
			done        atomic.Bool
			respDelayNs atomic.Int64
		)
		respDelayNs.Store(int64(40 * time.Millisecond))

		h.Host("u2", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			tr2, err := tcp.NewTCPTransport(tcp.TCPConfig{
				ListenAddr:     addr2,
				EnableWANLanes: true,
				World:          w,
			})
			if err != nil {
				h.Failf("u2 NewTCPTransport: %v", err)
				return
			}
			defer func() { _ = tr2.Close() }()
			tr2.AddPeer(1, addr1)

			// Unscoped registration (groupKey == "").
			tr2.Register(2, func(_ context.Context, msg *raftpb.Message) error {
				if msg.GetType() != raftpb.MsgHeartbeat {
					return nil
				}
				delay := time.Duration(respDelayNs.Load())
				idx := msg.GetIndex()
				w.Go(func() {
					w.Sleep(delay)
					_ = tr2.Send(ctx, &raftpb.Message{
						Type:  raftpb.MsgHeartbeatResp.Enum(),
						From:  proto.Uint64(2),
						To:    proto.Uint64(1),
						Term:  proto.Uint64(1),
						Index: proto.Uint64(idx),
					})
				})
				return nil
			})

			started.Add(1)
			for !done.Load() {
				w.Sleep(10 * time.Millisecond)
			}
		})

		h.Host("u1", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			tr1, err := tcp.NewTCPTransport(tcp.TCPConfig{
				ListenAddr:         addr1,
				EnableWANLanes:     true,
				MaxBulkBytesPerSec: maxRate,
				ControlQueueSize:   1024,
				World:              w,
			})
			if err != nil {
				h.Failf("u1 NewTCPTransport: %v", err)
				return
			}
			defer func() {
				done.Store(true)
				_ = tr1.Close()
			}()
			tr1.AddPeer(2, addr2)
			tr1.Register(1, func(_ context.Context, _ *raftpb.Message) error { return nil })

			started.Add(1)
			for started.Load() < 2 {
				w.Sleep(2 * time.Millisecond)
			}

			// 1. Unscoped TCPTransport.Send (groupKey == "") with 40ms RTT > 15ms interval.
			for i := uint64(1); i <= 15; i++ {
				_ = tr1.Send(ctx, &raftpb.Message{
					Type:  raftpb.MsgHeartbeat.Enum(),
					From:  proto.Uint64(1),
					To:    proto.Uint64(2),
					Term:  proto.Uint64(1),
					Index: proto.Uint64(i),
				})
				w.Sleep(15 * time.Millisecond)
			}
			w.Sleep(80 * time.Millisecond)

			pacer := tr1.BulkPacer()
			st1 := pacer.Stats()
			if st1.BaselineRTT < 35*time.Millisecond || st1.BaselineRTT > 55*time.Millisecond {
				h.Failf("unscoped Phase 1 BaselineRTT = %v, want ~40ms", st1.BaselineRTT)
				return
			}
			if st1.CongestionEvents != 0 {
				h.Failf("unscoped Phase 1 unexpected congestion: %+v", st1)
				return
			}

			// 2. Burst > hbProbeRingCap (300 heartbeats) during congested 150ms RTT so the
			// probe ring overflows and exercises hbProbeSkipHead FIFO preservation!
			respDelayNs.Store(int64(150 * time.Millisecond))
			for i := uint64(16); i <= 315; i++ {
				_ = tr1.Send(ctx, &raftpb.Message{
					Type:  raftpb.MsgHeartbeat.Enum(),
					From:  proto.Uint64(1),
					To:    proto.Uint64(2),
					Term:  proto.Uint64(1),
					Index: proto.Uint64(i),
				})
				if i%30 == 0 {
					w.Sleep(1 * time.Millisecond)
				}
			}
			w.Sleep(300 * time.Millisecond)

			st2 := pacer.Stats()
			if st2.CongestionEvents == 0 || st2.EffectiveBytesPerSec >= maxRate {
				h.Failf("unscoped Phase 2 failed to detect 150ms congestion after ring overflow: %+v", st2)
				return
			}

			// 3. Return to normal 40ms RTT -> verify exact post-overflow FIFO pairing produces
			// accurate ~40ms RTT (NOT poisoned downward) and smoothly recovers to maxRate.
			respDelayNs.Store(int64(40 * time.Millisecond))
			for i := uint64(316); i <= 345; i++ {
				_ = tr1.Send(ctx, &raftpb.Message{
					Type:  raftpb.MsgHeartbeat.Enum(),
					From:  proto.Uint64(1),
					To:    proto.Uint64(2),
					Term:  proto.Uint64(1),
					Index: proto.Uint64(i),
				})
				w.Sleep(25 * time.Millisecond)
			}
			w.Sleep(100 * time.Millisecond)

			st3 := pacer.Stats()
			if st3.BaselineRTT < 32*time.Millisecond || st3.BaselineRTT > 55*time.Millisecond {
				h.Failf("post-overflow Phase 3 BaselineRTT drifted/poisoned: %v (stats=%+v)", st3.BaselineRTT, st3)
				return
			}
			if st3.EffectiveBytesPerSec != maxRate {
				h.Failf("post-overflow Phase 3 rate did not recover to maxRate: got %d want %d (stats=%+v)",
					st3.EffectiveBytesPerSec, maxRate, st3)
				return
			}
			markUnscoped()
		})
	})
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
