package gateway_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/protocol/mongo_gateway/wire"
	"treedb.dev/protocol/nativewire"

	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

// --- Minimal pure-Go PG wire v3 client for E2E tests & benchmarks ---

type pgTestClient struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

type pgQueryResult struct {
	cols []string
	rows [][]string
	tag  string
	err  error
}

func dialPGTest(tb testing.TB, addr string) *pgTestClient {
	tb.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		tb.Fatalf("dial pgwire %s: %v", addr, err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c := &pgTestClient{
		conn: conn,
		r:    bufio.NewReaderSize(conn, 32<<10),
		w:    bufio.NewWriterSize(conn, 32<<10),
	}
	// Send PostgreSQL v3.0 StartupMessage.
	var payload bytes.Buffer
	_ = binary.Write(&payload, binary.BigEndian, uint32(196608)) // 3.0
	payload.WriteString("user\x00treedb\x00database\x00treedb\x00\x00")
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(4+payload.Len()))
	if _, err := c.w.Write(hdr[:]); err != nil {
		_ = conn.Close()
		tb.Fatalf("pg startup hdr: %v", err)
	}
	if _, err := c.w.Write(payload.Bytes()); err != nil {
		_ = conn.Close()
		tb.Fatalf("pg startup payload: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		_ = conn.Close()
		tb.Fatalf("pg startup flush: %v", err)
	}
	// Consume startup sequence until ReadyForQuery ('Z').
	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			_ = conn.Close()
			tb.Fatalf("pg startup read: %v", err)
		}
		if msgType == 'E' {
			_ = conn.Close()
			tb.Fatalf("pg startup error: %s", parsePGError(body))
		}
		if msgType == 'Z' {
			break
		}
	}
	return c
}

func (c *pgTestClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	// Send Terminate ('X') best-effort.
	_, _ = c.w.Write([]byte{'X', 0, 0, 0, 4})
	_ = c.w.Flush()
	return c.conn.Close()
}

func (c *pgTestClient) readMsg() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return 0, nil, err
	}
	length := int(binary.BigEndian.Uint32(hdr[1:5]))
	if length < 4 {
		return 0, nil, fmt.Errorf("invalid pg message length %d", length)
	}
	body := make([]byte, length-4)
	if len(body) > 0 {
		if _, err := io.ReadFull(c.r, body); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], body, nil
}

func parsePGError(body []byte) string {
	var parts []string
	for len(body) > 0 {
		code := body[0]
		if code == 0 {
			break
		}
		body = body[1:]
		nul := bytes.IndexByte(body, 0)
		if nul < 0 {
			break
		}
		val := string(body[:nul])
		body = body[nul+1:]
		if code == 'C' || code == 'M' {
			parts = append(parts, fmt.Sprintf("%c=%s", code, val))
		}
	}
	return strings.Join(parts, " ")
}

func (c *pgTestClient) SimpleQuery(sql string) pgQueryResult {
	var res pgQueryResult
	msgLen := uint32(4 + len(sql) + 1)
	var hdr [5]byte
	hdr[0] = 'Q'
	binary.BigEndian.PutUint32(hdr[1:5], msgLen)
	if _, err := c.w.Write(hdr[:]); err != nil {
		res.err = err
		return res
	}
	if _, err := c.w.WriteString(sql); err != nil {
		res.err = err
		return res
	}
	if err := c.w.WriteByte(0); err != nil {
		res.err = err
		return res
	}
	if err := c.w.Flush(); err != nil {
		res.err = err
		return res
	}

	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			res.err = err
			return res
		}
		switch msgType {
		case 'T': // RowDescription
			if len(body) < 2 {
				continue
			}
			n := int(binary.BigEndian.Uint16(body[:2]))
			off := 2
			res.cols = make([]string, 0, n)
			for i := 0; i < n && off < len(body); i++ {
				nul := bytes.IndexByte(body[off:], 0)
				if nul < 0 {
					break
				}
				res.cols = append(res.cols, string(body[off:off+nul]))
				off += nul + 1 + 18 // 18 bytes of fixed column metadata
			}
		case 'D': // DataRow
			if len(body) < 2 {
				continue
			}
			n := int(binary.BigEndian.Uint16(body[:2]))
			off := 2
			row := make([]string, n)
			for i := 0; i < n && off+4 <= len(body); i++ {
				colLen := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
				off += 4
				if colLen < 0 {
					row[i] = "<NULL>"
					continue
				}
				if off+colLen > len(body) {
					break
				}
				row[i] = string(body[off : off+colLen])
				off += colLen
			}
			res.rows = append(res.rows, row)
		case 'C': // CommandComplete
			res.tag = strings.TrimSuffix(string(body), "\x00")
		case 'E': // ErrorResponse
			res.err = errors.New(parsePGError(body))
		case 'Z': // ReadyForQuery
			return res
		}
	}
}

// --- Minimal pure-Go MongoDB OP_MSG wire client for E2E tests & benchmarks ---

type mongoTestClient struct {
	conn   net.Conn
	r      *bufio.Reader
	reqSeq int32
}

func dialMongoTest(tb testing.TB, addr string) *mongoTestClient {
	tb.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		tb.Fatalf("dial mongo %s: %v", addr, err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	return &mongoTestClient{
		conn: conn,
		r:    bufio.NewReaderSize(conn, 32<<10),
	}
}

func (c *mongoTestClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func (c *mongoTestClient) RunCommand(cmd bson.D) (bson.Raw, error) {
	rawDoc, err := bson.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	c.reqSeq++
	frame, err := wire.AppendMsgMessage(nil, c.reqSeq, 0, 0, rawDoc)
	if err != nil {
		return nil, err
	}
	if _, err := c.conn.Write(frame); err != nil {
		return nil, err
	}
	_, body, err := wire.ReadMessage(c.r, 0)
	if err != nil {
		return nil, err
	}
	msg, err := wire.ParseMsg(body)
	if err != nil {
		return nil, err
	}
	return bson.Raw(msg.Body), nil
}

func mongoRespOK(raw bson.Raw) bool {
	val := raw.Lookup("ok")
	if val.IsZero() {
		return false
	}
	switch val.Type {
	case bson.TypeDouble:
		return val.Double() == 1
	case bson.TypeInt32:
		return val.Int32() == 1
	case bson.TypeInt64:
		return val.Int64() == 1
	default:
		return false
	}
}

func mongoFindDocs(tb testing.TB, c *mongoTestClient, db, coll string) []bson.Raw {
	tb.Helper()
	resp, err := c.RunCommand(bson.D{
		{Key: "find", Value: coll},
		{Key: "filter", Value: bson.D{}},
		{Key: "$db", Value: db},
	})
	if err != nil {
		tb.Fatalf("mongo find %s.%s: %v", db, coll, err)
	}
	if !mongoRespOK(resp) {
		tb.Fatalf("mongo find %s.%s not ok: %s", db, coll, resp.String())
	}
	cursorDoc, ok := resp.Lookup("cursor").DocumentOK()
	if !ok {
		tb.Fatalf("mongo find %s.%s missing cursor: %s", db, coll, resp.String())
	}
	firstBatch, ok := cursorDoc.Lookup("firstBatch").ArrayOK()
	if !ok {
		tb.Fatalf("mongo find %s.%s missing firstBatch: %s", db, coll, resp.String())
	}
	vals, err := firstBatch.Values()
	if err != nil {
		tb.Fatalf("mongo find firstBatch.Values: %v", err)
	}
	docs := make([]bson.Raw, 0, len(vals))
	for _, v := range vals {
		if d, ok := v.DocumentOK(); ok {
			docs = append(docs, d)
		}
	}
	return docs
}

// --- 3-node zero-S3 selfhosted cluster test harness ---

type gatewayTestCluster struct {
	nodes []*node.Node
}

func reserveTCPAddr(tb testing.TB) string {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("reserve tcp addr: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func startGateway3NodeCluster(tb testing.TB, partID string) *gatewayTestCluster {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	raftAddrs := map[uint64]string{
		1: reserveTCPAddr(tb),
		2: reserveTCPAddr(tb),
		3: reserveTCPAddr(tb),
	}

	nodes := make([]*node.Node, 3)
	errs := make([]error, 3)
	var startWG sync.WaitGroup
	for i := 0; i < 3; i++ {
		i := i
		nodeID := uint64(i + 1)
		role := virtuallog.RoleFollower
		if nodeID == 1 {
			role = virtuallog.RolePrimary
		}
		dir := filepath.Join(tb.TempDir(), fmt.Sprintf("node-%d", nodeID))
		startWG.Add(1)
		go func() {
			defer startWG.Done()
			nodes[i], errs[i] = node.NewNode(ctx, node.NodeConfig{
				Mode:               node.ModeSelfHosted,
				NodeID:             nodeID,
				OwnerID:            fmt.Sprintf("node-%d", nodeID),
				PartitionID:        partID,
				Epoch:              1,
				Role:               role,
				DataDir:            dir,
				HTTPAddr:           "127.0.0.1:0",
				RaftAddr:           raftAddrs[nodeID],
				DisableP2PSnapshot: true,
				Peers:              raftAddrs,
				NativeAddr:         "127.0.0.1:0",
				PGAddr:             "127.0.0.1:0",
				MongoAddr:          "127.0.0.1:0",
				PollInterval:       5 * time.Millisecond,
				TickInterval:       10 * time.Millisecond,
				ElectionTick:       10,
				HeartbeatTick:      1,
				DisableWALSync:     true,
			})
		}()
	}
	startWG.Wait()
	for i, err := range errs {
		if err != nil {
			for _, nd := range nodes {
				if nd != nil {
					_ = nd.Close(context.Background())
				}
			}
			tb.Fatalf("NewNode(%d): %v", i+1, err)
		}
	}

	peerHTTP := map[uint64]string{
		1: nodes[0].HTTPURL(),
		2: nodes[1].HTTPURL(),
		3: nodes[2].HTTPURL(),
	}
	for _, n := range nodes {
		n.SetPeerHTTPAddrs(peerHTTP)
	}

	tb.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer closeCancel()
		for _, n := range nodes {
			_ = n.Close(closeCtx)
		}
	})

	// Wait for initial Raft quorum readiness by verifying linearizable read on Node 1.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		rctx, rcancel := context.WithTimeout(context.Background(), time.Second)
		err := nodes[0].Host().Read(rctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
			return nil
		})
		rcancel()
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	return &gatewayTestCluster{nodes: nodes}
}

func dialNativeTest(tb testing.TB, ctx context.Context, addr string) *nativewire.Client {
	tb.Helper()
	c, err := nativewire.DialContext(ctx, "tcp", addr)
	if err != nil {
		tb.Fatalf("nativewire.DialContext(%s): %v", addr, err)
	}
	if err := c.Hello(ctx); err != nil {
		_ = c.Close()
		tb.Fatalf("nativewire.Hello(%s): %v", addr, err)
	}
	return c
}

func TestGateway_AllThreeProtocolsCrossReadAndFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	cluster := startGateway3NodeCluster(t, "p0")
	n1, n2, n3 := cluster.nodes[0], cluster.nodes[1], cluster.nodes[2]

	// Verify NodeStatus reports all three bound protocol listener addresses.
	for i, nd := range cluster.nodes {
		st, err := nd.Status()
		if err != nil {
			t.Fatalf("node %d Status: %v", i+1, err)
		}
		if st.NativeAddr == "" || st.PGAddr == "" || st.MongoAddr == "" {
			t.Fatalf("node %d Status missing protocol addrs: %+v", i+1, st)
		}
	}

	// 1. Write via pgwire connected to FOLLOWER Node 2!
	pg2 := dialPGTest(t, n2.PGAddr())
	defer func() { _ = pg2.Close() }()

	if res := pg2.SimpleQuery(`CREATE TABLE orders (id TEXT PRIMARY KEY, customer TEXT, amount BIGINT)`); res.err != nil {
		t.Fatalf("pgwire follower CREATE TABLE orders: %v", res.err)
	}
	if res := pg2.SimpleQuery(`INSERT INTO orders (id, customer, amount) VALUES ('ord-1', 'alice', 420)`); res.err != nil {
		t.Fatalf("pgwire follower INSERT ord-1: %v", res.err)
	}
	if res := pg2.SimpleQuery(`INSERT INTO orders (id, customer, amount) VALUES ('ord-2', 'bob', 990)`); res.err != nil {
		t.Fatalf("pgwire follower INSERT ord-2: %v", res.err)
	}

	// 2. Mutate via mongo_gateway connected to FOLLOWER Node 3!
	mg3 := dialMongoTest(t, n3.MongoAddr())
	defer func() { _ = mg3.Close() }()

	insResp, err := mg3.RunCommand(bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "carol"}, {Key: "balance", Value: int64(100)}},
			bson.D{{Key: "_id", Value: "u2"}, {Key: "name", Value: "dave"}, {Key: "balance", Value: int64(250)}},
		}},
		{Key: "$db", Value: "app"},
	})
	if err != nil || !mongoRespOK(insResp) {
		t.Fatalf("mongo follower insert users: err=%v resp=%s", err, insResp.String())
	}

	updResp, err := mg3.RunCommand(bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "balance", Value: int64(175)}}}}},
			},
		}},
		{Key: "$db", Value: "app"},
	})
	if err != nil || !mongoRespOK(updResp) {
		t.Fatalf("mongo follower update users: err=%v resp=%s", err, updResp.String())
	}

	// 3. Cross-protocol reads on Node 1 (Primary) AND Node 3 (Follower):
	//    - nativewire with BOTH ConsistencyLeaseRead (SafeTime) AND ConsistencyLinearizable
	//    - pgwire SELECT on Node 1 & Node 3
	//    - mongo_gateway find on Node 1 & Node 3
	verifyAllProtocols := func(phase string, nodesToCheck []*node.Node, wantOrders map[string]int64, wantUsers map[string]int64) {
		t.Helper()
		for _, nd := range nodesToCheck {
			nw := dialNativeTest(t, ctx, nd.NativeAddr())

			// 3a. nativewire ConsistencyLinearizable & ConsistencyLeaseRead (SafeTime) on app.users
			for _, policy := range []nativewire.ConsistencyPolicy{
				nativewire.ConsistencyLinearizable,
				nativewire.ConsistencyLeaseRead,
			} {
				scanRes, err := nw.OpenScanWithOptions(ctx, "app.users", nativewire.CursorLimits{MaxItems: 100}, nativewire.ReadOptions{
					ConsistencyPolicy: policy,
				})
				if err != nil {
					_ = nw.Close()
					t.Fatalf("[%s] node %s nativewire OpenScan(app.users, policy=%d): %v", phase, nd.ControlPlaneNodeID(), policy, err)
				}
				if !scanRes.ReadMeta.Valid {
					_ = nw.Close()
					t.Fatalf("[%s] node %s nativewire ReadMeta invalid for policy=%d", phase, nd.ControlPlaneNodeID(), policy)
				}
				gotUsers := make(map[string]int64, len(scanRes.Docs))
				for _, rawDoc := range scanRes.Docs {
					var m struct {
						ID      string `bson:"_id"`
						Balance int64  `bson:"balance"`
					}
					if err := bson.Unmarshal(rawDoc, &m); err != nil {
						_ = nw.Close()
						t.Fatalf("[%s] node %s unmarshal BSON user: %v", phase, nd.ControlPlaneNodeID(), err)
					}
					gotUsers[m.ID] = m.Balance
				}
				if len(gotUsers) != len(wantUsers) {
					_ = nw.Close()
					t.Fatalf("[%s] node %s nativewire(policy=%d) app.users got=%v want=%v", phase, nd.ControlPlaneNodeID(), policy, gotUsers, wantUsers)
				}
				for k, wv := range wantUsers {
					if gotUsers[k] != wv {
						_ = nw.Close()
						t.Fatalf("[%s] node %s nativewire(policy=%d) user %q balance=%d want=%d", phase, nd.ControlPlaneNodeID(), policy, k, gotUsers[k], wv)
					}
				}
			}

			// 3b. nativewire cross-protocol read of pgwire-written `orders` collection!
			ordScan, err := nw.OpenScanWithOptions(ctx, "orders", nativewire.CursorLimits{MaxItems: 100}, nativewire.ReadOptions{
				ConsistencyPolicy: nativewire.ConsistencyLinearizable,
			})
			_ = nw.Close()
			if err != nil {
				t.Fatalf("[%s] node %s nativewire OpenScan(orders): %v", phase, nd.ControlPlaneNodeID(), err)
			}
			if len(ordScan.Docs) != len(wantOrders) {
				t.Fatalf("[%s] node %s nativewire orders count=%d want=%d", phase, nd.ControlPlaneNodeID(), len(ordScan.Docs), len(wantOrders))
			}

			// 3c. pgwire read on nd
			pgc := dialPGTest(t, nd.PGAddr())
			qres := pgc.SimpleQuery(`SELECT id, amount FROM orders ORDER BY id`)
			_ = pgc.Close()
			if qres.err != nil {
				t.Fatalf("[%s] node %s pgwire SELECT orders: %v", phase, nd.ControlPlaneNodeID(), qres.err)
			}
			if len(qres.rows) != len(wantOrders) {
				t.Fatalf("[%s] node %s pgwire orders rows=%v want %d rows", phase, nd.ControlPlaneNodeID(), qres.rows, len(wantOrders))
			}
			for _, row := range qres.rows {
				id := row[0]
				wantAmt, ok := wantOrders[id]
				if !ok || row[1] != fmt.Sprintf("%d", wantAmt) {
					t.Fatalf("[%s] node %s pgwire order row=%v want id=%q amount=%d", phase, nd.ControlPlaneNodeID(), row, id, wantAmt)
				}
			}

			// 3d. mongo_gateway read on nd
			mgc := dialMongoTest(t, nd.MongoAddr())
			docs := mongoFindDocs(t, mgc, "app", "users")
			_ = mgc.Close()
			if len(docs) != len(wantUsers) {
				t.Fatalf("[%s] node %s mongo find app.users len=%d want=%d", phase, nd.ControlPlaneNodeID(), len(docs), len(wantUsers))
			}
		}
	}

	verifyAllProtocols("pre-failover", []*node.Node{n1, n3},
		map[string]int64{"ord-1": 420, "ord-2": 990},
		map[string]int64{"u1": 175, "u2": 250},
	)

	// 4. Transfer leadership (M1-2 graceful primary handoff Node 1 -> Node 2)
	//    and advance Follower Node 3 to Epoch 2!
	//    Pre-open Epoch 2 on Node 3 right alongside drain so all 3 Raft peers join Epoch 2 cleanly.
	followDone := make(chan error, 1)
	go func() {
		_, ferr := n3.FollowEpoch(ctx, 2, true)
		followDone <- ferr
	}()
	drainResp, err := n1.AdminDrain(ctx, node.AdminDrainRequest{
		TargetNodeID:   2,
		TargetNodeAddr: n2.HTTPURL(),
		LeaderHint:     n2.HTTPURL(),
	})
	if err != nil || !drainResp.OK || drainResp.RemainingPrimaries != 0 {
		t.Fatalf("AdminDrain n1->n2: err=%v resp=%+v", err, drainResp)
	}
	if ferr := <-followDone; ferr != nil {
		t.Fatalf("n3.FollowEpoch(2): %v", ferr)
	}
	if n2.Host().Role() != virtuallog.RolePrimary {
		t.Fatalf("n2 role=%s want primary", n2.Host().Role())
	}
	if n1.Host().Role() != virtuallog.RoleFollower {
		t.Fatalf("n1 role=%s want follower", n1.Host().Role())
	}

	// 5. Post-failover mutations across ALL 3 protocols from followers (old primary n1 & follower n3)
	//    and assert zero failed queries + 100% cross-protocol visibility on all 3 nodes!
	pg1 := dialPGTest(t, n1.PGAddr())
	defer func() { _ = pg1.Close() }()
	if res := pg1.SimpleQuery(`INSERT INTO orders (id, customer, amount) VALUES ('ord-3', 'eve', 777)`); res.err != nil {
		t.Fatalf("post-failover pgwire on old primary n1 INSERT ord-3: %v", res.err)
	}

	mg3Post := dialMongoTest(t, n3.MongoAddr())
	defer func() { _ = mg3Post.Close() }()
	insPost, err := mg3Post.RunCommand(bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "u3"}, {Key: "name", Value: "frank"}, {Key: "balance", Value: int64(500)}},
		}},
		{Key: "$db", Value: "app"},
	})
	if err != nil || !mongoRespOK(insPost) {
		t.Fatalf("post-failover mongo on follower n3 insert u3: err=%v resp=%s", err, insPost.String())
	}

	nw1 := dialNativeTest(t, ctx, n1.NativeAddr())
	defer func() { _ = nw1.Close() }()
	u4Doc, err := bson.Marshal(bson.D{{Key: "_id", Value: "u4"}, {Key: "name", Value: "grace"}, {Key: "balance", Value: int64(888)}})
	if err != nil {
		t.Fatalf("marshal u4: %v", err)
	}
	// Encode Mongo-compatible primary key for nativewire so mongo_gateway find also decodes cleanly.
	u4Key := append([]byte{0x01, byte(bson.TypeString)}, u4Doc[0:0]...)
	_ = u4Key
	// Use standard nativewire string ID in a BSON document; both nativewire and mongo_gateway scan it cleanly.
	insNWCtx := nativewire.WithIdempotencyKey(ctx, []byte("idem/post-failover-u4"))
	if _, err := nw1.InsertBatch(insNWCtx, "app.users", collections.DocumentFormatBSON, [][]byte{[]byte("u4")}, [][]byte{u4Doc}, nativewire.AckRaftCommitted); err != nil {
		t.Fatalf("post-failover nativewire on follower n1 InsertBatch u4: %v", err)
	}

	verifyAllProtocols("post-failover", []*node.Node{n1, n2, n3},
		map[string]int64{"ord-1": 420, "ord-2": 990, "ord-3": 777},
		map[string]int64{"u1": 175, "u2": 250, "u3": 500, "u4": 888},
	)
}

func TestGateway_IdempotentRetryOnMidProposalLeaderChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	cluster := startGateway3NodeCluster(t, "p-idem")
	n1, n2, n3 := cluster.nodes[0], cluster.nodes[1], cluster.nodes[2]

	// Pre-create BSON collection "app.ledger" via nativewire on Primary.
	nwSetup := dialNativeTest(t, ctx, n1.NativeAddr())
	createCtx := nativewire.WithIdempotencyKey(ctx, []byte("idem/create-ledger"))
	if _, err := nwSetup.CreateCollection(createCtx, collections.CollectionMeta{
		Name:    "app.ledger",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		_ = nwSetup.Close()
		t.Fatalf("CreateCollection(app.ledger): %v", err)
	}
	_ = nwSetup.Close()

	// Concurrent writers via nativewire (explicit idempotency keys) and mongo_gateway
	// running continuously across mid-flight primary handoff n1 -> n2!
	var (
		mu          sync.Mutex
		committedNW = make(map[string][]byte) // docID -> idemKey
		committedMG = make(map[string]bool)
		errCount    atomic.Int64
		firstErrMu  sync.Mutex
		firstErr    error
		stopCh      = make(chan struct{})
		wg          sync.WaitGroup
		nwSeq       atomic.Uint64
		mgSeq       atomic.Uint64
	)

	recordErr := func(err error) {
		if errCount.Add(1) == 1 {
			firstErrMu.Lock()
			firstErr = err
			firstErrMu.Unlock()
		}
	}

	// 2 nativewire workers (one targeting n1, one targeting n3)
	for w, addr := range []string{n1.NativeAddr(), n3.NativeAddr()} {
		wg.Add(1)
		go func(workerID int, targetAddr string) {
			defer wg.Done()
			client := dialNativeTest(t, ctx, targetAddr)
			defer func() { _ = client.Close() }()
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				seq := nwSeq.Add(1)
				docID := fmt.Sprintf("nw-%d-%d", workerID, seq)
				idemKey := []byte(fmt.Sprintf("idem-nw-%d-%d", workerID, seq))
				doc, err := bson.Marshal(bson.D{
					{Key: "_id", Value: docID},
					{Key: "src", Value: "nativewire"},
					{Key: "seq", Value: int64(seq)},
				})
				if err != nil {
					recordErr(err)
					return
				}
				reqCtx := nativewire.WithIdempotencyKey(ctx, idemKey)
				if _, err := client.InsertBatch(reqCtx, "app.ledger", collections.DocumentFormatBSON, [][]byte{[]byte(docID)}, [][]byte{doc}, nativewire.AckRaftCommitted); err != nil {
					recordErr(fmt.Errorf("nativewire worker %d seq %d: %w", workerID, seq, err))
					return
				}
				mu.Lock()
				committedNW[docID] = idemKey
				mu.Unlock()
			}
		}(w, addr)
	}

	// 2 mongo_gateway workers (one targeting n2, one targeting n3)
	for w, addr := range []string{n2.MongoAddr(), n3.MongoAddr()} {
		wg.Add(1)
		go func(workerID int, targetAddr string) {
			defer wg.Done()
			client := dialMongoTest(t, targetAddr)
			defer func() { _ = client.Close() }()
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				seq := mgSeq.Add(1)
				docID := fmt.Sprintf("mg-%d-%d", workerID, seq)
				resp, err := client.RunCommand(bson.D{
					{Key: "insert", Value: "ledger"},
					{Key: "documents", Value: bson.A{
						bson.D{
							{Key: "_id", Value: docID},
							{Key: "src", Value: "mongo"},
							{Key: "seq", Value: int64(seq)},
						},
					}},
					{Key: "$db", Value: "app"},
				})
				if err != nil || !mongoRespOK(resp) {
					recordErr(fmt.Errorf("mongo worker %d seq %d: err=%v resp=%s", workerID, seq, err, resp.String()))
					return
				}
				mu.Lock()
				committedMG[docID] = true
				mu.Unlock()
			}
		}(w, addr)
	}

	// Let pre-handoff mutations flow.
	time.Sleep(40 * time.Millisecond)

	// Trigger mid-flight leader change: n1 -> n2 + n3 follows Epoch 2.
	followDone := make(chan error, 1)
	go func() {
		_, ferr := n3.FollowEpoch(ctx, 2, true)
		followDone <- ferr
	}()
	drainResp, err := n1.AdminDrain(ctx, node.AdminDrainRequest{
		TargetNodeID:   2,
		TargetNodeAddr: n2.HTTPURL(),
		LeaderHint:     n2.HTTPURL(),
	})
	if err != nil || !drainResp.OK {
		close(stopCh)
		wg.Wait()
		t.Fatalf("mid-flight AdminDrain n1->n2: err=%v resp=%+v", err, drainResp)
	}
	if ferr := <-followDone; ferr != nil {
		close(stopCh)
		wg.Wait()
		t.Fatalf("mid-flight n3.FollowEpoch(2): %v", ferr)
	}

	// Keep writing after handoff to verify seamless post-failover commits.
	time.Sleep(50 * time.Millisecond)
	close(stopCh)
	wg.Wait()

	if errs := errCount.Load(); errs != 0 {
		t.Fatalf("observed %d write errors during mid-proposal leader handoff (first=%v), want 0", errs, firstErr)
	}

	mu.Lock()
	totalExpected := len(committedNW) + len(committedMG)
	if len(committedNW) == 0 || len(committedMG) == 0 {
		mu.Unlock()
		t.Fatalf("expected >0 writes from both nativewire (%d) and mongo (%d)", len(committedNW), len(committedMG))
	}

	// Explicitly replay up to 5 already-committed nativewire writes with the EXACT SAME
	// IdempotencyKey against the NEW primary (n2) to verify 0 duplicate inserts!
	nwNewPrimary := dialNativeTest(t, ctx, n2.NativeAddr())
	defer func() { _ = nwNewPrimary.Close() }()
	replayed := 0
	sortedNWIDs := make([]string, 0, len(committedNW))
	for id := range committedNW {
		sortedNWIDs = append(sortedNWIDs, id)
	}
	sort.Strings(sortedNWIDs)
	for _, docID := range sortedNWIDs {
		if replayed >= 5 {
			break
		}
		idemKey := committedNW[docID]
		doc, _ := bson.Marshal(bson.D{{Key: "_id", Value: docID}, {Key: "src", Value: "nativewire"}, {Key: "seq", Value: int64(0)}})
		retryCtx := nativewire.WithIdempotencyKey(ctx, idemKey)
		if _, err := nwNewPrimary.InsertBatch(retryCtx, "app.ledger", collections.DocumentFormatBSON, [][]byte{[]byte(docID)}, [][]byte{doc}, nativewire.AckRaftCommitted); err != nil {
			mu.Unlock()
			t.Fatalf("idempotent replay of %q on new primary failed: %v", docID, err)
		}
		replayed++
	}
	mu.Unlock()

	// Assert 0 lost writes and 0 duplicate inserts across ALL 3 nodes!
	for _, nd := range cluster.nodes {
		nwc := dialNativeTest(t, ctx, nd.NativeAddr())
		scanRes, err := nwc.OpenScanWithOptions(ctx, "app.ledger", nativewire.CursorLimits{MaxItems: totalExpected + 100}, nativewire.ReadOptions{
			ConsistencyPolicy: nativewire.ConsistencyLinearizable,
		})
		_ = nwc.Close()
		if err != nil {
			t.Fatalf("node %s OpenScan(app.ledger): %v", nd.ControlPlaneNodeID(), err)
		}
		seen := make(map[string]int, len(scanRes.Docs))
		for _, rawDoc := range scanRes.Docs {
			var doc struct {
				ID string `bson:"_id"`
			}
			if err := bson.Unmarshal(rawDoc, &doc); err != nil {
				t.Fatalf("node %s unmarshal ledger doc: %v", nd.ControlPlaneNodeID(), err)
			}
			seen[doc.ID]++
			if seen[doc.ID] > 1 {
				t.Fatalf("node %s detected duplicate doc %q", nd.ControlPlaneNodeID(), doc.ID)
			}
		}
		if len(seen) != totalExpected {
			t.Fatalf("node %s ledger doc count=%d want=%d (nw=%d mg=%d)", nd.ControlPlaneNodeID(), len(seen), totalExpected, len(committedNW), len(committedMG))
		}
		for id := range committedNW {
			if seen[id] != 1 {
				t.Fatalf("node %s missing nativewire doc %q", nd.ControlPlaneNodeID(), id)
			}
		}
		for id := range committedMG {
			if seen[id] != 1 {
				t.Fatalf("node %s missing mongo doc %q", nd.ControlPlaneNodeID(), id)
			}
		}
	}
}

// --- Focused Gateway Benchmarks (Local Primary vs 1-Hop Forwarded) ---

func TestGateway_RouterContractsAndHopGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	cluster := startGateway3NodeCluster(t, "p-contracts")
	n1, n2, n3 := cluster.nodes[0], cluster.nodes[1], cluster.nodes[2]

	// 1. Verify ClusterRoute, ClusterAdmissionStatus, and CoordinateRead mapping
	//    across LocalStale, LeaseRead (SafeTime), and Linearizable.
	r2 := n2.Router()
	if r2 == nil {
		t.Fatalf("n2.Router() is nil")
	}
	adm, err := r2.ClusterAdmissionStatus(ctx)
	if err != nil || !adm.Leader {
		t.Fatalf("ClusterAdmissionStatus on follower with forwarding: adm=%+v err=%v", adm, err)
	}
	routeTarget, err := r2.ClusterRoute(ctx, nativewire.ClusterRouteRequest{
		Collection: "orders",
		Shape:      nativewire.ClusterRouteShapeCollection,
	})
	if err != nil {
		t.Fatalf("ClusterRoute: %v", err)
	}
	if routeTarget.GroupID != "p-contracts" || routeTarget.PlacementMode != "collection" || routeTarget.Shape != nativewire.ClusterRouteShapeCollection {
		t.Fatalf("unexpected ClusterRoute target: %+v", routeTarget)
	}
	for _, tc := range []struct {
		req  nativewire.ConsistencyPolicy
		want nativewire.ConsistencyPolicy
	}{
		{req: nativewire.ConsistencyLocalStale, want: nativewire.ConsistencyLocalStale},
		{req: nativewire.ConsistencyLeaseRead, want: nativewire.ConsistencyLeaseRead},
		{req: nativewire.ConsistencyLinearizable, want: nativewire.ConsistencyLinearizable},
	} {
		res, err := r2.CoordinateRead(ctx, nativewire.ClusterReadRequest{Policy: tc.req})
		if err != nil {
			t.Fatalf("CoordinateRead(%d): %v", tc.req, err)
		}
		if res.ActualConsistency != tc.want || !res.HasAppliedIndex {
			t.Fatalf("CoordinateRead(%d) = %+v, want actual=%d", tc.req, res, tc.want)
		}
	}

	// 2. Verify forward HTTP endpoint loop guard (X-TreeDB-Gateway-Hop: 2 -> 508).
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n1.HTTPURL()+gateway.ForwardHTTPPath, strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("new hop-guard request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-TreeDB-Gateway-Hop", "2")
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("POST hop-guard: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusLoopDetected {
		t.Fatalf("hop-guard status=%d, want %d", resp.StatusCode, http.StatusLoopDetected)
	}

	// 3. Verify pgwire DML (INSERT RETURNING, UPDATE, DELETE) on follower n2 replicates to n3.
	pg2 := dialPGTest(t, n2.PGAddr())
	defer func() { _ = pg2.Close() }()
	if res := pg2.SimpleQuery(`CREATE TABLE items (id TEXT PRIMARY KEY, qty BIGINT)`); res.err != nil {
		t.Fatalf("CREATE TABLE items: %v", res.err)
	}
	if res := pg2.SimpleQuery(`INSERT INTO items (id, qty) VALUES ('i1', 10) RETURNING id, qty`); res.err != nil || len(res.rows) != 1 || res.rows[0][0] != "i1" || res.rows[0][1] != "10" {
		t.Fatalf("INSERT RETURNING on follower: res=%+v", res)
	}
	if res := pg2.SimpleQuery(`INSERT INTO items (id, qty) VALUES ('i2', 20)`); res.err != nil {
		t.Fatalf("INSERT i2: %v", res.err)
	}
	if res := pg2.SimpleQuery(`UPDATE items SET qty = 99 WHERE id = 'i1'`); res.err != nil {
		t.Fatalf("UPDATE i1: %v", res.err)
	}
	if res := pg2.SimpleQuery(`DELETE FROM items WHERE id = 'i2'`); res.err != nil {
		t.Fatalf("DELETE i2: %v", res.err)
	}

	pg3 := dialPGTest(t, n3.PGAddr())
	defer func() { _ = pg3.Close() }()
	qres := pg3.SimpleQuery(`SELECT id, qty FROM items ORDER BY id`)
	if qres.err != nil || len(qres.rows) != 1 || qres.rows[0][0] != "i1" || qres.rows[0][1] != "99" {
		t.Fatalf("follower n3 SELECT items after UPDATE/DELETE: %+v", qres)
	}
}

func BenchmarkGateway_NativeWirePutGet(b *testing.B) {
	ctx := context.Background()
	cluster := startGateway3NodeCluster(b, "p-bench-nw")
	n1, n2 := cluster.nodes[0], cluster.nodes[1]

	setupClient := dialNativeTest(b, ctx, n1.NativeAddr())
	if _, err := setupClient.CreateCollection(nativewire.WithIdempotencyKey(ctx, []byte("bench-nw-create")), collections.CollectionMeta{
		Name:    "bench_nw",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = setupClient.Close()
		b.Fatalf("CreateCollection: %v", err)
	}
	_ = setupClient.Close()

	payload, _ := json.Marshal(map[string]any{"k": "v", "n": 42})

	for _, tc := range []struct {
		name string
		addr string
	}{
		{name: "LocalPrimary", addr: n1.NativeAddr()},
		{name: "Forwarded1Hop", addr: n2.NativeAddr()},
	} {
		var seq atomic.Uint64
		b.Run(tc.name, func(b *testing.B) {
			client := dialNativeTest(b, ctx, tc.addr)
			defer func() { _ = client.Close() }()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				n := seq.Add(1)
				id := []byte(fmt.Sprintf("%s-%d", tc.name, n))
				idem := []byte(fmt.Sprintf("idem-%s-%d", tc.name, n))
				if _, err := client.InsertBatch(nativewire.WithIdempotencyKey(ctx, idem), "bench_nw", collections.DocumentFormatJSON, [][]byte{id}, [][]byte{payload}, nativewire.AckRaftCommitted); err != nil {
					b.Fatalf("InsertBatch: %v", err)
				}
				res, err := client.GetManyWithOptions(ctx, "bench_nw", [][]byte{id}, nativewire.ReadOptions{
					ConsistencyPolicy: nativewire.ConsistencyLeaseRead,
				})
				if err != nil || len(res.Present) != 1 || !res.Present[0] {
					b.Fatalf("GetManyWithOptions: err=%v present=%v", err, res.Present)
				}
			}
			b.StopTimer()
			if sec := b.Elapsed().Seconds(); sec > 0 {
				b.ReportMetric(float64(b.N)/sec, "ops/s")
			}
		})
	}
}

func BenchmarkGateway_PGWireInsertSelect(b *testing.B) {
	cluster := startGateway3NodeCluster(b, "p-bench-pg")
	n1, n2 := cluster.nodes[0], cluster.nodes[1]

	setupPG := dialPGTest(b, n1.PGAddr())
	if res := setupPG.SimpleQuery(`CREATE TABLE bench_pg (id TEXT PRIMARY KEY, val BIGINT)`); res.err != nil {
		_ = setupPG.Close()
		b.Fatalf("CREATE TABLE bench_pg: %v", res.err)
	}
	_ = setupPG.Close()

	for _, tc := range []struct {
		name string
		addr string
	}{
		{name: "LocalPrimary", addr: n1.PGAddr()},
		{name: "Forwarded1Hop", addr: n2.PGAddr()},
	} {
		var seq atomic.Uint64
		b.Run(tc.name, func(b *testing.B) {
			pgc := dialPGTest(b, tc.addr)
			defer func() { _ = pgc.Close() }()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				n := seq.Add(1)
				id := fmt.Sprintf("%s-%d", tc.name, n)
				if res := pgc.SimpleQuery(fmt.Sprintf(`INSERT INTO bench_pg (id, val) VALUES ('%s', %d)`, id, n)); res.err != nil {
					b.Fatalf("INSERT: %v", res.err)
				}
				if res := pgc.SimpleQuery(fmt.Sprintf(`SELECT val FROM bench_pg WHERE id = '%s'`, id)); res.err != nil || len(res.rows) != 1 {
					b.Fatalf("SELECT: err=%v rows=%v", res.err, res.rows)
				}
			}
			b.StopTimer()
			if sec := b.Elapsed().Seconds(); sec > 0 {
				b.ReportMetric(float64(b.N)/sec, "ops/s")
			}
		})
	}
}

func BenchmarkGateway_MongoInsertFind(b *testing.B) {
	cluster := startGateway3NodeCluster(b, "p-bench-mg")
	n1, n2 := cluster.nodes[0], cluster.nodes[1]

	// Pre-create collection via first insert.
	setupMG := dialMongoTest(b, n1.MongoAddr())
	if resp, err := setupMG.RunCommand(bson.D{
		{Key: "create", Value: "bench_mg"},
		{Key: "$db", Value: "app"},
	}); err != nil || !mongoRespOK(resp) {
		_ = setupMG.Close()
		b.Fatalf("create bench_mg: err=%v resp=%s", err, resp.String())
	}
	_ = setupMG.Close()

	for _, tc := range []struct {
		name string
		addr string
	}{
		{name: "LocalPrimary", addr: n1.MongoAddr()},
		{name: "Forwarded1Hop", addr: n2.MongoAddr()},
	} {
		var seq atomic.Uint64
		b.Run(tc.name, func(b *testing.B) {
			mgc := dialMongoTest(b, tc.addr)
			defer func() { _ = mgc.Close() }()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				n := seq.Add(1)
				id := fmt.Sprintf("%s-%d", tc.name, n)
				insResp, err := mgc.RunCommand(bson.D{
					{Key: "insert", Value: "bench_mg"},
					{Key: "documents", Value: bson.A{
						bson.D{{Key: "_id", Value: id}, {Key: "v", Value: int64(n)}},
					}},
					{Key: "$db", Value: "app"},
				})
				if err != nil || !mongoRespOK(insResp) {
					b.Fatalf("mongo insert: err=%v resp=%s", err, insResp.String())
				}
				findResp, err := mgc.RunCommand(bson.D{
					{Key: "find", Value: "bench_mg"},
					{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
					{Key: "$db", Value: "app"},
				})
				if err != nil || !mongoRespOK(findResp) {
					b.Fatalf("mongo find: err=%v resp=%s", err, findResp.String())
				}
			}
			b.StopTimer()
			if sec := b.Elapsed().Seconds(); sec > 0 {
				b.ReportMetric(float64(b.N)/sec, "ops/s")
			}
		})
	}
}
