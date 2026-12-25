package gateway_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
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
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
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

	// 2. Verify forward HTTP endpoint strict hop guard:
	//    missing header -> 400, hop=0 -> 508, hop=2 -> 508.
	httpClient := &http.Client{Timeout: 5 * time.Second}
	for _, tc := range []struct {
		name   string
		hop    string
		status int
	}{
		{name: "missing", hop: "", status: http.StatusBadRequest},
		{name: "zero", hop: "0", status: http.StatusLoopDetected},
		{name: "negative", hop: "-1", status: http.StatusLoopDetected},
		{name: "multi_hop", hop: "2", status: http.StatusLoopDetected},
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, n1.HTTPURL()+gateway.ForwardHTTPPath, strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("new hop-guard request (%s): %v", tc.name, err)
		}
		req.Header.Set("Content-Type", "application/json")
		if tc.hop != "" {
			req.Header.Set("X-TreeDB-Gateway-Hop", tc.hop)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("POST hop-guard (%s): %v", tc.name, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.status {
			t.Fatalf("hop-guard (%s) status=%d, want %d", tc.name, resp.StatusCode, tc.status)
		}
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

// --- Review-Driven Security, Persistence, TLS, and Protocol Regression Tests ---

func TestGateway_CloseReopenAndSnapshotRestorePersistence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	dataDir := filepath.Join(t.TempDir(), "node-persist")
	snapDir := filepath.Join(t.TempDir(), "snaps")
	raftAddr := reserveTCPAddr(t)

	openSingleNode := func(dir, p2pBootstrapURL string) *node.Node {
		t.Helper()
		nd, err := node.NewNode(ctx, node.NodeConfig{
			Mode:           node.ModeSelfHosted,
			NodeID:         1,
			OwnerID:        "node-1",
			PartitionID:    "p-persist",
			Epoch:          1,
			Role:           virtuallog.RolePrimary,
			DataDir:        dir,
			SnapshotDir:    snapDir,
			P2PSnapshotURL: p2pBootstrapURL,
			HTTPAddr:       "127.0.0.1:0",
			RaftAddr:       raftAddr,
			P2PAddr:        "127.0.0.1:0",
			NativeAddr:     "127.0.0.1:0",
			PGAddr:         "127.0.0.1:0",
			MongoAddr:      "127.0.0.1:0",
			PollInterval:   5 * time.Millisecond,
			TickInterval:   10 * time.Millisecond,
			ElectionTick:   10,
			HeartbeatTick:  1,
			DisableWALSync: true,
		})
		if err != nil {
			t.Fatalf("NewNode(dir=%s): %v", dir, err)
		}
		return nd
	}

	n1 := openSingleNode(dataDir, "")

	// 1. Write via all 3 protocols on n1.
	pg1 := dialPGTest(t, n1.PGAddr())
	if res := pg1.SimpleQuery(`CREATE TABLE ledger (id TEXT PRIMARY KEY, val BIGINT)`); res.err != nil {
		t.Fatalf("pg CREATE TABLE ledger: %v", res.err)
	}
	if res := pg1.SimpleQuery(`INSERT INTO ledger (id, val) VALUES ('row-1', 1234)`); res.err != nil {
		t.Fatalf("pg INSERT ledger: %v", res.err)
	}
	_ = pg1.Close()

	mg1 := dialMongoTest(t, n1.MongoAddr())
	if resp, err := mg1.RunCommand(bson.D{
		{Key: "insert", Value: "profiles"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "p1"}, {Key: "name", Value: "ada"}},
		}},
		{Key: "$db", Value: "app"},
	}); err != nil || !mongoRespOK(resp) {
		t.Fatalf("mongo insert profiles: err=%v resp=%s", err, resp.String())
	}
	_ = mg1.Close()

	nw1 := dialNativeTest(t, ctx, n1.NativeAddr())
	if _, err := nw1.CreateCollection(nativewire.WithIdempotencyKey(ctx, []byte("idem/persist-create-kv")), collections.CollectionMeta{
		Name:    "events",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("nativewire CreateCollection(events): %v", err)
	}
	if _, err := nw1.InsertBatch(nativewire.WithIdempotencyKey(ctx, []byte("idem/persist-insert-ev")), "events", collections.DocumentFormatJSON, [][]byte{[]byte("e1")}, [][]byte{[]byte(`{"kind":"boot"}`)}, nativewire.AckRaftCommitted); err != nil {
		t.Fatalf("nativewire InsertBatch(events): %v", err)
	}
	_ = nw1.Close()

	// Verify NO split-brain <DataDir>/collections directory exists!
	if _, err := os.Stat(filepath.Join(dataDir, "collections")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no split-brain <DataDir>/collections directory, stat err=%v", err)
	}

	// Export a P2P snapshot cut BEFORE closing n1, and restore it onto a brand-new node!
	if _, _, _, err := n1.Checkpoint(ctx); err != nil {
		t.Fatalf("n1.Checkpoint: %v", err)
	}
	p2pURL := n1.P2PSnapshotURL()
	if p2pURL == "" {
		t.Fatalf("expected non-empty P2PSnapshotURL")
	}

	// Restore onto a completely fresh data directory using ONLY the P2P snapshot
	// (empty WAL dir -> proves all 3 protocols' data lives atomically inside PartitionHost.DB()!).
	restoredDir := filepath.Join(t.TempDir(), "node-restored")
	nRestored, err := node.NewNode(ctx, node.NodeConfig{
		Mode:               node.ModeSelfHosted,
		NodeID:             1,
		OwnerID:            "node-restored",
		PartitionID:        "p-persist",
		Epoch:              1,
		Role:               virtuallog.RolePrimary,
		DataDir:            restoredDir,
		DisableP2PSnapshot: true,
		P2PSnapshotURL:     p2pURL,
		HTTPAddr:           "127.0.0.1:0",
		RaftAddr:           reserveTCPAddr(t),
		NativeAddr:         "127.0.0.1:0",
		PGAddr:             "127.0.0.1:0",
		MongoAddr:          "127.0.0.1:0",
		PollInterval:       5 * time.Millisecond,
		TickInterval:       10 * time.Millisecond,
		ElectionTick:       10,
		HeartbeatTick:      1,
		DisableWALSync:     true,
	})
	if err != nil {
		t.Fatalf("NewNode restored from P2P snapshot: %v", err)
	}

	verifyData := func(label string, nd *node.Node) {
		t.Helper()
		pgc := dialPGTest(t, nd.PGAddr())
		defer func() { _ = pgc.Close() }()
		qres := pgc.SimpleQuery(`SELECT id, val FROM ledger ORDER BY id`)
		if qres.err != nil || len(qres.rows) != 1 || qres.rows[0][0] != "row-1" || qres.rows[0][1] != "1234" {
			t.Fatalf("[%s] pg SELECT ledger: %+v", label, qres)
		}

		mgc := dialMongoTest(t, nd.MongoAddr())
		defer func() { _ = mgc.Close() }()
		docs := mongoFindDocs(t, mgc, "app", "profiles")
		if len(docs) != 1 || docs[0].Lookup("name").StringValue() != "ada" {
			t.Fatalf("[%s] mongo find profiles: len=%d", label, len(docs))
		}

		nwc := dialNativeTest(t, ctx, nd.NativeAddr())
		defer func() { _ = nwc.Close() }()
		got, err := nwc.GetManyWithOptions(ctx, "events", [][]byte{[]byte("e1")}, nativewire.ReadOptions{
			ConsistencyPolicy: nativewire.ConsistencyLinearizable,
		})
		if err != nil || len(got.Present) != 1 || !got.Present[0] || string(got.Docs[0]) != `{"kind":"boot"}` {
			t.Fatalf("[%s] nativewire GetMany(events/e1): err=%v present=%v docs=%q", label, err, got.Present, got.Docs)
		}
	}

	verifyData("p2p-snapshot-restored", nRestored)
	if err := nRestored.Close(ctx); err != nil {
		t.Fatalf("nRestored.Close: %v", err)
	}

	// Close and reopen n1 on the SAME dataDir to verify clean restart persistence.
	if err := n1.Close(ctx); err != nil {
		t.Fatalf("n1.Close: %v", err)
	}
	n1Reopened := openSingleNode(dataDir, "")
	defer func() { _ = n1Reopened.Close(context.Background()) }()
	verifyData("close-reopen", n1Reopened)
}

func TestGateway_PGWireSecurityCopyRollbackAndSQLLexer(t *testing.T) {
	// 1. Unit tests for SQL token lexer classification (fail-closed toward mutating).
	lexerCases := []struct {
		sql      string
		mutating bool
	}{
		{`SELECT 1`, false},
		{`SELECT 'DELETE FROM t'`, false},
		{`SELECT E'safe \' DELETE string'`, false},
		{`SELECT e'safe \\' || 'ok'`, false},
		{`/* INSERT INTO t VALUES (1) */ SELECT * FROM t`, false},
		{`-- UPDATE t SET x=1
		  SELECT * FROM t`, false},
		{`SELECT $tag$DROP TABLE t$tag$`, false},
		{`WITH x AS (SELECT 1) SELECT * FROM x`, false},
		{`EXPLAIN SELECT * FROM t`, false},
		{`WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d`, true},
		{`WITH x AS (SELECT E'\'' AS a), y AS (DELETE FROM t RETURNING *) SELECT * FROM y`, true},
		{"WITH x AS (SELECT 1)\nINSERT INTO t VALUES (1)", true},
		{`EXPLAIN ANALYZE DELETE FROM t`, true},
		{`EXPLAIN (ANALYZE true) SELECT * FROM t`, true},
		{`COPY t FROM STDIN`, true},
		{`CREATE TABLE t (id INT)`, true},
		{`UNKNOWN_CUSTOM_MUTATION foo`, true},
		// Unterminated literals & comments MUST fail closed as mutating.
		{`SELECT 'unterminated`, true},
		{`SELECT E'unterminated\'`, true},
		{`SELECT "unterminated`, true},
		{`SELECT $tag$unterminated`, true},
		{`/* unterminated comment`, true},
		{`/* /* nested unterminated */`, true},
	}
	for _, tc := range lexerCases {
		if got := gateway.IsMutatingSQL(tc.sql); got != tc.mutating {
			t.Fatalf("IsMutatingSQL(%q) = %v, want %v", tc.sql, got, tc.mutating)
		}
	}

	// 2. E2E tests on a 3-node cluster targeting Follower Node 2:
	//    - COPY fails closed with 0A000 (SQLStateFeatureNotSupported)
	//    - BEGIN; INSERT ...; ROLLBACK; fails closed and leaves 0 committed rows
	//    - BEGIN READ ONLY; SELECT ...; COMMIT; succeeds
	cluster := startGateway3NodeCluster(t, "p-pgsec")
	n1, n2 := cluster.nodes[0], cluster.nodes[1]

	pg2 := dialPGTest(t, n2.PGAddr())
	defer func() { _ = pg2.Close() }()

	if res := pg2.SimpleQuery(`CREATE TABLE accounts (id TEXT PRIMARY KEY, bal BIGINT)`); res.err != nil {
		t.Fatalf("CREATE TABLE accounts: %v", res.err)
	}

	// 2a. COPY must fail closed (0A000), never writing locally on Follower.
	copyRes := pg2.SimpleQuery(`COPY accounts FROM STDIN`)
	if copyRes.err == nil || !strings.Contains(copyRes.err.Error(), "0A000") {
		t.Fatalf("expected COPY on follower to fail closed with 0A000, got: %+v", copyRes)
	}

	// 2b. Explicit read-write BEGIN must fail closed so BEGIN; INSERT; ROLLBACK
	//     NEVER leaves phantom committed rows!
	beginRes := pg2.SimpleQuery(`BEGIN`)
	if beginRes.err == nil {
		// Even if a future version supports buffered BEGIN, INSERT + ROLLBACK
		// MUST still leave 0 rows!
		_ = pg2.SimpleQuery(`INSERT INTO accounts (id, bal) VALUES ('phantom', 999)`)
		_ = pg2.SimpleQuery(`ROLLBACK`)
	}
	checkPG := dialPGTest(t, n1.PGAddr())
	defer func() { _ = checkPG.Close() }()
	qres := checkPG.SimpleQuery(`SELECT id, bal FROM accounts`)
	if qres.err != nil || len(qres.rows) != 0 {
		t.Fatalf("expected 0 committed rows after rejected/rolled-back tx, got: %+v", qres)
	}

	// 2c. BEGIN READ ONLY MUST reject mutating SQL (both Exec and Query/RETURNING)
	//     with SQLSTATE 25006 and commit 0 rows!
	if res := pg2.SimpleQuery(`BEGIN READ ONLY`); res.err != nil {
		t.Fatalf("BEGIN READ ONLY before rejected INSERT: %v", res.err)
	}
	roIns := pg2.SimpleQuery(`INSERT INTO accounts (id, bal) VALUES ('ro-bypass', 777)`)
	if roIns.err == nil || !strings.Contains(roIns.err.Error(), "25006") {
		t.Fatalf("expected INSERT in BEGIN READ ONLY to fail with SQLSTATE 25006, got: %+v", roIns)
	}
	if res := pg2.SimpleQuery(`ROLLBACK`); res.err != nil {
		t.Fatalf("ROLLBACK after rejected INSERT in BEGIN READ ONLY: %v", res.err)
	}
	if res := pg2.SimpleQuery(`BEGIN READ ONLY`); res.err != nil {
		t.Fatalf("BEGIN READ ONLY before rejected INSERT RETURNING: %v", res.err)
	}
	roInsRet := pg2.SimpleQuery(`INSERT INTO accounts (id, bal) VALUES ('ro-bypass-ret', 888) RETURNING id`)
	if roInsRet.err == nil || !strings.Contains(roInsRet.err.Error(), "25006") {
		t.Fatalf("expected INSERT RETURNING in BEGIN READ ONLY to fail with SQLSTATE 25006, got: %+v", roInsRet)
	}
	if res := pg2.SimpleQuery(`ROLLBACK`); res.err != nil {
		t.Fatalf("ROLLBACK after rejected INSERT RETURNING in BEGIN READ ONLY: %v", res.err)
	}
	qresAfterRO := checkPG.SimpleQuery(`SELECT id, bal FROM accounts`)
	if qresAfterRO.err != nil || len(qresAfterRO.rows) != 0 {
		t.Fatalf("expected 0 committed rows after rejected writes in BEGIN READ ONLY, got: %+v", qresAfterRO)
	}

	// 2d. Autocommit INSERT on follower succeeds, and BEGIN READ ONLY SELECT succeeds.
	if res := pg2.SimpleQuery(`INSERT INTO accounts (id, bal) VALUES ('a1', 50)`); res.err != nil {
		t.Fatalf("autocommit INSERT on follower: %v", res.err)
	}
	if res := pg2.SimpleQuery(`BEGIN READ ONLY`); res.err != nil {
		t.Fatalf("BEGIN READ ONLY on follower: %v", res.err)
	}
	if res := pg2.SimpleQuery(`SELECT id, bal FROM accounts`); res.err != nil || len(res.rows) != 1 || res.rows[0][0] != "a1" || res.rows[0][1] != "50" {
		t.Fatalf("SELECT inside BEGIN READ ONLY: %+v", res)
	}
	if res := pg2.SimpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("COMMIT READ ONLY: %v", res.err)
	}
}

type gatewayTestPKI struct {
	caCert *x509.Certificate
	caKey  ed25519.PrivateKey
	caPEM  []byte
	serial atomic.Int64
}

func newGatewayTestPKI(t *testing.T) *gatewayTestPKI {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "treedb-gateway-test-ca"},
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
	p := &gatewayTestPKI{
		caCert: caCert,
		caKey:  priv,
		caPEM:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
	p.serial.Store(100)
	return p
}

func (p *gatewayTestPKI) issue(t *testing.T, role tlsconfig.Role, id string) (certPEM, keyPEM []byte) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	u, err := url.Parse(tlsconfig.FormatRoleURI(role, id))
	if err != nil {
		t.Fatalf("parse role URI: %v", err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(p.serial.Add(1)),
		Subject:      pkix.Name{CommonName: id},
		NotBefore:    now,
		NotAfter:     now.Add(2 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
		URIs:         []*url.URL{u},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, pub, p.caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

func (p *gatewayTestPKI) writeTLSConfig(t *testing.T, role tlsconfig.Role, id string, requireClient bool) node.TLSConfig {
	t.Helper()
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	certPEM, keyPEM := p.issue(t, role, id)
	if err := os.WriteFile(caPath, p.caPEM, 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return node.TLSConfig{
		CertFile:          certPath,
		KeyFile:           keyPath,
		CAFile:            caPath,
		RequireClientCert: requireClient,
	}
}

func (p *gatewayTestPKI) clientTLS(t *testing.T, role tlsconfig.Role, id string) *tls.Config {
	t.Helper()
	certPEM, keyPEM := p.issue(t, role, id)
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(p.caPEM)
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pair},
		RootCAs:      pool,
		ServerName:   "localhost",
	}
}

func TestGateway_ForwardSecurityMTLSAndSSRFAnd504(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 1. mTLS role enforcement on /v1/gateway/submit:
	//    RoleClient MUST be rejected with 403 Forbidden; RoleNode MUST be admitted.
	pki := newGatewayTestPKI(t)
	nd, err := node.NewNode(ctx, node.NodeConfig{
		Mode:               node.ModeSelfHosted,
		NodeID:             1,
		OwnerID:            "node-1",
		PartitionID:        "p-mtls",
		Epoch:              1,
		Role:               virtuallog.RolePrimary,
		DataDir:            filepath.Join(t.TempDir(), "node-1"),
		HTTPAddr:           "127.0.0.1:0",
		RaftAddr:           reserveTCPAddr(t),
		DisableP2PSnapshot: true,
		NativeAddr:         "127.0.0.1:0",
		PGAddr:             "127.0.0.1:0",
		MongoAddr:          "127.0.0.1:0",
		TLS:                pki.writeTLSConfig(t, tlsconfig.RoleNode, "node-1", true),
		DisableWALSync:     true,
	})
	if err != nil {
		t.Fatalf("NewNode mTLS: %v", err)
	}
	defer func() { _ = nd.Close(context.Background()) }()

	postSubmit := func(tc *tls.Config) int {
		client := &http.Client{
			Timeout:   5 * time.Second,
			Transport: &http.Transport{TLSClientConfig: tc},
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, nd.HTTPURL()+gateway.ForwardHTTPPath, strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("new req: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-TreeDB-Gateway-Hop", "1")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", gateway.ForwardHTTPPath, err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	if status := postSubmit(pki.clientTLS(t, tlsconfig.RoleClient, "client-1")); status != http.StatusForbidden {
		t.Fatalf("RoleClient on /v1/gateway/submit status=%d, want 403 Forbidden", status)
	}
	// RoleNode passes mTLS auth middleware and reaches JSON validation (400 on empty {}).
	if status := postSubmit(pki.clientTLS(t, tlsconfig.RoleNode, "node-2")); status != http.StatusBadRequest {
		t.Fatalf("RoleNode on /v1/gateway/submit status=%d, want 400 (passed auth)", status)
	}

	// 2. SSRF LeaderHint rejection & HTTP 504 failover retry:
	//    Set up a 3-node cluster where a rogue peer entry returns 504 + an
	//    unvalidated SSRF LeaderHint pointing at a trap HTTP server. Assert
	//    the trap server is NEVER dialed and the router retries cleanly to the
	//    real primary!
	var trapHits atomic.Int64
	trapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trapHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer trapSrv.Close()

	var timeoutHits atomic.Int64
	timeoutPeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timeoutHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusGatewayTimeout) // 504!
		_, _ = fmt.Fprintf(w, `{"ok":false,"code":"timeout","error":"simulated 504","leader_hint":%q}`, trapSrv.URL+"/evil?ssrf=1")
	}))
	defer timeoutPeer.Close()

	cluster := startGateway3NodeCluster(t, "p-ssrf-504")
	n1, n2 := cluster.nodes[0], cluster.nodes[1]
	// Inject the 504+SSRF peer at a lower ID (ID 10 -> wait, n1 is ID 1, so put
	// timeoutPeer at ID 1 and real n1 at ID 4 on Follower n2 so n2 hits 504 first!).
	n2.SetPeerHTTPAddrs(map[uint64]string{
		1: timeoutPeer.URL,
		2: n2.HTTPURL(),
		4: n1.HTTPURL(),
	})

	pg2 := dialPGTest(t, n2.PGAddr())
	defer func() { _ = pg2.Close() }()
	if res := pg2.SimpleQuery(`CREATE TABLE ssrf_check (id TEXT PRIMARY KEY)`); res.err != nil {
		t.Fatalf("pg follower CREATE TABLE across 504+SSRF peer: %v", res.err)
	}
	if timeoutHits.Load() == 0 {
		t.Fatalf("expected follower to hit simulated 504 peer before retrying to real primary")
	}
	if hits := trapHits.Load(); hits != 0 {
		t.Fatalf("SSRF trap server received %d requests, want 0", hits)
	}
}

func dialPGSSLTest(tb testing.TB, addr string, tlsCfg *tls.Config) *pgTestClient {
	tb.Helper()
	raw, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		tb.Fatalf("dial pgwire TLS %s: %v", addr, err)
	}
	// Send PostgreSQL v3 SSLRequest: [len=8][code=80877103].
	var sslReq [8]byte
	binary.BigEndian.PutUint32(sslReq[0:4], 8)
	binary.BigEndian.PutUint32(sslReq[4:8], 80877103)
	if _, err := raw.Write(sslReq[:]); err != nil {
		_ = raw.Close()
		tb.Fatalf("write SSLRequest: %v", err)
	}
	var reply [1]byte
	if _, err := io.ReadFull(raw, reply[:]); err != nil {
		_ = raw.Close()
		tb.Fatalf("read SSLRequest reply: %v", err)
	}
	if reply[0] != 'S' {
		_ = raw.Close()
		tb.Fatalf("SSLRequest reply = %q, want 'S'", reply[0])
	}
	tc := tls.Client(raw, tlsCfg)
	if err := tc.Handshake(); err != nil {
		_ = tc.Close()
		tb.Fatalf("pgwire TLS handshake: %v", err)
	}
	c := &pgTestClient{
		conn: tc,
		r:    bufio.NewReaderSize(tc, 32<<10),
		w:    bufio.NewWriterSize(tc, 32<<10),
	}
	// Send PostgreSQL v3.0 StartupMessage over the upgraded TLS conn.
	var payload bytes.Buffer
	_ = binary.Write(&payload, binary.BigEndian, uint32(196608))
	payload.WriteString("user\x00treedb\x00database\x00treedb\x00\x00")
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(4+payload.Len()))
	if _, err := c.w.Write(hdr[:]); err != nil {
		_ = tc.Close()
		tb.Fatalf("pg TLS startup hdr: %v", err)
	}
	if _, err := c.w.Write(payload.Bytes()); err != nil {
		_ = tc.Close()
		tb.Fatalf("pg TLS startup payload: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		_ = tc.Close()
		tb.Fatalf("pg TLS startup flush: %v", err)
	}
	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			_ = tc.Close()
			tb.Fatalf("pg TLS startup read: %v", err)
		}
		if msgType == 'E' {
			_ = tc.Close()
			tb.Fatalf("pg TLS startup error: %s", parsePGError(body))
		}
		if msgType == 'Z' {
			break
		}
	}
	return c
}

func TestGateway_MongoFollowerReadBarrierAndProtocolTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 1. Fresh write on Primary Node 1 -> IMMEDIATELY read via mongo_gateway find
	//    on Follower Node 3 with ZERO prior nativewire/pgwire calls on Node 3!
	cluster := startGateway3NodeCluster(t, "p-mg-barrier")
	n1, n3 := cluster.nodes[0], cluster.nodes[2]

	mg1 := dialMongoTest(t, n1.MongoAddr())
	defer func() { _ = mg1.Close() }()
	mg3 := dialMongoTest(t, n3.MongoAddr())
	defer func() { _ = mg3.Close() }()

	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("fresh-%d", i)
		resp, err := mg1.RunCommand(bson.D{
			{Key: "insert", Value: "items"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: id}, {Key: "seq", Value: int64(i)}},
			}},
			{Key: "$db", Value: "app"},
		})
		if err != nil || !mongoRespOK(resp) {
			t.Fatalf("primary mongo insert %s: err=%v resp=%s", id, err, resp.String())
		}
		// Immediately read on Follower Node 3 with zero sleep and zero prior calls on n3!
		findResp, err := mg3.RunCommand(bson.D{
			{Key: "find", Value: "items"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
			{Key: "$db", Value: "app"},
		})
		if err != nil || !mongoRespOK(findResp) {
			t.Fatalf("follower mongo find %s: err=%v resp=%s", id, err, findResp.String())
		}
		cursorDoc, _ := findResp.Lookup("cursor").DocumentOK()
		batch, _ := cursorDoc.Lookup("firstBatch").ArrayOK()
		vals, _ := batch.Values()
		if len(vals) != 1 {
			t.Fatalf("follower mongo find %s missed fresh primary write (got %d docs, want 1)", id, len(vals))
		}
	}

	// 1b. Partitioned/sealed follower MUST fail closed on MongoDB reads rather
	//     than silently serving stale local data!
	//     Seal Epoch 1 on n3's active loglet so ReadLinearizable fails closed
	//     with ErrEpochSealed immediately without waiting for election timeout.
	if _, err := n3.Host().VirtualLog().ActiveLoglet().Seal(ctx); err != nil {
		t.Fatalf("seal n3 active loglet: %v", err)
	}
	_ = mg3.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	staleResp, staleErr := mg3.RunCommand(bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	if staleErr == nil && mongoRespOK(staleResp) {
		t.Fatalf("expected sealed follower mongo find to fail closed, but got ok response: %s", staleResp.String())
	}

	// 2. TLS 1.3 across all 3 protocol listeners (nativewire TLS, mongo_gateway TLS,
	//    and pgwire PostgreSQL v3 SSLRequest STARTTLS + plaintext rejection).
	pki := newGatewayTestPKI(t)
	tlsNode, err := node.NewNode(ctx, node.NodeConfig{
		Mode:               node.ModeSelfHosted,
		NodeID:             1,
		OwnerID:            "node-tls",
		PartitionID:        "p-proto-tls",
		Epoch:              1,
		Role:               virtuallog.RolePrimary,
		DataDir:            filepath.Join(t.TempDir(), "node-tls"),
		HTTPAddr:           "127.0.0.1:0",
		RaftAddr:           reserveTCPAddr(t),
		DisableP2PSnapshot: true,
		NativeAddr:         "127.0.0.1:0",
		PGAddr:             "127.0.0.1:0",
		MongoAddr:          "127.0.0.1:0",
		TLS:                pki.writeTLSConfig(t, tlsconfig.RoleNode, "node-tls", true),
		DisableWALSync:     true,
	})
	if err != nil {
		t.Fatalf("NewNode TLS: %v", err)
	}
	defer func() { _ = tlsNode.Close(context.Background()) }()

	clientTLS := pki.clientTLS(t, tlsconfig.RoleClient, "client-tls")

	// 2a. nativewire over TLS 1.3
	nwConn, err := tls.Dial("tcp", tlsNode.NativeAddr(), clientTLS)
	if err != nil {
		t.Fatalf("tls.Dial nativewire: %v", err)
	}
	nwClient := nativewire.NewClient(nwConn)
	if err := nwClient.Hello(ctx); err != nil {
		_ = nwClient.Close()
		t.Fatalf("TLS nativewire Hello: %v", err)
	}
	if err := nwClient.Ping(ctx); err != nil {
		_ = nwClient.Close()
		t.Fatalf("TLS nativewire Ping: %v", err)
	}
	_ = nwClient.Close()

	// 2b. mongo_gateway over TLS 1.3
	mgConn, err := tls.Dial("tcp", tlsNode.MongoAddr(), clientTLS)
	if err != nil {
		t.Fatalf("tls.Dial mongo: %v", err)
	}
	mgTLS := &mongoTestClient{conn: mgConn, r: bufio.NewReaderSize(mgConn, 32<<10)}
	pingResp, err := mgTLS.RunCommand(bson.D{{Key: "ping", Value: int32(1)}, {Key: "$db", Value: "admin"}})
	_ = mgTLS.Close()
	if err != nil || !mongoRespOK(pingResp) {
		t.Fatalf("TLS mongo ping: err=%v resp=%s", err, pingResp.String())
	}

	// 2c. pgwire over PostgreSQL v3 SSLRequest (80877103 -> 'S' -> TLS 1.3)
	pgTLS := dialPGSSLTest(t, tlsNode.PGAddr(), clientTLS)
	if res := pgTLS.SimpleQuery(`SELECT 42`); res.err != nil || len(res.rows) != 1 || res.rows[0][0] != "42" {
		_ = pgTLS.Close()
		t.Fatalf("TLS pgwire SELECT 42: %+v", res)
	}
	_ = pgTLS.Close()

	// 2d. Plaintext PG client MUST be rejected fail-closed when TLS is enabled!
	plainConn, err := net.DialTimeout("tcp", tlsNode.PGAddr(), 5*time.Second)
	if err != nil {
		t.Fatalf("dial plaintext pgwire: %v", err)
	}
	var startup bytes.Buffer
	_ = binary.Write(&startup, binary.BigEndian, uint32(196608))
	startup.WriteString("user\x00treedb\x00\x00")
	var startupHdr [4]byte
	binary.BigEndian.PutUint32(startupHdr[:], uint32(4+startup.Len()))
	_, _ = plainConn.Write(startupHdr[:])
	_, _ = plainConn.Write(startup.Bytes())
	_ = plainConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var respBuf [16]byte
	nRead, rerr := plainConn.Read(respBuf[:])
	_ = plainConn.Close()
	if rerr == nil && nRead > 0 && respBuf[0] == 'R' {
		t.Fatalf("plaintext PG client unexpectedly received AuthenticationOk on TLS-required listener")
	}

	// 2e. Closing tlsNode while a raw TCP client is stalled before sending
	//     SSLRequest MUST unblock immediately (< 500ms), never deadlocking for
	//     the 10s pgSSLHandshakeTimeout!
	stalledConn, err := net.DialTimeout("tcp", tlsNode.PGAddr(), 5*time.Second)
	if err != nil {
		t.Fatalf("dial stalled pgwire conn: %v", err)
	}
	defer func() { _ = stalledConn.Close() }()
	// Wait briefly so Server.Serve accepts stalledConn and blocks in ensureTLS().
	time.Sleep(25 * time.Millisecond)

	closeStart := time.Now()
	closeCtx, closeCancel := context.WithTimeout(ctx, 2*time.Second)
	defer closeCancel()
	if err := tlsNode.Close(closeCtx); err != nil {
		t.Fatalf("tlsNode.Close with stalled pgSSLConn: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed > 500*time.Millisecond {
		t.Fatalf("tlsNode.Close blocked for %s with stalled pgSSLConn (want < 500ms)", elapsed)
	}
}

func TestGateway_StructuredErrorPreservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	cluster := startGateway3NodeCluster(t, "p-errcodes")
	n1, n2 := cluster.nodes[0], cluster.nodes[1]

	// 1. Insert into a missing collection via Follower Node 2 -> structured
	//    WireError code MUST match ErrCollectionNotFound (code 7), NOT generic ErrInternal (code 19)!
	nw2 := dialNativeTest(t, ctx, n2.NativeAddr())
	defer func() { _ = nw2.Close() }()

	_, err := nw2.InsertBatch(nativewire.WithIdempotencyKey(ctx, []byte("idem/missing-col")), "does_not_exist", collections.DocumentFormatJSON, [][]byte{[]byte("k1")}, [][]byte{[]byte(`{"a":1}`)}, nativewire.AckRaftCommitted)
	var wireErr *nativewire.WireError
	if !errors.As(err, &wireErr) {
		t.Fatalf("missing collection err=%v, want *nativewire.WireError", err)
	}
	if wireErr.Code != 7 { // iwire.ErrCollectionNotFound == 7
		t.Fatalf("missing collection WireError.Code=%d (%v), want 7 (ErrCollectionNotFound)", wireErr.Code, wireErr)
	}

	// 2. Duplicate document insert via Follower Node 2 -> structured WireError
	//    code MUST match ErrDocumentExists (code 10), NOT generic ErrInternal (code 19)!
	nw1 := dialNativeTest(t, ctx, n1.NativeAddr())
	defer func() { _ = nw1.Close() }()
	if _, err := nw1.CreateCollection(nativewire.WithIdempotencyKey(ctx, []byte("idem/create-dedup")), collections.CollectionMeta{
		Name:    "dedup",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection(dedup): %v", err)
	}
	if _, err := nw2.InsertBatch(nativewire.WithIdempotencyKey(ctx, []byte("idem/ins-1")), "dedup", collections.DocumentFormatJSON, [][]byte{[]byte("dup-id")}, [][]byte{[]byte(`{"v":1}`)}, nativewire.AckRaftCommitted); err != nil {
		t.Fatalf("first InsertBatch: %v", err)
	}
	_, dupErr := nw2.InsertBatch(nativewire.WithIdempotencyKey(ctx, []byte("idem/ins-2-dup")), "dedup", collections.DocumentFormatJSON, [][]byte{[]byte("dup-id")}, [][]byte{[]byte(`{"v":2}`)}, nativewire.AckRaftCommitted)
	wireErr = nil
	if !errors.As(dupErr, &wireErr) {
		t.Fatalf("duplicate insert err=%v, want *nativewire.WireError", dupErr)
	}
	if wireErr.Code != 10 { // iwire.ErrDocumentExists == 10
		t.Fatalf("duplicate insert WireError.Code=%d (%v), want 10 (ErrDocumentExists)", wireErr.Code, wireErr)
	}
}
