package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

var (
	builtNodeBin       string
	builtSafekeeperBin string
)

func TestMain(m *testing.M) {
	tmpDir, err := os.MkdirTemp("", "treedb-cluster-1e-bins-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp bin dir: %v\n", err)
		os.Exit(1)
	}

	builtNodeBin = filepath.Join(tmpDir, "treedb-node")
	builtSafekeeperBin = filepath.Join(tmpDir, "treedb-safekeeper")

	if err := buildBinary(builtNodeBin, "../../cmd/treedb-node"); err != nil {
		_ = os.RemoveAll(tmpDir)
		fmt.Fprintf(os.Stderr, "build treedb-node: %v\n", err)
		os.Exit(1)
	}
	if err := buildBinary(builtSafekeeperBin, "../../cmd/treedb-safekeeper"); err != nil {
		_ = os.RemoveAll(tmpDir)
		fmt.Fprintf(os.Stderr, "build treedb-safekeeper: %v\n", err)
		os.Exit(1)
	}

	code := m.Run()
	_ = os.RemoveAll(tmpDir)
	cleanupE2EBinDir()
	os.Exit(code)
}

func buildBinary(outPath, pkg string) error {
	cmd := exec.Command("go", "build", "-trimpath", "-o", outPath, pkg)
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w\n%s", err, string(out))
	}
	return nil
}

// syncBuffer is a concurrency-safe bytes.Buffer for capturing subprocess logs.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type managedProcess struct {
	t      *testing.T
	name   string
	cmd    *exec.Cmd
	logs   *syncBuffer
	doneCh chan struct{}

	mu     sync.Mutex
	exited bool
	waitMu sync.Mutex
}

func startProcess(t *testing.T, name, bin string, args ...string) *managedProcess {
	t.Helper()
	cmd := exec.Command(bin, args...)
	logs := &syncBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	mp := &managedProcess{
		t:      t,
		name:   name,
		cmd:    cmd,
		logs:   logs,
		doneCh: make(chan struct{}),
	}
	go func() {
		_ = cmd.Wait()
		mp.mu.Lock()
		mp.exited = true
		mp.mu.Unlock()
		close(mp.doneCh)
	}()
	t.Cleanup(func() {
		mp.Kill()
		if t.Failed() {
			t.Logf("=== %s logs ===\n%s", name, mp.logs.String())
		}
	})
	return mp
}

// Kill hard-crashes the child OS process with SIGKILL and reaps it.
func (p *managedProcess) Kill() {
	p.waitMu.Lock()
	defer p.waitMu.Unlock()
	p.mu.Lock()
	alreadyExited := p.exited
	p.mu.Unlock()
	if !alreadyExited && p.cmd.Process != nil {
		_ = p.cmd.Process.Kill()
	}
	<-p.doneCh
}

// Stop sends SIGTERM and falls back to SIGKILL after 5s.
func (p *managedProcess) Stop() {
	p.waitMu.Lock()
	defer p.waitMu.Unlock()
	p.mu.Lock()
	alreadyExited := p.exited
	p.mu.Unlock()
	if !alreadyExited && p.cmd.Process != nil {
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
	}
	select {
	case <-p.doneCh:
	case <-time.After(5 * time.Second):
		if p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
		}
		<-p.doneCh
	}
}

// reserveLoopbackAddrs binds count distinct ephemeral loopback TCP listeners
// simultaneously and closes them right before returning, preventing sibling
// reservations in the same batch from receiving the same port.
func reserveLoopbackAddrs(t *testing.T, count int) []string {
	t.Helper()
	if count <= 0 {
		t.Fatalf("reserve loopback ports: invalid count %d", count)
	}
	listeners := make([]net.Listener, 0, count)
	addrs := make([]string, 0, count)
	defer func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}()
	for i := 0; i < count; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve loopback port %d/%d: %v", i+1, count, err)
		}
		listeners = append(listeners, ln)
		addrs = append(addrs, ln.Addr().String())
	}
	return addrs
}

func reserveLoopbackAddr(t *testing.T) string {
	t.Helper()
	return reserveLoopbackAddrs(t, 1)[0]
}

func waitHealthy(t *testing.T, baseURL string, proc *managedProcess, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	for time.Now().Before(deadline) {
		select {
		case <-proc.doneCh:
			t.Fatalf("process %s exited before becoming healthy:\n%s", proc.name, proc.logs.String())
		default:
		}
		resp, err := client.Get(baseURL + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("process %s (%s) did not become healthy within %s:\n%s", proc.name, baseURL, timeout, proc.logs.String())
}

func kvPutHTTP(t *testing.T, baseURL, key, val string) KVWriteResponse {
	t.Helper()
	req, err := http.NewRequest(http.MethodPut, baseURL+"/kv/"+key, strings.NewReader(val))
	if err != nil {
		t.Fatalf("build PUT %s: %v", key, err)
	}
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("PUT %s to %s: %v", key, baseURL, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT %s to %s failed: HTTP %d: %s", key, baseURL, resp.StatusCode, string(body))
	}
	var out KVWriteResponse
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode PUT %s response: %v (%s)", key, err, string(body))
	}
	return out
}

func kvGetHTTP(t *testing.T, baseURL, key, query string) (string, int) {
	t.Helper()
	u := baseURL + "/kv/" + key
	if query != "" {
		u += "?" + query
	}
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Get(u)
	if err != nil {
		t.Fatalf("GET %s: %v", u, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read GET %s body: %v", u, err)
	}
	return string(body), resp.StatusCode
}

func adminStatusHTTP(t *testing.T, baseURL string) NodeStatus {
	t.Helper()
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Get(baseURL + "/admin/status")
	if err != nil {
		t.Fatalf("GET /admin/status (%s): %v", baseURL, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /admin/status (%s): HTTP %d: %s", baseURL, resp.StatusCode, string(body))
	}
	var st NodeStatus
	if err := json.Unmarshal(body, &st); err != nil {
		t.Fatalf("decode /admin/status (%s): %v", baseURL, err)
	}
	return st
}

func adminPostJSON(ctx context.Context, baseURL, endpoint string, payload any) (int, []byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+endpoint, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, body, err
}

// testS3HTTPServer is an in-test S3-compatible conditional HTTP object store
// implementing PUT (If-None-Match: *, If-Match: <etag>), GET (full, Range 206,
// and ListObjectsV2 XML), HEAD, and DELETE matching treedb.dev/objstore.HTTPBackend.
type testS3Object struct {
	data         []byte
	etag         string
	contentType  string
	lastModified time.Time
}

type testS3HTTPServer struct {
	srv     *httptest.Server
	mu      sync.Mutex
	objects map[string]testS3Object
}

func newTestS3HTTPServer() *testS3HTTPServer {
	s := &testS3HTTPServer{
		objects: make(map[string]testS3Object),
	}
	s.srv = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	return s
}

func (s *testS3HTTPServer) URL() string {
	return s.srv.URL
}

func (s *testS3HTTPServer) Close() {
	s.srv.Close()
}

func (s *testS3HTTPServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
		s.handleListV2(w, r)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, "/")
	if key == "" {
		http.Error(w, "empty key", http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sum := sha256.Sum256(data)
		etag := `"` + hex.EncodeToString(sum[:]) + `"`

		s.mu.Lock()
		existing, exists := s.objects[key]
		if inm := strings.TrimSpace(r.Header.Get("If-None-Match")); inm == "*" {
			if exists {
				s.mu.Unlock()
				http.Error(w, "object already exists", http.StatusPreconditionFailed)
				return
			}
		}
		if im := strings.TrimSpace(r.Header.Get("If-Match")); im != "" {
			if !exists || strings.Trim(existing.etag, `"`) != strings.Trim(im, `"`) {
				s.mu.Unlock()
				http.Error(w, "etag mismatch", http.StatusPreconditionFailed)
				return
			}
		}
		cp := make([]byte, len(data))
		copy(cp, data)
		s.objects[key] = testS3Object{
			data:         cp,
			etag:         etag,
			contentType:  r.Header.Get("Content-Type"),
			lastModified: time.Now().UTC(),
		}
		s.mu.Unlock()

		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		s.mu.Lock()
		obj, exists := s.objects[key]
		s.mu.Unlock()
		if !exists {
			http.NotFound(w, r)
			return
		}
		if rng := strings.TrimSpace(r.Header.Get("Range")); rng != "" {
			if !strings.HasPrefix(rng, "bytes=") {
				http.Error(w, "invalid range", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			parts := strings.SplitN(strings.TrimPrefix(rng, "bytes="), "-", 2)
			if len(parts) != 2 {
				http.Error(w, "invalid range", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			start, err1 := strconv.ParseInt(parts[0], 10, 64)
			end, err2 := strconv.ParseInt(parts[1], 10, 64)
			total := int64(len(obj.data))
			if err1 != nil || err2 != nil || start < 0 || end < start || start >= total {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", total))
				http.Error(w, "range out of bounds", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			if end >= total {
				end = total - 1
			}
			slice := obj.data[start : end+1]
			w.Header().Set("ETag", obj.etag)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
			w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(slice)
			return
		}

		w.Header().Set("ETag", obj.etag)
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		if obj.contentType != "" {
			w.Header().Set("Content-Type", obj.contentType)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj.data)

	case http.MethodHead:
		s.mu.Lock()
		obj, exists := s.objects[key]
		s.mu.Unlock()
		if !exists {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("ETag", obj.etag)
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.WriteHeader(http.StatusOK)

	case http.MethodDelete:
		s.mu.Lock()
		delete(s.objects, key)
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

type testS3ListResultXML struct {
	XMLName               xml.Name                `xml:"ListBucketResult"`
	IsTruncated           bool                    `xml:"IsTruncated"`
	NextContinuationToken string                  `xml:"NextContinuationToken,omitempty"`
	Contents              []testS3ListContentsXML `xml:"Contents"`
}

type testS3ListContentsXML struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

func (s *testS3HTTPServer) handleListV2(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	cursor := q.Get("continuation-token")
	maxKeys := 1000
	if raw := q.Get("max-keys"); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			maxKeys = v
		}
	}

	s.mu.Lock()
	keys := make([]string, 0, len(s.objects))
	for k := range s.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var matched []testS3ListContentsXML
	for _, k := range keys {
		if cursor != "" && k <= cursor {
			continue
		}
		obj := s.objects[k]
		matched = append(matched, testS3ListContentsXML{
			Key:          k,
			LastModified: obj.lastModified.Format(time.RFC3339),
			ETag:         obj.etag,
			Size:         int64(len(obj.data)),
		})
	}
	s.mu.Unlock()

	res := testS3ListResultXML{}
	if len(matched) > maxKeys {
		res.IsTruncated = true
		res.Contents = matched[:maxKeys]
		res.NextContinuationToken = res.Contents[maxKeys-1].Key
	} else {
		res.IsTruncated = false
		res.Contents = matched
	}
	raw, err := xml.Marshal(res)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

// Test 1 — Mode A Self-Hosted No-S3 3-Node Cluster:
//   - 3 real treedb-node OS processes (1 primary + 2 warm standbys/read replicas), ZERO S3!
//   - Write 50 keys to node1; verify session + linearizable reads directly on node2 & node3.
//   - SIGKILL node1.
//   - Promote node2 to Epoch 2 and FollowEpoch(2) on node3 (forming Epoch 2 quorum {2, 3}).
//   - Verify 0 lost writes, write 50 more keys to node2, verify node3 replicates all 100 keys.
//   - Checkpoint node2 into its local P2PSnapshotServer, wipe node1's DB dir, restart node1 as
//     a follower in Epoch 2 with --p2p-snapshot-url pointing at node2, and verify node1 restores
//     all 100 keys peer-to-peer with ZERO S3!
func TestMultiProcess_ModeA_SelfHostedNoS3_FailoverAndP2PRestore(t *testing.T) {
	baseDir := t.TempDir()
	addrs := reserveLoopbackAddrs(t, 6)
	raft1, raft2, raft3 := addrs[0], addrs[1], addrs[2]
	http1, http2, http3 := addrs[3], addrs[4], addrs[5]
	peersFlag := fmt.Sprintf("1=%s,2=%s,3=%s", raft1, raft2, raft3)

	dir1 := filepath.Join(baseDir, "node1")
	dir2 := filepath.Join(baseDir, "node2")
	dir3 := filepath.Join(baseDir, "node3")

	node1 := startProcess(t, "node1-e1", builtNodeBin,
		"--mode=selfhosted",
		"--node-id=1",
		"--partition=p-mode-a",
		"--epoch=1",
		"--role=primary",
		"--data-dir="+dir1,
		"--http-addr="+http1,
		"--raft-addr="+raft1,
		"--p2p-addr=127.0.0.1:0",
		"--peers="+peersFlag,
		"--disable-wal-sync",
	)
	node2 := startProcess(t, "node2", builtNodeBin,
		"--mode=selfhosted",
		"--node-id=2",
		"--partition=p-mode-a",
		"--epoch=1",
		"--role=follower",
		"--data-dir="+dir2,
		"--http-addr="+http2,
		"--raft-addr="+raft2,
		"--p2p-addr=127.0.0.1:0",
		"--peers="+peersFlag,
		"--disable-wal-sync",
	)
	node3 := startProcess(t, "node3", builtNodeBin,
		"--mode=selfhosted",
		"--node-id=3",
		"--partition=p-mode-a",
		"--epoch=1",
		"--role=follower",
		"--data-dir="+dir3,
		"--http-addr="+http3,
		"--raft-addr="+raft3,
		"--p2p-addr=127.0.0.1:0",
		"--peers="+peersFlag,
		"--disable-wal-sync",
	)

	url1 := "http://" + http1
	url2 := "http://" + http2
	url3 := "http://" + http3
	waitHealthy(t, url1, node1, 20*time.Second)
	waitHealthy(t, url2, node2, 20*time.Second)
	waitHealthy(t, url3, node3, 20*time.Second)

	// Write 50 keys to node1 (Epoch 1).
	var lastWM KVWriteResponse
	for i := 0; i < 50; i++ {
		lastWM = kvPutHTTP(t, url1, fmt.Sprintf("k%03d", i), fmt.Sprintf("val-e1-%03d", i))
	}
	if lastWM.Watermark.Epoch != 1 || lastWM.Watermark.Index < 50 {
		t.Fatalf("unexpected Epoch 1 watermark after 50 puts: %+v", lastWM.Watermark)
	}

	// Verify ReadSession and ReadLinearizable directly on warm standbys node2 & node3.
	sessionQuery := fmt.Sprintf("consistency=session&min_epoch=%d&min_index=%d", lastWM.Watermark.Epoch, lastWM.Watermark.Index)
	for _, pair := range []struct {
		name string
		url  string
	}{{"node2", url2}, {"node3", url3}} {
		got, status := kvGetHTTP(t, pair.url, "k049", sessionQuery)
		if status != http.StatusOK || got != "val-e1-049" {
			t.Fatalf("%s session read k049: status=%d got=%q, want 200 val-e1-049", pair.name, status, got)
		}
		for i := 0; i < 50; i++ {
			k := fmt.Sprintf("k%03d", i)
			want := fmt.Sprintf("val-e1-%03d", i)
			got, status := kvGetHTTP(t, pair.url, k, "consistency=linearizable")
			if status != http.StatusOK || got != want {
				t.Fatalf("%s linearizable read %s: status=%d got=%q, want 200 %q", pair.name, k, status, got, want)
			}
		}
	}

	// Hard-crash node1 via SIGKILL!
	node1.Kill()

	// Concurrently promote node2 to Epoch 2 and FollowEpoch(2) on node3 so {2, 3}
	// form an Epoch 2 Raft quorum with ZERO S3.
	transCtx, transCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer transCancel()

	type adminResult struct {
		status int
		body   []byte
		err    error
	}
	promoteCh := make(chan adminResult, 1)
	followCh := make(chan adminResult, 1)

	go func() {
		st, body, err := adminPostJSON(transCtx, url2, "/admin/promote", map[string]any{"next_epoch": 2})
		promoteCh <- adminResult{status: st, body: body, err: err}
	}()
	go func() {
		st, body, err := adminPostJSON(transCtx, url3, "/admin/follow-epoch", map[string]any{"next_epoch": 2})
		followCh <- adminResult{status: st, body: body, err: err}
	}()

	promRes := <-promoteCh
	if promRes.err != nil || promRes.status != http.StatusOK {
		t.Fatalf("node2 promote failed: err=%v status=%d body=%s", promRes.err, promRes.status, string(promRes.body))
	}
	folRes := <-followCh
	if folRes.err != nil || folRes.status != http.StatusOK {
		t.Fatalf("node3 follow-epoch failed: err=%v status=%d body=%s", folRes.err, folRes.status, string(folRes.body))
	}

	// Verify 0 lost writes on node2 and write 50 more keys in Epoch 2.
	for i := 0; i < 50; i++ {
		k := fmt.Sprintf("k%03d", i)
		want := fmt.Sprintf("val-e1-%03d", i)
		got, status := kvGetHTTP(t, url2, k, "consistency=linearizable")
		if status != http.StatusOK || got != want {
			t.Fatalf("node2 post-failover read %s: status=%d got=%q, want 200 %q", k, status, got, want)
		}
	}

	var lastE2 KVWriteResponse
	for i := 50; i < 100; i++ {
		lastE2 = kvPutHTTP(t, url2, fmt.Sprintf("k%03d", i), fmt.Sprintf("val-e2-%03d", i))
	}
	if lastE2.Watermark.Epoch != 2 {
		t.Fatalf("expected Epoch 2 writes on promoted node2, got watermark %+v", lastE2.Watermark)
	}

	// Verify node3 replicates all 100 keys (50 from Epoch 1 + 50 from Epoch 2).
	sessionE2 := fmt.Sprintf("consistency=session&min_epoch=%d&min_index=%d", lastE2.Watermark.Epoch, lastE2.Watermark.Index)
	if got, status := kvGetHTTP(t, url3, "k099", sessionE2); status != http.StatusOK || got != "val-e2-099" {
		t.Fatalf("node3 session read k099: status=%d got=%q, want 200 val-e2-099", status, got)
	}
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("k%03d", i)
		want := fmt.Sprintf("val-e1-%03d", i)
		if i >= 50 {
			want = fmt.Sprintf("val-e2-%03d", i)
		}
		got, status := kvGetHTTP(t, url3, k, "consistency=eventual")
		if status != http.StatusOK || got != want {
			t.Fatalf("node3 read %s: status=%d got=%q, want 200 %q", k, status, got, want)
		}
	}

	// Checkpoint node2 into its local P2PSnapshotServer (zero S3).
	cpCtx, cpCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cpCancel()
	cpStatus, cpBody, cpErr := adminPostJSON(cpCtx, url2, "/admin/checkpoint", nil)
	if cpErr != nil || cpStatus != http.StatusOK {
		t.Fatalf("node2 checkpoint failed: err=%v status=%d body=%s", cpErr, cpStatus, string(cpBody))
	}

	st2 := adminStatusHTTP(t, url2)
	if st2.P2PSnapshotURL == "" {
		t.Fatalf("node2 status missing p2p_snapshot_url: %+v", st2)
	}

	// Wipe node1's local DB dir and restart node1 in Epoch 2 pointing --p2p-snapshot-url at node2!
	if err := os.RemoveAll(filepath.Join(dir1, "db")); err != nil {
		t.Fatalf("wipe node1 db dir: %v", err)
	}

	node1Restarted := startProcess(t, "node1-e2-p2p", builtNodeBin,
		"--mode=selfhosted",
		"--node-id=1",
		"--partition=p-mode-a",
		"--epoch=2",
		"--role=follower",
		"--data-dir="+dir1,
		"--http-addr="+http1,
		"--raft-addr="+raft1,
		"--p2p-addr=127.0.0.1:0",
		"--peers="+peersFlag,
		"--p2p-snapshot-url="+st2.P2PSnapshotURL,
		"--disable-wal-sync",
	)
	waitHealthy(t, url1, node1Restarted, 20*time.Second)

	st1 := adminStatusHTTP(t, url1)
	if st1.P2PRestoredWM == nil || st1.P2PRestoredWM.Epoch != 2 || st1.P2PRestoredWM.Index < lastE2.Watermark.Index {
		t.Fatalf("node1 expected P2P restored watermark >= %+v, got %+v", lastE2.Watermark, st1.P2PRestoredWM)
	}

	// Verify node1 restored ALL 100 keys (including Epoch 1 keys k000..k049 that ONLY exist via P2P snapshot!).
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("k%03d", i)
		want := fmt.Sprintf("val-e1-%03d", i)
		if i >= 50 {
			want = fmt.Sprintf("val-e2-%03d", i)
		}
		got, status := kvGetHTTP(t, url1, k, "consistency=linearizable")
		if status != http.StatusOK || got != want {
			t.Fatalf("node1 P2P-restored read %s: status=%d got=%q, want 200 %q", k, status, got, want)
		}
	}
}

// Test 2 — Mode B Disaggregated Cloud Hot:
//   - Spawn 3 standalone cmd/treedb-safekeeper OS processes ({1, 2, 3}) +
//     1 cmd/treedb-node --mode=cloud-hot primary process backed by conditional S3 HTTP server.
//   - Write 30 keys, SIGKILL 1 safekeeper process, verify the remaining 2 safekeepers keep
//     quorum alive and the compute node writes 30 more keys with zero errors and 0 lost writes.
func TestMultiProcess_ModeB_CloudHot_DisaggregatedSafekeeperFailover(t *testing.T) {
	baseDir := t.TempDir()
	s3Srv := newTestS3HTTPServer()
	defer s3Srv.Close()

	skAddrs := reserveLoopbackAddrs(t, 6)
	skRaft := skAddrs[:3]
	skHTTP := skAddrs[3:6]
	peersFlag := fmt.Sprintf("1=%s,2=%s,3=%s", skRaft[0], skRaft[1], skRaft[2])

	skProcs := make([]*managedProcess, 3)
	skURLs := make([]string, 3)
	for i := 0; i < 3; i++ {
		skURLs[i] = "http://" + skHTTP[i]
		skProcs[i] = startProcess(t, fmt.Sprintf("safekeeper-%d", i+1), builtSafekeeperBin,
			fmt.Sprintf("--node-id=%d", i+1),
			"--data-dir="+filepath.Join(baseDir, fmt.Sprintf("sk%d", i+1)),
			"--http-addr="+skHTTP[i],
			"--raft-addr="+skRaft[i],
			"--peers="+peersFlag,
			"--disable-wal-sync",
		)
	}
	for i := 0; i < 3; i++ {
		waitHealthy(t, skURLs[i], skProcs[i], 20*time.Second)
	}

	nodeHTTP := reserveLoopbackAddr(t)
	nodeURL := "http://" + nodeHTTP
	computeNode := startProcess(t, "cloud-hot-node", builtNodeBin,
		"--mode=cloud-hot",
		"--owner-id=compute-hot-1",
		"--partition=p-mode-b",
		"--epoch=1",
		"--role=primary",
		"--data-dir="+filepath.Join(baseDir, "compute"),
		"--http-addr="+nodeHTTP,
		"--safekeeper-addrs="+strings.Join(skURLs, ","),
		"--s3-endpoint="+s3Srv.URL(),
		"--s3-prefix=cluster/p-mode-b",
	)
	waitHealthy(t, nodeURL, computeNode, 20*time.Second)

	// Write 30 keys with all 3 safekeepers alive.
	for i := 0; i < 30; i++ {
		kvPutHTTP(t, nodeURL, fmt.Sprintf("hot-%02d", i), fmt.Sprintf("v-before-%02d", i))
	}

	// Hard-crash safekeeper 1 (the first URL in --safekeeper-addrs) via SIGKILL!
	skProcs[0].Kill()

	// Write 30 more keys through compute node: RemoteSafekeeperLoglet automatically fails over
	// to surviving safekeepers {2, 3} with zero errors!
	for i := 30; i < 60; i++ {
		kvPutHTTP(t, nodeURL, fmt.Sprintf("hot-%02d", i), fmt.Sprintf("v-after-%02d", i))
	}

	// Verify all 60 keys via linearizable reads.
	for i := 0; i < 60; i++ {
		k := fmt.Sprintf("hot-%02d", i)
		want := fmt.Sprintf("v-before-%02d", i)
		if i >= 30 {
			want = fmt.Sprintf("v-after-%02d", i)
		}
		got, status := kvGetHTTP(t, nodeURL, k, "consistency=linearizable")
		if status != http.StatusOK || got != want {
			t.Fatalf("cloud-hot read %s: status=%d got=%q, want 200 %q", k, status, got, want)
		}
	}

	// Verify checkpoint to S3 HTTP backend also succeeds cleanly.
	cpCtx, cpCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cpCancel()
	cpStatus, cpBody, cpErr := adminPostJSON(cpCtx, nodeURL, "/admin/checkpoint", nil)
	if cpErr != nil || cpStatus != http.StatusOK {
		t.Fatalf("cloud-hot checkpoint failed: err=%v status=%d body=%s", cpErr, cpStatus, string(cpBody))
	}
}

// Test 3 — Mode C Cloud Cold S3-Compatible HTTP Test:
//   - Stand up conditional S3-compatible HTTP server wired to objstore.NewHTTPBackend.
//   - Spawn a real treedb-node --mode=cloud-cold process, write 30 keys, checkpoint,
//     write 10 more post-checkpoint WAL tail keys (40 total), SIGKILL!
//   - Start a fresh treedb-node --mode=cloud-cold process with a brand-new empty data-dir
//     against the same HTTP S3 server, and verify 100% recovery of all 40 keys!
func TestMultiProcess_ModeC_CloudCold_S3HTTP_CrashRecovery(t *testing.T) {
	baseDir := t.TempDir()
	s3Srv := newTestS3HTTPServer()
	defer s3Srv.Close()

	http1 := reserveLoopbackAddr(t)
	url1 := "http://" + http1
	cold1 := startProcess(t, "cloud-cold-1", builtNodeBin,
		"--mode=cloud-cold",
		"--owner-id=cold-owner-1",
		"--partition=p-mode-c",
		"--epoch=1",
		"--role=primary",
		"--data-dir="+filepath.Join(baseDir, "cold1"),
		"--http-addr="+http1,
		"--s3-endpoint="+s3Srv.URL(),
		"--s3-prefix=cluster/p-mode-c",
	)
	waitHealthy(t, url1, cold1, 20*time.Second)

	// Write 30 keys, checkpoint to S3, then write 10 more uncheckpointed WAL tail keys.
	for i := 0; i < 30; i++ {
		kvPutHTTP(t, url1, fmt.Sprintf("cold-%02d", i), fmt.Sprintf("val-%02d", i))
	}

	cpCtx, cpCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cpCancel()
	cpStatus, cpBody, cpErr := adminPostJSON(cpCtx, url1, "/admin/checkpoint", nil)
	if cpErr != nil || cpStatus != http.StatusOK {
		t.Fatalf("cloud-cold checkpoint failed: err=%v status=%d body=%s", cpErr, cpStatus, string(cpBody))
	}

	for i := 30; i < 40; i++ {
		kvPutHTTP(t, url1, fmt.Sprintf("cold-%02d", i), fmt.Sprintf("val-%02d", i))
	}

	// Hard-crash cold1 via SIGKILL!
	cold1.Kill()

	// Restart treedb-node --mode=cloud-cold on the SAME existing non-empty data-dir
	// (verifying stale local dbDir is cleanly replaced by the authoritative remote
	// snapshot + S3 CAS WAL tail without failing with "already exists and is not empty").
	http2 := reserveLoopbackAddr(t)
	url2 := "http://" + http2
	cold2 := startProcess(t, "cloud-cold-2-same-dir", builtNodeBin,
		"--mode=cloud-cold",
		"--owner-id=cold-owner-1",
		"--partition=p-mode-c",
		"--epoch=1",
		"--role=primary",
		"--data-dir="+filepath.Join(baseDir, "cold1"),
		"--http-addr="+http2,
		"--s3-endpoint="+s3Srv.URL(),
		"--s3-prefix=cluster/p-mode-c",
	)
	waitHealthy(t, url2, cold2, 20*time.Second)

	// Verify 100% recovery of all 40 keys (30 from snapshot + 10 from S3 CAS WAL tail).
	for i := 0; i < 40; i++ {
		k := fmt.Sprintf("cold-%02d", i)
		want := fmt.Sprintf("val-%02d", i)
		got, status := kvGetHTTP(t, url2, k, "consistency=linearizable")
		if status != http.StatusOK || got != want {
			t.Fatalf("cloud-cold same-dir recovery read %s: status=%d got=%q, want 200 %q", k, status, got, want)
		}
	}

	// Verify the recovered cold node can also continue accepting new writes cleanly.
	wm := kvPutHTTP(t, url2, "cold-40", "val-40")
	if wm.Watermark.Index < 41 {
		t.Fatalf("expected post-recovery write index >= 41, got %+v", wm.Watermark)
	}
	if got, status := kvGetHTTP(t, url2, "cold-40", "consistency=linearizable"); status != http.StatusOK || got != "val-40" {
		t.Fatalf("cloud-cold post-recovery read cold-40: status=%d got=%q, want 200 val-40", status, got)
	}

	// Hard-crash cold2 and also verify fresh empty-dir cold recovery of all 41 keys.
	cold2.Kill()

	http3 := reserveLoopbackAddr(t)
	url3 := "http://" + http3
	cold3 := startProcess(t, "cloud-cold-3-fresh-dir", builtNodeBin,
		"--mode=cloud-cold",
		"--owner-id=cold-owner-1",
		"--partition=p-mode-c",
		"--epoch=1",
		"--role=primary",
		"--data-dir="+filepath.Join(baseDir, "cold3-fresh"),
		"--http-addr="+http3,
		"--s3-endpoint="+s3Srv.URL(),
		"--s3-prefix=cluster/p-mode-c",
	)
	waitHealthy(t, url3, cold3, 20*time.Second)

	for i := 0; i <= 40; i++ {
		k := fmt.Sprintf("cold-%02d", i)
		want := fmt.Sprintf("val-%02d", i)
		got, status := kvGetHTTP(t, url3, k, "consistency=linearizable")
		if status != http.StatusOK || got != want {
			t.Fatalf("cloud-cold fresh-dir recovery read %s: status=%d got=%q, want 200 %q", k, status, got, want)
		}
	}
}
