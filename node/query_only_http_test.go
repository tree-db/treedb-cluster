package node

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type fixedQueryClockSource int64

func (f fixedQueryClockSource) NowUnixNano() (int64, int64, bool) {
	return int64(f), int64(10 * time.Millisecond), true
}

type queryOnlyHTTPTestDoc struct {
	ID       string    `json:"id"`
	Category string    `json:"category"`
	Region   string    `json:"region"`
	Amount   float64   `json:"amount"`
	Text     string    `json:"text"`
	Vector   []float32 `json:"vector"`
}

func publishQueryOnlyTestRange(
	t *testing.T,
	ctx context.Context,
	backend objstore.Backend,
	stagePrefix string,
	manifestFullKey string,
	partID string,
	commitMVCC uint64,
	futureMVCC uint64,
	docs []queryOnlyHTTPTestDoc,
) {
	t.Helper()
	oltpDir := filepath.Join(t.TempDir(), partID)
	opts := treedb.OptionsFor(treedb.ProfileDurable, oltpDir)
	opts.ValueLog.PointerThreshold = 64
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open(%s): %v", partID, err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("db.Close(%s): %v", partID, err)
		}
	}()

	ms := mvcc.New(db)
	muts := make([]mvcc.Mutation, 0, len(docs))
	futureMuts := make([]mvcc.Mutation, 0, len(docs))
	for _, doc := range docs {
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatalf("marshal doc %s: %v", doc.ID, err)
		}
		muts = append(muts, mvcc.Mutation{Key: []byte(doc.ID), Value: raw})

		futureDoc := doc
		futureDoc.Amount += 100000
		futureDoc.Text = "future overwrite invisible at commitTS"
		fRaw, err := json.Marshal(futureDoc)
		if err != nil {
			t.Fatalf("marshal future doc %s: %v", doc.ID, err)
		}
		futureMuts = append(futureMuts, mvcc.Mutation{Key: []byte(doc.ID), Value: fRaw})
	}
	if err := ms.CommitAt(commitMVCC, muts, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("CommitAt(%s): %v", partID, err)
	}
	if futureMVCC > 0 {
		if err := ms.CommitAt(futureMVCC, futureMuts, mvcc.CommitRelaxed); err != nil {
			t.Fatalf("CommitAt future(%s): %v", partID, err)
		}
	}

	manifest, err := objstore.StageIncrementalSnapshot(ctx, db, oltpDir, backend, stagePrefix, nil, objstore.PublishOptions{
		PartitionID:    partID,
		ConsensusEpoch: 1,
		ConsensusTerm:  1,
		ConsensusIndex: 10,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot(%s): %v", partID, err)
	}
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest(%s): %v", partID, err)
	}
	if err := backend.Put(ctx, manifestFullKey, manifestRaw, "application/json"); err != nil {
		t.Fatalf("backend.Put(%s): %v", manifestFullKey, err)
	}
}

func makeQueryOnlyHTTPTestFixture(t *testing.T, ctx context.Context) (
	s3Dir string,
	prefix string,
	commitTS hlc.Timestamp,
	range1Docs []queryOnlyHTTPTestDoc,
	range2Docs []queryOnlyHTTPTestDoc,
) {
	t.Helper()
	s3Dir = t.TempDir()
	prefix = "qo-http-test"
	backend, err := objstore.NewFSBackend(s3Dir)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("NewClock: %v", err)
	}
	commitTS = clk.Now()
	commitMVCC, err := commitTS.ToMVCCUint64()
	if err != nil {
		t.Fatalf("ToMVCCUint64: %v", err)
	}
	futureTS := clk.Now().AddWall(time.Second)
	futureMVCC, err := futureTS.ToMVCCUint64()
	if err != nil {
		t.Fatalf("ToMVCCUint64(future): %v", err)
	}

	categories := []string{"alpha", "beta"}
	for i := 0; i < 10; i++ {
		cat := categories[i%len(categories)]
		doc := queryOnlyHTTPTestDoc{
			ID:       fmt.Sprintf("row/%03d", i),
			Category: cat,
			Region:   "us-east",
			Amount:   float64((i + 1) * 10),
			Text:     fmt.Sprintf("standard analytical telemetry document %s %d", cat, i),
			Vector:   []float32{0.1, float32(i+1) / 10.0, 0.9},
		}
		if i == 4 {
			doc.Text = "quantum pulsar treedb hybrid search primary needle"
			doc.Vector = []float32{1.0, 0.0, 0.0}
		}
		range1Docs = append(range1Docs, doc)
	}
	for i := 10; i < 20; i++ {
		cat := categories[i%len(categories)]
		doc := queryOnlyHTTPTestDoc{
			ID:       fmt.Sprintf("row/%03d", i),
			Category: cat,
			Region:   "eu-west",
			Amount:   float64((i + 1) * 10),
			Text:     fmt.Sprintf("secondary range analytical document %s %d", cat, i),
			Vector:   []float32{0.2, 0.8, float32(i-9) / 10.0},
		}
		if i == 15 {
			doc.Text = "emerald nebula second range vector hybrid needle"
			doc.Vector = []float32{0.0, 1.0, 0.0}
		}
		range2Docs = append(range2Docs, doc)
	}

	publishQueryOnlyTestRange(
		t, ctx, backend,
		prefix,
		path.Join(prefix, "ranges", "range-1", objstore.DefaultManifestFileName),
		"range-1",
		commitMVCC, futureMVCC, range1Docs,
	)
	publishQueryOnlyTestRange(
		t, ctx, backend,
		prefix,
		path.Join(prefix, "ranges", "range-2", objstore.DefaultManifestFileName),
		"range-2",
		commitMVCC, futureMVCC, range2Docs,
	)
	return s3Dir, prefix, commitTS, range1Docs, range2Docs
}

func doJSONPost(t *testing.T, client *http.Client, url string, payload any) (*http.Response, []byte) {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	resp, err := client.Post(url, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read response %s: %v", url, err)
	}
	return resp, body
}

func TestNode_QueryOnlyHTTP_PlanAndHybrid(t *testing.T) {
	ctx := context.Background()
	s3Dir, prefix, commitTS, range1Docs, range2Docs := makeQueryOnlyHTTPTestFixture(t, ctx)

	n, err := NewNode(ctx, NodeConfig{
		Mode:        ModeCloudCold,
		PartitionID: "analytics",
		Role:        RoleQueryOnly,
		DataDir:     t.TempDir(),
		HTTPAddr:    "127.0.0.1:0",
		S3: S3Config{
			FSDir:  s3Dir,
			Prefix: prefix,
		},
	})
	if err != nil {
		t.Fatalf("NewNode(RoleQueryOnly): %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	rc := n.QueryRangeCache()
	if rc == nil {
		t.Fatalf("QueryRangeCache() = nil, want seeded non-nil RangeCache")
	}
	initialSnap := rc.Snapshot()
	if len(initialSnap) != 1 || initialSnap[0].RangeID != 1 || initialSnap[0].RangeEpoch != 1 {
		t.Fatalf("initial QueryRangeCache snapshot = %+v, want [{RangeID:1 RangeEpoch:1}]", initialSnap)
	}

	client := &http.Client{Timeout: 10 * time.Second}

	t.Run("plan_projection_order_limit_offset_default_read_ts", func(t *testing.T) {
		// Omit read_ts to verify default hlc.Timestamp{WallTime: time.Now().UTC().UnixNano()}
		// satisfies distexec's non-zero ReadTS invariant cleanly.
		resp, body := doJSONPost(t, client, n.HTTPURL()+"/v1/query/plan", QueryPlanHTTPRequest{
			StartKey:    "row/",
			EndKey:      "row/\xff",
			Projections: []string{"id", "category", "amount"},
			OrderBy:     []QueryOrderByWire{{Field: "amount", Desc: true}},
			Limit:       3,
			Offset:      1,
			PageSize:    4,
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST /v1/query/plan status = %d body=%s", resp.StatusCode, string(body))
		}
		var out QueryPlanHTTPResponse
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("unmarshal plan response: %v (body=%s)", err, string(body))
		}
		if len(out.Rows) != 3 {
			t.Fatalf("len(rows) = %d, want 3: %+v", len(out.Rows), out.Rows)
		}
		if out.Rows[0]["id"] != "row/008" || out.Rows[1]["id"] != "row/007" || out.Rows[2]["id"] != "row/006" {
			t.Fatalf("unexpected ordered/offset rows: %+v", out.Rows)
		}
		if _, hasText := out.Rows[0]["text"]; hasText {
			t.Fatalf("projection leaked unprojected field 'text': %+v", out.Rows[0])
		}
		if out.TotalRowsScanned != int64(len(range1Docs)) {
			t.Fatalf("total_rows_scanned = %d, want %d", out.TotalRowsScanned, len(range1Docs))
		}
		if out.RangesQueried != 1 {
			t.Fatalf("ranges_queried = %d, want 1", out.RangesQueried)
		}
		if out.Stats.OLTPPrimaryRPCs != 0 || out.Stats.WALBytesWritten != 0 || out.Stats.RaftVotes != 0 {
			t.Fatalf("expected zero OLTP/WAL/Raft stats, got %+v", out.Stats)
		}
		if out.Stats.MountedRanges < 1 || out.Stats.ManifestLoads < 1 || out.Stats.PagesScanned < 1 || out.Stats.RowsScanned == 0 {
			t.Fatalf("expected populated query-only stats, got %+v", out.Stats)
		}
	})

	t.Run("plan_group_by_aggregates_as_of_read_ts", func(t *testing.T) {
		resp, body := doJSONPost(t, client, n.HTTPURL()+"/v1/query/plan", QueryPlanHTTPRequest{
			StartKey: "row/",
			EndKey:   "row/\xff",
			ReadTS:   &commitTS,
			GroupBy:  []string{"category"},
			Aggregates: []QueryAggregateWire{
				{Op: "count", Field: "*", Alias: "cnt"},
				{Op: "sum", Field: "amount", Alias: "total"},
				{Op: "avg", Field: "amount", Alias: "avg_amt"},
				{Op: "min", Field: "amount", Alias: "min_amt"},
				{Op: "max", Field: "amount", Alias: "max_amt"},
			},
			OrderBy: []QueryOrderByWire{{Field: "category"}},
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST /v1/query/plan status = %d body=%s", resp.StatusCode, string(body))
		}
		var out QueryPlanHTTPResponse
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("unmarshal aggregate response: %v", err)
		}
		if len(out.Rows) != 2 {
			t.Fatalf("len(rows) = %d, want 2: %+v", len(out.Rows), out.Rows)
		}
		// alpha: i=0,2,4,6,8 -> amounts 10,30,50,70,90 => cnt=5, sum=250, avg=50, min=10, max=90
		// beta:  i=1,3,5,7,9 -> amounts 20,40,60,80,100 => cnt=5, sum=300, avg=60, min=20, max=100
		want := []struct {
			cat string
			cnt float64
			sum float64
			avg float64
			min float64
			max float64
		}{
			{"alpha", 5, 250, 50, 10, 90},
			{"beta", 5, 300, 60, 20, 100},
		}
		for idx, w := range want {
			row := out.Rows[idx]
			if row["category"] != w.cat {
				t.Fatalf("row[%d].category = %v, want %q", idx, row["category"], w.cat)
			}
			if row["cnt"] != w.cnt || math.Abs(row["total"].(float64)-w.sum) > 1e-6 ||
				math.Abs(row["avg_amt"].(float64)-w.avg) > 1e-6 ||
				math.Abs(row["min_amt"].(float64)-w.min) > 1e-6 ||
				math.Abs(row["max_amt"].(float64)-w.max) > 1e-6 {
				t.Fatalf("row[%d] mismatch: got=%+v want=%+v", idx, row, w)
			}
		}
		if out.Stats.OLTPPrimaryRPCs != 0 || out.Stats.WALBytesWritten != 0 || out.Stats.RaftVotes != 0 {
			t.Fatalf("expected zero OLTP/WAL/Raft stats, got %+v", out.Stats)
		}
	})

	t.Run("hybrid_bm25_vector_rrf", func(t *testing.T) {
		resp, body := doJSONPost(t, client, n.HTTPURL()+"/v1/query/hybrid", QueryHybridHTTPRequest{
			QueryText:      "quantum pulsar needle",
			TextField:      "text",
			QueryVector:    []float32{1.0, 0.0, 0.0},
			VectorField:    "vector",
			VectorMetric:   "cosine",
			TopK:           3,
			CandidateLimit: 5,
			StartKey:       "row/",
			EndKey:         "row/\xff",
			ReadTS:         &commitTS,
			RRFK:           60,
			TextWeight:     1.0,
			VectorWeight:   1.5,
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST /v1/query/hybrid status = %d body=%s", resp.StatusCode, string(body))
		}
		var out QueryHybridHTTPResponse
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("unmarshal hybrid response: %v (body=%s)", err, string(body))
		}
		if len(out.Hits) == 0 || out.Hits[0].ID != "row/004" {
			t.Fatalf("hybrid top-1 hit = %+v, want id=row/004", out.Hits)
		}
		if out.RangesQueried != 1 {
			t.Fatalf("ranges_queried = %d, want 1", out.RangesQueried)
		}
		if out.Stats.OLTPPrimaryRPCs != 0 || out.Stats.WALBytesWritten != 0 || out.Stats.RaftVotes != 0 {
			t.Fatalf("expected zero OLTP/WAL/Raft stats, got %+v", out.Stats)
		}
	})

	t.Run("per_request_ranges_override_does_not_mutate_shared_cache", func(t *testing.T) {
		twoRanges := []QueryRangeDescriptorWire{
			{RangeID: 1, RangeEpoch: 1, StartKey: "", EndKey: "row/010"},
			{RangeID: 2, RangeEpoch: 1, StartKey: "row/010", EndKey: ""},
		}

		var wg sync.WaitGroup
		errCh := make(chan error, 8)
		for g := 0; g < 4; g++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				resp, body := doJSONPost(t, client, n.HTTPURL()+"/v1/query/plan", QueryPlanHTTPRequest{
					StartKey: "row/",
					EndKey:   "row/\xff",
					ReadTS:   &commitTS,
					Aggregates: []QueryAggregateWire{
						{Op: "count", Field: "*", Alias: "cnt"},
					},
					Ranges: twoRanges,
				})
				if resp.StatusCode != http.StatusOK {
					errCh <- fmt.Errorf("plan override status=%d body=%s", resp.StatusCode, string(body))
					return
				}
				var out QueryPlanHTTPResponse
				if err := json.Unmarshal(body, &out); err != nil {
					errCh <- err
					return
				}
				wantCount := float64(len(range1Docs) + len(range2Docs))
				if out.RangesQueried != 2 || len(out.Rows) != 1 || out.Rows[0]["cnt"] != wantCount {
					errCh <- fmt.Errorf("plan override got ranges=%d rows=%+v want ranges=2 cnt=%v", out.RangesQueried, out.Rows, wantCount)
					return
				}
				if out.Stats.OLTPPrimaryRPCs != 0 || out.Stats.WALBytesWritten != 0 {
					errCh <- fmt.Errorf("plan override non-zero OLTP/WAL stats: %+v", out.Stats)
				}
			}()
			go func() {
				defer wg.Done()
				resp, body := doJSONPost(t, client, n.HTTPURL()+"/v1/query/hybrid", QueryHybridHTTPRequest{
					QueryText:    "emerald nebula needle",
					TextField:    "text",
					QueryVector:  []float32{0.0, 1.0, 0.0},
					VectorField:  "vector",
					VectorMetric: "cosine",
					TopK:         2,
					StartKey:     "row/",
					EndKey:       "row/\xff",
					ReadTS:       &commitTS,
					Ranges:       twoRanges,
				})
				if resp.StatusCode != http.StatusOK {
					errCh <- fmt.Errorf("hybrid override status=%d body=%s", resp.StatusCode, string(body))
					return
				}
				var out QueryHybridHTTPResponse
				if err := json.Unmarshal(body, &out); err != nil {
					errCh <- err
					return
				}
				if out.RangesQueried != 2 || len(out.Hits) == 0 || out.Hits[0].ID != "row/015" {
					errCh <- fmt.Errorf("hybrid override got ranges=%d hits=%+v want ranges=2 top1=row/015", out.RangesQueried, out.Hits)
					return
				}
				if out.Stats.OLTPPrimaryRPCs != 0 || out.Stats.WALBytesWritten != 0 {
					errCh <- fmt.Errorf("hybrid override non-zero OLTP/WAL stats: %+v", out.Stats)
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for e := range errCh {
			t.Fatal(e)
		}

		// Verify the shared Node.QueryRangeCache() was NEVER mutated by HTTP requests.
		afterSnap := n.QueryRangeCache().Snapshot()
		if len(afterSnap) != 1 || afterSnap[0].RangeID != 1 || afterSnap[0].RangeEpoch != 1 ||
			len(afterSnap[0].StartKey) != 0 || len(afterSnap[0].EndKey) != 0 {
			t.Fatalf("shared QueryRangeCache mutated by per-request ranges override: %+v", afterSnap)
		}
	})

	t.Run("query_database_per_range_prefix_and_config_validation", func(t *testing.T) {
		backend, err := objstore.NewFSBackend(s3Dir)
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		commitMVCC, err := commitTS.ToMVCCUint64()
		if err != nil {
			t.Fatalf("ToMVCCUint64: %v", err)
		}

		// 1. QueryDatabase branch manifest resolution (<prefix>/branches/<db>/ranges/range-1/manifest.json).
		branchDocs := []queryOnlyHTTPTestDoc{
			{ID: "row/branch-1", Category: "preview", Region: "us-east", Amount: 42, Text: "branch preview doc", Vector: []float32{1, 0, 0}},
		}
		publishQueryOnlyTestRange(
			t, ctx, backend,
			prefix,
			path.Join(prefix, "branches", "pr_preview_7", "ranges", "range-1", objstore.DefaultManifestFileName),
			"range-1",
			commitMVCC, 0, branchDocs,
		)
		nBranch, err := NewNode(ctx, NodeConfig{
			Mode:              ModeCloudCold,
			PartitionID:       "analytics-branch",
			Role:              RoleQueryOnly,
			DataDir:           t.TempDir(),
			HTTPAddr:          "127.0.0.1:0",
			QueryDatabase:     "pr_preview_7",
			QueryMaxStaleness: 50 * time.Millisecond,
			S3: S3Config{
				FSDir:  s3Dir,
				Prefix: prefix,
			},
		})
		if err != nil {
			t.Fatalf("NewNode(QueryDatabase): %v", err)
		}
		defer func() { _ = nBranch.Close(context.Background()) }()

		resp, body := doJSONPost(t, client, nBranch.HTTPURL()+"/v1/query/plan", QueryPlanHTTPRequest{
			StartKey:    "row/",
			EndKey:      "row/\xff",
			ReadTS:      &commitTS,
			Projections: []string{"id", "category"},
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("branch plan status=%d body=%s", resp.StatusCode, string(body))
		}
		var branchOut QueryPlanHTTPResponse
		if err := json.Unmarshal(body, &branchOut); err != nil {
			t.Fatalf("unmarshal branch plan: %v", err)
		}
		if len(branchOut.Rows) != 1 || branchOut.Rows[0]["id"] != "row/branch-1" {
			t.Fatalf("branch plan rows = %+v, want row/branch-1", branchOut.Rows)
		}

		// 2. QueryPerRangePrefix manifest resolution (<prefix>/ranges/range-1/manifest.json with per-range object prefix).
		prpPrefix := "qo-per-range"
		prpDocs := []queryOnlyHTTPTestDoc{
			{ID: "row/prp-1", Category: "isolated", Region: "us-west", Amount: 77, Text: "per range prefix doc", Vector: []float32{0, 0, 1}},
		}
		publishQueryOnlyTestRange(
			t, ctx, backend,
			path.Join(prpPrefix, "ranges", "range-1"),
			path.Join(prpPrefix, "ranges", "range-1", objstore.DefaultManifestFileName),
			"range-1",
			commitMVCC, 0, prpDocs,
		)
		nPRP, err := NewNode(ctx, NodeConfig{
			Mode:                ModeCloudCold,
			PartitionID:         "analytics-prp",
			Role:                RoleQueryOnly,
			DataDir:             t.TempDir(),
			HTTPAddr:            "127.0.0.1:0",
			QueryPerRangePrefix: true,
			S3: S3Config{
				FSDir:  s3Dir,
				Prefix: prpPrefix,
			},
		})
		if err != nil {
			t.Fatalf("NewNode(QueryPerRangePrefix): %v", err)
		}
		defer func() { _ = nPRP.Close(context.Background()) }()

		resp, body = doJSONPost(t, client, nPRP.HTTPURL()+"/v1/query/plan", QueryPlanHTTPRequest{
			StartKey:    "row/",
			EndKey:      "row/\xff",
			ReadTS:      &commitTS,
			Projections: []string{"id"},
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("per-range-prefix plan status=%d body=%s", resp.StatusCode, string(body))
		}
		var prpOut QueryPlanHTTPResponse
		if err := json.Unmarshal(body, &prpOut); err != nil {
			t.Fatalf("unmarshal per-range-prefix plan: %v", err)
		}
		if len(prpOut.Rows) != 1 || prpOut.Rows[0]["id"] != "row/prp-1" {
			t.Fatalf("per-range-prefix rows = %+v, want row/prp-1", prpOut.Rows)
		}

		// 3. Negative QueryMaxStaleness fails closed with virtuallog.ErrInvalidConfig.
		_, err = NewNode(ctx, NodeConfig{
			Mode:              ModeCloudCold,
			PartitionID:       "bad-staleness",
			Role:              RoleQueryOnly,
			DataDir:           t.TempDir(),
			QueryMaxStaleness: -time.Second,
			S3: S3Config{
				FSDir:  s3Dir,
				Prefix: prefix,
			},
		})
		if !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("negative QueryMaxStaleness err = %v, want ErrInvalidConfig", err)
		}

		// 3b. Combining QueryDatabase + QueryPerRangePrefix fails closed with virtuallog.ErrInvalidConfig.
		_, err = NewNode(ctx, NodeConfig{
			Mode:                ModeCloudCold,
			PartitionID:         "bad-combo",
			Role:                RoleQueryOnly,
			DataDir:             t.TempDir(),
			QueryDatabase:       "pr_preview_7",
			QueryPerRangePrefix: true,
			S3: S3Config{
				FSDir:  s3Dir,
				Prefix: prefix,
			},
		})
		if !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("QueryDatabase+QueryPerRangePrefix err = %v, want ErrInvalidConfig", err)
		}

		// 3c. Lossless base64 binary key bounds + controlled node HLC implicit read_ts.
		binStart := []byte("row/")
		binEnd := []byte("row/\xff")
		binResp, binBody := doJSONPost(t, client, nBranch.HTTPURL()+"/v1/query/plan", QueryPlanHTTPRequest{
			StartKeyB64: base64.StdEncoding.EncodeToString(binStart),
			EndKeyB64:   base64.StdEncoding.EncodeToString(binEnd),
			Projections: []string{"id"},
		})
		if binResp.StatusCode != http.StatusOK {
			t.Fatalf("b64 plan status=%d body=%s", binResp.StatusCode, string(binBody))
		}
		var binPlanOut QueryPlanHTTPResponse
		if err := json.Unmarshal(binBody, &binPlanOut); err != nil {
			t.Fatalf("unmarshal b64 plan: %v", err)
		}
		if len(binPlanOut.Rows) != 1 || binPlanOut.Rows[0]["id"] != "row/branch-1" {
			t.Fatalf("b64 plan rows = %+v, want row/branch-1", binPlanOut.Rows)
		}
		hybBinResp, hybBinBody := doJSONPost(t, client, nBranch.HTTPURL()+"/v1/query/hybrid", QueryHybridHTTPRequest{
			StartKeyB64: base64.StdEncoding.EncodeToString(binStart),
			EndKeyB64:   base64.StdEncoding.EncodeToString(binEnd),
			QueryText:   "branch preview",
			TextField:   "text",
			TopK:        1,
		})
		if hybBinResp.StatusCode != http.StatusOK {
			t.Fatalf("b64 hybrid status=%d body=%s", hybBinResp.StatusCode, string(hybBinBody))
		}
		var hybBinOut QueryHybridHTTPResponse
		if err := json.Unmarshal(hybBinBody, &hybBinOut); err != nil {
			t.Fatalf("unmarshal b64 hybrid: %v", err)
		}
		if len(hybBinOut.Hits) != 1 || hybBinOut.Hits[0].IDB64 != base64.StdEncoding.EncodeToString([]byte("row/branch-1")) {
			t.Fatalf("b64 hybrid hits = %+v, want id_b64=%q", hybBinOut.Hits, base64.StdEncoding.EncodeToString([]byte("row/branch-1")))
		}
		// Verify resolveQueryReadTS uses the node's configured HLC when read_ts is omitted.
		ctrlClk, err := hlc.NewClock(hlc.Config{
			Source: fixedQueryClockSource(time.Unix(1_800_000_000, 0).UTC().UnixNano()),
		})
		if err != nil {
			t.Fatalf("NewClock: %v", err)
		}
		gotTS := resolveQueryReadTS(ctrlClk, nil)
		if gotTS.WallTime != time.Unix(1_800_000_000, 0).UTC().UnixNano() {
			t.Fatalf("resolveQueryReadTS(ctrlClk, nil) = %v, want 1800000000s", gotTS)
		}

		// 4. JSON config loading preserves QueryDatabase, QueryMaxStaleness, QueryPerRangePrefix.
		cfgPath := filepath.Join(t.TempDir(), "qo.json")
		rawCfg := `{
			"mode": "cloud-cold",
			"partition_id": "analytics",
			"role": "query-only",
			"data_dir": "/tmp/qo",
			"query_database": "main",
			"query_max_staleness": 250000000,
			"query_per_range_prefix": true,
			"s3": {"fs_dir": "/tmp/s3", "prefix": "p"}
		}`
		writeFileAtomic(t, cfgPath, []byte(rawCfg))
		var loaded NodeConfig
		if err := LoadJSONConfig(cfgPath, &loaded); err != nil {
			t.Fatalf("LoadJSONConfig: %v", err)
		}
		if loaded.QueryDatabase != "main" || loaded.QueryMaxStaleness != 250*time.Millisecond || !loaded.QueryPerRangePrefix {
			t.Fatalf("unexpected decoded query config: db=%q staleness=%s prp=%v", loaded.QueryDatabase, loaded.QueryMaxStaleness, loaded.QueryPerRangePrefix)
		}
	})
}

func TestNode_QueryOnlyHTTP_MTLSAndErrorPaths(t *testing.T) {
	ctx := context.Background()
	s3Dir, prefix, commitTS, _, _ := makeQueryOnlyHTTPTestFixture(t, ctx)

	t.Run("non_query_only_node_returns_501_and_405", func(t *testing.T) {
		oltpNode, err := NewNode(ctx, NodeConfig{
			Mode:               ModeSelfHosted,
			NodeID:             1,
			PartitionID:        "p-oltp",
			Epoch:              1,
			Role:               virtuallog.RolePrimary,
			DataDir:            t.TempDir(),
			HTTPAddr:           "127.0.0.1:0",
			DisableP2PSnapshot: true,
			DisableWALSync:     true,
		})
		if err != nil {
			t.Fatalf("NewNode(primary): %v", err)
		}
		defer func() { _ = oltpNode.Close(context.Background()) }()

		if oltpNode.QueryRangeCache() != nil {
			t.Fatalf("QueryRangeCache() != nil on OLTP primary node")
		}

		client := &http.Client{Timeout: 5 * time.Second}
		for _, ep := range []string{"/v1/query/plan", "/v1/query/hybrid"} {
			resp, body := doJSONPost(t, client, oltpNode.HTTPURL()+ep, map[string]any{})
			if resp.StatusCode != http.StatusNotImplemented {
				t.Fatalf("POST %s on OLTP node status = %d, want 501 (body=%s)", ep, resp.StatusCode, string(body))
			}

			getResp, err := client.Get(oltpNode.HTTPURL() + ep)
			if err != nil {
				t.Fatalf("GET %s: %v", ep, err)
			}
			_ = getResp.Body.Close()
			if getResp.StatusCode != http.StatusMethodNotAllowed {
				t.Fatalf("GET %s status = %d, want 405", ep, getResp.StatusCode)
			}
			if getResp.Header.Get("Allow") != http.MethodPost {
				t.Fatalf("GET %s Allow = %q, want POST", ep, getResp.Header.Get("Allow"))
			}
		}
	})

	t.Run("strict_json_method_oversize_and_validation_errors", func(t *testing.T) {
		n, err := NewNode(ctx, NodeConfig{
			Mode:         ModeCloudCold,
			PartitionID:  "analytics-err",
			Role:         RoleQueryOnly,
			DataDir:      t.TempDir(),
			HTTPAddr:     "127.0.0.1:0",
			MaxBodyBytes: 512,
			S3: S3Config{
				FSDir:  s3Dir,
				Prefix: prefix,
			},
		})
		if err != nil {
			t.Fatalf("NewNode(RoleQueryOnly): %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		client := &http.Client{Timeout: 5 * time.Second}

		// Non-POST methods must return 405 Method Not Allowed.
		for _, ep := range []string{"/v1/query/plan", "/v1/query/hybrid"} {
			for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
				req, err := http.NewRequest(method, n.HTTPURL()+ep, nil)
				if err != nil {
					t.Fatalf("NewRequest(%s %s): %v", method, ep, err)
				}
				resp, err := client.Do(req)
				if err != nil {
					t.Fatalf("%s %s: %v", method, ep, err)
				}
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusMethodNotAllowed {
					t.Fatalf("%s %s status = %d, want 405", method, ep, resp.StatusCode)
				}
			}
		}

		// Malformed, unknown-field, empty, trailing, and semantically invalid JSON bodies -> 400.
		badCases := []struct {
			name   string
			ep     string
			body   string
			status int
		}{
			{"plan_empty_body", "/v1/query/plan", "", http.StatusBadRequest},
			{"plan_null_body", "/v1/query/plan", "null", http.StatusBadRequest},
			{"plan_malformed_json", "/v1/query/plan", "{not-json", http.StatusBadRequest},
			{"plan_unknown_field", "/v1/query/plan", `{"unknown_field": true}`, http.StatusBadRequest},
			{"plan_trailing_garbage", "/v1/query/plan", `{"limit": 1} {"extra": 2}`, http.StatusBadRequest},
			{"plan_invalid_agg_op", "/v1/query/plan", `{"aggregates":[{"op":"median","field":"amount"}]}`, http.StatusBadRequest},
			{"plan_empty_order_by_field", "/v1/query/plan", `{"order_by":[{"field":""}]}`, http.StatusBadRequest},
			{"plan_limit_plus_offset_overflow_ordered", "/v1/query/plan", fmt.Sprintf(`{"limit":%d,"offset":1,"order_by":[{"field":"amount"}]}`, math.MaxInt), http.StatusBadRequest},
			{"plan_limit_plus_offset_overflow_plain", "/v1/query/plan", fmt.Sprintf(`{"limit":%d,"offset":1}`, math.MaxInt), http.StatusBadRequest},
			{"plan_page_size_ceiling", "/v1/query/plan", `{"page_size":100000}`, http.StatusBadRequest},
			{"plan_concurrency_ceiling", "/v1/query/plan", `{"max_concurrency":500}`, http.StatusBadRequest},
			{"plan_memory_ceiling", "/v1/query/plan", `{"max_query_memory_bytes":1073741824}`, http.StatusBadRequest},
			{"plan_conflicting_key_encodings", "/v1/query/plan", `{"start_key":"a","start_key_b64":"YQ=="}`, http.StatusBadRequest},
			{"plan_bad_ranges_override", "/v1/query/plan", `{"ranges":[{"range_id":0,"range_epoch":1}]}`, http.StatusBadRequest},
			{"plan_non_contiguous_ranges", "/v1/query/plan", `{"ranges":[{"range_id":1,"range_epoch":1,"end_key":"a"},{"range_id":2,"range_epoch":1,"start_key":"b"}]}`, http.StatusBadRequest},
			{"plan_oversized_body", "/v1/query/plan", `{"start_key":"` + strings.Repeat("a", 600) + `"}`, http.StatusRequestEntityTooLarge},
			{"hybrid_empty_body", "/v1/query/hybrid", "", http.StatusBadRequest},
			{"hybrid_null_body", "/v1/query/hybrid", "null", http.StatusBadRequest},
			{"hybrid_unknown_field", "/v1/query/hybrid", `{"bogus_param": 42, "top_k": 1}`, http.StatusBadRequest},
			{"hybrid_trailing_garbage", "/v1/query/hybrid", `{"query_text":"a","top_k":1} trailing`, http.StatusBadRequest},
			{"hybrid_invalid_vector_metric", "/v1/query/hybrid", `{"query_vector":[1,0,0],"vector_metric":"manhattan","top_k":1}`, http.StatusBadRequest},
			{"hybrid_missing_query", "/v1/query/hybrid", `{"top_k":3}`, http.StatusBadRequest},
			{"hybrid_zero_topk", "/v1/query/hybrid", `{"query_text":"quantum","top_k":0}`, http.StatusBadRequest},
			{"hybrid_topk_ceiling", "/v1/query/hybrid", `{"query_text":"quantum","top_k":5000}`, http.StatusBadRequest},
			{"hybrid_candidate_limit_ceiling", "/v1/query/hybrid", `{"query_text":"quantum","top_k":1,"candidate_limit":50000}`, http.StatusBadRequest},
			{"hybrid_oversized_body", "/v1/query/hybrid", `{"query_text":"` + strings.Repeat("z", 600) + `","top_k":1}`, http.StatusRequestEntityTooLarge},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				resp, err := client.Post(n.HTTPURL()+tc.ep, "application/json", strings.NewReader(tc.body))
				if err != nil {
					t.Fatalf("POST %s: %v", tc.ep, err)
				}
				respBody, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != tc.status {
					t.Fatalf("%s: status = %d, want %d (body=%s)", tc.name, resp.StatusCode, tc.status, string(respBody))
				}
			})
		}

		// Write endpoints remain fail-closed with 409 Conflict.
		writeResp, err := client.Post(n.HTTPURL()+"/v1/kv/write", "application/json", strings.NewReader(`{"partition_id":"p0","key":"k","value":"v"}`))
		if err != nil {
			t.Fatalf("POST /v1/kv/write: %v", err)
		}
		_ = writeResp.Body.Close()
		if writeResp.StatusCode != http.StatusConflict {
			t.Fatalf("POST /v1/kv/write status = %d, want 409 Conflict", writeResp.StatusCode)
		}
	})

	t.Run("mtls_require_client_cert_enforced", func(t *testing.T) {
		dir := t.TempDir()
		pki := newClusterTestPKI(t, "treedb-qo-mtls-ca")
		roguePKI := newClusterTestPKI(t, "rogue-ca")

		caPath := filepath.Join(dir, "ca.pem")
		writeFileAtomic(t, caPath, pki.caPEM)

		srvCertPEM, srvKeyPEM, _ := pki.issue(t, tlsconfig.RoleNode, "qo-mtls-1")
		srvCertPath := filepath.Join(dir, "server.crt")
		srvKeyPath := filepath.Join(dir, "server.key")
		writeFileAtomic(t, srvCertPath, srvCertPEM)
		writeFileAtomic(t, srvKeyPath, srvKeyPEM)

		n, err := NewNode(ctx, NodeConfig{
			Mode:        ModeCloudCold,
			PartitionID: "analytics-mtls",
			Role:        RoleQueryOnly,
			DataDir:     t.TempDir(),
			HTTPAddr:    "127.0.0.1:0",
			S3: S3Config{
				FSDir:  s3Dir,
				Prefix: prefix,
			},
			TLS: TLSConfig{
				CertFile:          srvCertPath,
				KeyFile:           srvKeyPath,
				CAFile:            caPath,
				RequireClientCert: true,
			},
		})
		if err != nil {
			t.Fatalf("NewNode(mTLS RoleQueryOnly): %v", err)
		}
		defer func() { _ = n.Close(context.Background()) }()

		caPool := x509.NewCertPool()
		if !caPool.AppendCertsFromPEM(pki.caPEM) {
			t.Fatalf("append cluster CA PEM")
		}

		makeClient := func(certPEM, keyPEM []byte) *http.Client {
			tlsCfg := &tls.Config{
				MinVersion: tls.VersionTLS13,
				RootCAs:    caPool,
			}
			if len(certPEM) > 0 {
				cert, err := tls.X509KeyPair(certPEM, keyPEM)
				if err != nil {
					t.Fatalf("X509KeyPair: %v", err)
				}
				tlsCfg.Certificates = []tls.Certificate{cert}
			}
			return &http.Client{
				Timeout: 5 * time.Second,
				Transport: &http.Transport{
					TLSClientConfig: tlsCfg,
				},
			}
		}

		planReqBody, _ := json.Marshal(QueryPlanHTTPRequest{
			StartKey:    "row/",
			EndKey:      "row/\xff",
			ReadTS:      &commitTS,
			Projections: []string{"id"},
			Limit:       2,
		})

		// 1. Client without client certificate is rejected at TLS handshake.
		noCertClient := makeClient(nil, nil)
		if resp, err := noCertClient.Post(n.HTTPURL()+"/v1/query/plan", "application/json", bytes.NewReader(planReqBody)); err == nil {
			_ = resp.Body.Close()
			t.Fatalf("expected TLS rejection without client cert, got HTTP %d", resp.StatusCode)
		}

		// 2. Client with rogue CA certificate is rejected at TLS handshake.
		rogueCertPEM, rogueKeyPEM, _ := roguePKI.issue(t, tlsconfig.RoleClient, "rogue-client")
		rogueClient := makeClient(rogueCertPEM, rogueKeyPEM)
		if resp, err := rogueClient.Post(n.HTTPURL()+"/v1/query/plan", "application/json", bytes.NewReader(planReqBody)); err == nil {
			_ = resp.Body.Close()
			t.Fatalf("expected TLS rejection for rogue-CA client cert, got HTTP %d", resp.StatusCode)
		}

		// 3. Client with valid cluster CA cert but unauthorized role (RoleSafekeeper) is rejected with 403 Forbidden.
		skCertPEM, skKeyPEM, _ := pki.issue(t, tlsconfig.RoleSafekeeper, "sk-unauthorized")
		skClient := makeClient(skCertPEM, skKeyPEM)
		for _, ep := range []string{"/v1/query/plan", "/v1/query/hybrid"} {
			resp, err := skClient.Post(n.HTTPURL()+ep, "application/json", bytes.NewReader(planReqBody))
			if err != nil {
				t.Fatalf("RoleSafekeeper POST %s unexpected transport err: %v", ep, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusForbidden {
				t.Fatalf("RoleSafekeeper POST %s status = %d, want 403 Forbidden", ep, resp.StatusCode)
			}
		}

		// 4. Authorized RoleClient certificate succeeds on both /v1/query/plan and /v1/query/hybrid.
		okCertPEM, okKeyPEM, _ := pki.issue(t, tlsconfig.RoleClient, "olap-client-1")
		okClient := makeClient(okCertPEM, okKeyPEM)

		resp, body := doJSONPost(t, okClient, n.HTTPURL()+"/v1/query/plan", QueryPlanHTTPRequest{
			StartKey:    "row/",
			EndKey:      "row/\xff",
			ReadTS:      &commitTS,
			Projections: []string{"id"},
			Limit:       2,
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("authorized mTLS POST /v1/query/plan status = %d body=%s", resp.StatusCode, string(body))
		}
		var planOut QueryPlanHTTPResponse
		if err := json.Unmarshal(body, &planOut); err != nil {
			t.Fatalf("unmarshal mTLS plan: %v", err)
		}
		if len(planOut.Rows) != 2 || planOut.Stats.OLTPPrimaryRPCs != 0 || planOut.Stats.WALBytesWritten != 0 {
			t.Fatalf("unexpected mTLS plan output: %+v", planOut)
		}

		resp, body = doJSONPost(t, okClient, n.HTTPURL()+"/v1/query/hybrid", QueryHybridHTTPRequest{
			QueryText:    "quantum pulsar needle",
			TextField:    "text",
			QueryVector:  []float32{1.0, 0.0, 0.0},
			VectorField:  "vector",
			VectorMetric: "cosine",
			TopK:         2,
			StartKey:     "row/",
			EndKey:       "row/\xff",
			ReadTS:       &commitTS,
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("authorized mTLS POST /v1/query/hybrid status = %d body=%s", resp.StatusCode, string(body))
		}
		var hybridOut QueryHybridHTTPResponse
		if err := json.Unmarshal(body, &hybridOut); err != nil {
			t.Fatalf("unmarshal mTLS hybrid: %v", err)
		}
		if len(hybridOut.Hits) == 0 || hybridOut.Hits[0].ID != "row/004" || hybridOut.Stats.OLTPPrimaryRPCs != 0 || hybridOut.Stats.WALBytesWritten != 0 {
			t.Fatalf("unexpected mTLS hybrid output: %+v", hybridOut)
		}
	})
}

func BenchmarkNode_QueryOnlyHTTP_Plan(b *testing.B) {
	ctx := context.Background()
	s3Dir := b.TempDir()
	prefix := "qo-bench"
	backend, err := objstore.NewFSBackend(s3Dir)
	if err != nil {
		b.Fatalf("NewFSBackend: %v", err)
	}
	clk, _ := hlc.NewClock(hlc.Config{})
	commitTS := clk.Now()
	commitMVCC, _ := commitTS.ToMVCCUint64()

	oltpDir := filepath.Join(b.TempDir(), "range-1")
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, oltpDir))
	if err != nil {
		b.Fatalf("treedb.Open: %v", err)
	}
	ms := mvcc.New(db)
	muts := make([]mvcc.Mutation, 0, 50)
	for i := 0; i < 50; i++ {
		raw, _ := json.Marshal(queryOnlyHTTPTestDoc{
			ID:       fmt.Sprintf("row/%03d", i),
			Category: fmt.Sprintf("cat-%d", i%4),
			Region:   "us-east",
			Amount:   float64(i + 1),
			Text:     "benchmark doc",
		})
		muts = append(muts, mvcc.Mutation{Key: []byte(fmt.Sprintf("row/%03d", i)), Value: raw})
	}
	if err := ms.CommitAt(commitMVCC, muts, mvcc.CommitRelaxed); err != nil {
		b.Fatalf("CommitAt: %v", err)
	}
	manifest, err := objstore.StageIncrementalSnapshot(ctx, db, oltpDir, backend, prefix, nil, objstore.PublishOptions{
		PartitionID: "range-1",
	})
	if err != nil {
		b.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	manifestRaw, _ := json.Marshal(manifest)
	if err := backend.Put(ctx, path.Join(prefix, "ranges", "range-1", objstore.DefaultManifestFileName), manifestRaw, "application/json"); err != nil {
		b.Fatalf("backend.Put: %v", err)
	}
	_ = db.Close()

	n, err := NewNode(ctx, NodeConfig{
		Mode:        ModeCloudCold,
		PartitionID: "bench",
		Role:        RoleQueryOnly,
		DataDir:     b.TempDir(),
		HTTPAddr:    "127.0.0.1:0",
		S3:          S3Config{FSDir: s3Dir, Prefix: prefix},
	})
	if err != nil {
		b.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = n.Close(context.Background()) }()

	// Ensure default cache has Range 1 mounted before timed loop.
	reqBody, _ := json.Marshal(QueryPlanHTTPRequest{
		StartKey:   "row/",
		EndKey:     "row/\xff",
		ReadTS:     &commitTS,
		GroupBy:    []string{"category"},
		Aggregates: []QueryAggregateWire{{Op: "sum", Field: "amount", Alias: "total"}},
		OrderBy:    []QueryOrderByWire{{Field: "category"}},
	})
	client := &http.Client{Timeout: 5 * time.Second}
	warmResp, err := client.Post(n.HTTPURL()+"/v1/query/plan", "application/json", bytes.NewReader(reqBody))
	if err != nil {
		b.Fatalf("warmup POST: %v", err)
	}
	_, _ = io.Copy(io.Discard, warmResp.Body)
	_ = warmResp.Body.Close()
	if warmResp.StatusCode != http.StatusOK {
		b.Fatalf("warmup status = %d", warmResp.StatusCode)
	}

	// Confirm zero accidental mutation of RangeCache during warmup.
	if snap := n.QueryRangeCache().Snapshot(); len(snap) != 1 || snap[0].RangeID != 1 {
		b.Fatalf("unexpected RangeCache snapshot: %+v", snap)
	}
	_ = rangedir.RangeID(1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.Post(n.HTTPURL()+"/v1/query/plan", "application/json", bytes.NewReader(reqBody))
		if err != nil {
			b.Fatalf("POST /v1/query/plan: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b.Fatalf("status = %d", resp.StatusCode)
		}
	}
}
