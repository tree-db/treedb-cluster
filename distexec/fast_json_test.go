package distexec

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/tree-db/treedb-distributed/rangedir"
)

func TestDecodeNeededJSONFields_ParityAndEdgeCases(t *testing.T) {
	needed := map[string]string{
		"region":   "region",
		"category": "category",
		"amount":   "amount",
		"active":   "active",
		"note":     "note",
		"nested":   "nested",
		"\ufffd":   "\ufffd",
		"":         "",
		"*":        "*",
	}
	cases := []string{
		`{"id":"row/001","region":"us-east","category":"compute","amount":123.45,"active":true,"note":null,"extra":[1,2,{"a":"b"}],"pad":"unused-value"}`,
		`{"region":"eu-west","category":"storage","amount":-0.5e2,"active":false,"ignored_obj":{"x":[true,false,null,42]}}`,
		`{"region":"ap-south","category":"line1\nline2","amount":0,"nested":{"k":[1,2]}}`,
		`{"category":"old","category":"new","amount":99}`,
		`{}`,
		`   { "region" : "us-west" , "amount" : 7 }   `,
		"{\"region\":\"\xff\",\"\xff\":\"bad-utf8-key\",\"\":\"empty-key\",\"*\":7}",
		`{"region":"us-east","ignored":1e-400}`,
	}

	dst := make(map[string]any, len(needed))
	for i, raw := range cases {
		if err := decodeNeededJSONFields([]byte(raw), needed, dst); err != nil {
			t.Fatalf("case %d (%s): unexpected err: %v", i, raw, err)
		}
		var full map[string]any
		if err := json.Unmarshal([]byte(raw), &full); err != nil {
			t.Fatalf("case %d stdlib unmarshal: %v", i, err)
		}
		want := make(map[string]any)
		for k := range needed {
			if v, ok := full[k]; ok {
				want[k] = v
			}
		}
		if !reflect.DeepEqual(dst, want) {
			t.Fatalf("case %d mismatch:\n got=%#v\nwant=%#v", i, dst, want)
		}
	}

	malformed := []string{
		``,
		`[]`,
		`{"region":"us-east"`,
		`{"region":undefined}`,
		`{"region":"us-east",}`,
		`{"region":"us-east"} trailing`,
		`{"amount":01}`,
		`{"region":"us-east","ignored":[1e400]}`,
		`{"region":"us-east","ignored":"bad\qescape"}`,
		`{"region":"us-east","ignored":"bad\u123g"}`,
	}
	for i, raw := range malformed {
		if err := decodeNeededJSONFields([]byte(raw), needed, dst); err == nil {
			t.Fatalf("malformed case %d (%q): expected error, got nil", i, raw)
		}
	}
}

func TestScanFlatJSONObject_SkipsEscapedUnreferencedStringsOnFastPath(t *testing.T) {
	needed := map[string]string{"id": "id", "amount": "amount"}
	dst := make(map[string]any, len(needed))
	raw := []byte(`{"id":"r1","note":"line1\n\"quoted\"\\\u0041","nested":{"k\n":"v\t","arr":["a\/b"]},"amount":42}`)
	if err := scanFlatJSONObject(raw, needed, dst); err != nil {
		t.Fatalf("expected fast path without fallback, got err: %v", err)
	}
	if dst["id"] != "r1" || dst["amount"] != float64(42) || len(dst) != 2 {
		t.Fatalf("unexpected decoded map: %#v", dst)
	}
}

func TestCollectReferencedFields_EmptyAndStarFields(t *testing.T) {
	fields, ok := collectReferencedFields(
		And(Eq("", "match"), Gt("x", 1)),
		[]string{""},
		[]AggregateSpec{
			{Op: AggCount, Field: "*"},
			{Op: AggCount, Field: ""},
			{Op: AggSum, Field: "*"},
			{Op: AggSum, Field: ""},
		},
		[]string{""},
		[]OrderBySpec{{Field: ""}},
	)
	if !ok {
		t.Fatalf("expected selective field set")
	}
	for _, want := range []string{"", "*", "x"} {
		if got, exists := fields[want]; !exists || got != want {
			t.Fatalf("missing literal referenced field %q in %#v", want, fields)
		}
	}

	// Count(*) alone should not require field "*".
	countOnly, ok := collectReferencedFields(nil, nil, []AggregateSpec{{Op: AggCount, Field: "*"}}, nil, nil)
	if !ok {
		t.Fatalf("expected selective field set for COUNT(*)")
	}
	if _, exists := countOnly["*"]; exists {
		t.Fatalf("COUNT(*) should not require decoding literal field '*': %#v", countOnly)
	}
}

func TestAppendGroupKeyBytes_ParityWithBuildGroupKey(t *testing.T) {
	cols := []string{"region", "category", "tier", "active", "missing"}
	doc := map[string]any{
		"region":   "us-east",
		"category": "compute",
		"tier":     float64(3.5),
		"active":   true,
	}
	wantKey, _ := buildGroupKey(cols, doc)
	gotBuf, _ := appendGroupKeyBytes(nil, nil, cols, doc)
	if string(gotBuf) != wantKey {
		t.Fatalf("appendGroupKeyBytes = %q, want %q", string(gotBuf), wantKey)
	}
}

type benchSliceScanner struct {
	rows []ScanRow
}

func (s *benchSliceScanner) ScanPage(_ context.Context, req ScanPageRequest) (ScanPage, error) {
	start := 0
	if req.HasResume {
		start = len(s.rows)
		for i, r := range s.rows {
			if string(r.Key) > string(req.ResumeAfter) {
				start = i
				break
			}
		}
	}
	end := start + req.PageSize
	if end > len(s.rows) {
		end = len(s.rows)
	}
	var nextResume []byte
	if end > start {
		nextResume = s.rows[end-1].Key
	}
	return ScanPage{
		Rows:            s.rows[start:end],
		NextResumeAfter: nextResume,
		RowsScanned:     int64(end - start),
		HasMore:         end < len(s.rows),
	}, nil
}

func BenchmarkScannerPushdownExecutor_GroupByFastJSON(b *testing.B) {
	cats := []string{"compute", "storage", "network", "analytics"}
	regs := []string{"us-east", "eu-west"}
	rows := make([]ScanRow, 1000)
	for i := range rows {
		raw := fmt.Sprintf(
			`{"id":"row/%06d","region":"%s","category":"%s","amount":%d,"owner":"team-%d","payload":"%s","tags":["a","b","c"],"meta":{"seq":%d,"ok":true}}`,
			i, regs[i%len(regs)], cats[(i/len(regs))%len(cats)], (i+1)*10, i%16,
			"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", i,
		)
		rows[i] = ScanRow{Key: []byte(fmt.Sprintf("row/%06d", i)), Value: []byte(raw)}
	}
	exec := NewScannerPushdownExecutor(&benchSliceScanner{rows: rows})
	req := PushdownRangeRequest{
		Range:   rangedir.RangeDescriptor{RangeID: rangedir.RangeID(1)},
		Where:   Eq("region", "us-east"),
		GroupBy: []string{"category"},
		Aggregates: []AggregateSpec{
			{Op: AggCount, Alias: "cnt"},
			{Op: AggSum, Field: "amount", Alias: "total"},
			{Op: AggAvg, Field: "amount", Alias: "avg_amt"},
		},
		PageSize: 256,
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := exec.ExecuteRange(ctx, req)
		if err != nil || len(res.Groups) != 4 || res.RowsMatched != 500 {
			b.Fatalf("ExecuteRange err=%v groups=%d matched=%d", err, len(res.Groups), res.RowsMatched)
		}
	}
}
