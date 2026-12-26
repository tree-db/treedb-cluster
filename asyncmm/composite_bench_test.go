package asyncmm

import (
	"bytes"
	"testing"

	"github.com/tree-db/treedb-distributed/crdt"
	"github.com/tree-db/treedb-distributed/hlc"
)

func TestMergeCompositeEncoded_BitIdenticalToMergeCompositeCRDT(t *testing.T) {
	st1 := crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1_000_000, Logical: 1}, RegionID: "us-east", NodeID: 1}
	st2 := crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1_000_100, Logical: 1}, RegionID: "eu-west", NodeID: 2}

	var c1, c2 crdt.PNCounter
	c1.Add("us-east", 1, 10)
	c2.Add("eu-west", 2, 7)

	var s1, s2 crdt.ORSet
	s1.Add([]byte("item-a"), st1)
	s2.Add([]byte("item-b"), st2)

	a := CompositeCRDT{
		Fields:   crdt.NewFieldLWW(map[string][]byte{"name": []byte(`"alice"`), "city": []byte(`"nyc"`)}, st1),
		Counters: map[string]crdt.PNCounter{"clicks": c1, "zero": {Slots: []crdt.PNCounterSlot{{RegionID: "us-east", NodeID: 1}}}},
		Sets:     map[string]crdt.ORSet{"cart": s1, "empty": {}},
	}
	b := CompositeCRDT{
		Fields:   crdt.NewFieldLWW(map[string][]byte{"city": []byte(`"berlin"`), "tier": []byte(`"pro"`)}, st2),
		Counters: map[string]crdt.PNCounter{"clicks": c2},
		Sets:     map[string]crdt.ORSet{"cart": s2},
	}

	rawA := EncodeCompositeCRDT(a)
	rawB := EncodeCompositeCRDT(b)
	want := EncodeCompositeCRDT(MergeCompositeCRDT(a, b))

	var sc crdt.MergeScratch
	gotAB, _, _, err := MergeEncoded(ConflictPolicyCRDT, rawA, rawB, &sc)
	if err != nil {
		t.Fatalf("MergeEncoded(A,B): %v", err)
	}
	gotBA, _, _, err := MergeEncoded(ConflictPolicyCRDT, rawB, rawA, &sc)
	if err != nil {
		t.Fatalf("MergeEncoded(B,A): %v", err)
	}
	if !bytes.Equal(gotAB, want) {
		t.Fatalf("MergeEncoded(A,B) != EncodeCompositeCRDT(MergeCompositeCRDT(A,B))")
	}
	if !bytes.Equal(gotAB, gotBA) {
		t.Fatalf("MergeEncoded not commutative across A,B vs B,A")
	}
}

func BenchmarkMergeEncoded_CompositeCRDT_WithScratch(b *testing.B) {
	st1 := crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1_000_000, Logical: 1}, RegionID: "us-east", NodeID: 1}
	st2 := crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: 1_000_100, Logical: 1}, RegionID: "eu-west", NodeID: 2}
	var c1, c2 crdt.PNCounter
	c1.Add("us-east", 1, 10)
	c2.Add("eu-west", 2, 7)
	var s1, s2 crdt.ORSet
	s1.Add([]byte("item-a"), st1)
	s2.Add([]byte("item-b"), st2)
	rawA := EncodeCompositeCRDT(CompositeCRDT{
		Fields:   crdt.NewFieldLWW(map[string][]byte{"name": []byte(`"alice"`), "city": []byte(`"nyc"`)}, st1),
		Counters: map[string]crdt.PNCounter{"clicks": c1},
		Sets:     map[string]crdt.ORSet{"cart": s1},
	})
	rawB := EncodeCompositeCRDT(CompositeCRDT{
		Fields:   crdt.NewFieldLWW(map[string][]byte{"city": []byte(`"berlin"`), "tier": []byte(`"pro"`)}, st2),
		Counters: map[string]crdt.PNCounter{"clicks": c2},
		Sets:     map[string]crdt.ORSet{"cart": s2},
	})
	var sc crdt.MergeScratch
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, _, _, err := MergeEncoded(ConflictPolicyCRDT, rawA, rawB, &sc)
		if err != nil || len(out) == 0 {
			b.Fatalf("MergeEncoded err=%v len=%d", err, len(out))
		}
	}
}
