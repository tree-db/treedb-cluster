package crdt

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/tree-db/treedb-distributed/hlc"
)

func makeStamp(wall int64, logical uint32, region string, node uint64) OriginStamp {
	return OriginStamp{
		Timestamp: hlc.Timestamp{WallTime: wall, Logical: logical},
		RegionID:  region,
		NodeID:    node,
	}
}

func TestCRDT_WholeRowTombstoneOrdering(t *testing.T) {
	t1 := makeStamp(1000, 0, "us-east", 1)
	t2 := makeStamp(2000, 0, "eu-west", 2)
	t3 := makeStamp(3000, 0, "ap-northeast", 3)

	oldWrite := WholeRowLWW{Stamp: t1, Payload: []byte("v1")}
	delRow := WholeRowLWW{Stamp: t2, Deleted: true}
	resurrect := WholeRowLWW{Stamp: t3, Payload: []byte("v3")}

	m1 := MergeWholeRow(oldWrite, delRow)
	m2 := MergeWholeRow(delRow, oldWrite)
	if !m1.Deleted || !m1.Stamp.Equal(t2) || len(m1.Payload) != 0 {
		t.Fatalf("expected tombstone at t2 to beat t1 write, got %+v", m1)
	}
	if !bytes.Equal(EncodeWholeRow(m1), EncodeWholeRow(m2)) {
		t.Fatalf("MergeWholeRow not commutative: %x != %x", EncodeWholeRow(m1), EncodeWholeRow(m2))
	}

	r1 := MergeWholeRow(m1, resurrect)
	r2 := MergeWholeRow(resurrect, m1)
	if r1.Deleted || !r1.Stamp.Equal(t3) || string(r1.Payload) != "v3" {
		t.Fatalf("expected t3 resurrection to beat t2 tombstone, got %+v", r1)
	}
	if !bytes.Equal(EncodeWholeRow(r1), EncodeWholeRow(r2)) {
		t.Fatalf("MergeWholeRow resurrection not commutative")
	}

	sameHLCRegionA := WholeRowLWW{Stamp: makeStamp(4000, 5, "ap-south", 9), Payload: []byte("ap")}
	sameHLCRegionB := WholeRowLWW{Stamp: makeStamp(4000, 5, "us-west", 1), Payload: []byte("us")}
	if got := MergeWholeRow(sameHLCRegionA, sameHLCRegionB); string(got.Payload) != "us" {
		t.Fatalf("expected RegionID tie-break us-west > ap-south, got %+v", got)
	}

	sameRegionNode1 := WholeRowLWW{Stamp: makeStamp(4000, 5, "us-west", 1), Payload: []byte("n1")}
	sameRegionNode2 := WholeRowLWW{Stamp: makeStamp(4000, 5, "us-west", 2), Payload: []byte("n2")}
	if got := MergeWholeRow(sameRegionNode1, sameRegionNode2); string(got.Payload) != "n2" {
		t.Fatalf("expected NodeID tie-break 2 > 1, got %+v", got)
	}

	exactLiveA := WholeRowLWW{Stamp: t2, Deleted: false, Payload: []byte("aaa")}
	exactLiveB := WholeRowLWW{Stamp: t2, Deleted: false, Payload: []byte("bbb")}
	exactDel := WholeRowLWW{Stamp: t2, Deleted: true, Payload: []byte("ignored-tombstone-junk")}
	if got := MergeWholeRow(exactLiveA, exactLiveB); string(got.Payload) != "bbb" {
		t.Fatalf("expected exact-stamp live tie-break bbb > aaa, got %+v", got)
	}
	if !bytes.Equal(EncodeWholeRow(MergeWholeRow(exactLiveB, exactDel)), EncodeWholeRow(MergeWholeRow(exactDel, exactLiveB))) {
		t.Fatalf("exact-stamp delete/live tie-break not commutative")
	}
	if got := MergeWholeRow(exactLiveB, exactDel); !got.Deleted || len(got.Payload) != 0 {
		t.Fatalf("expected exact-stamp tombstone to win and have empty payload, got %+v", got)
	}

	enc := EncodeWholeRow(r1)
	dec, err := DecodeWholeRow(enc)
	if err != nil {
		t.Fatalf("DecodeWholeRow: %v", err)
	}
	if !bytes.Equal(EncodeWholeRow(dec), enc) {
		t.Fatalf("DecodeWholeRow round-trip mismatch")
	}
	r1.Payload[0] = 'X'
	if string(dec.Payload) != "v3" {
		t.Fatalf("DecodeWholeRow did not defensively copy payload")
	}
	if _, err := DecodeWholeRow(enc[:len(enc)-1]); err == nil {
		t.Fatalf("expected error on truncated WholeRowLWW encoding")
	}

	if kept, purged := CompactWholeRow(delRow, hlc.Timestamp{WallTime: 2000, Logical: 0}); purged || !kept.Deleted {
		t.Fatalf("tombstone at exact safeGlobalHLC must not be purged: kept=%+v purged=%v", kept, purged)
	}
	if zero, purged := CompactWholeRow(delRow, hlc.Timestamp{WallTime: 2000, Logical: 1}); !purged || !zero.Stamp.IsZero() || zero.Deleted {
		t.Fatalf("tombstone strictly < safeGlobalHLC should be purged: zero=%+v purged=%v", zero, purged)
	}
	if kept, purged := CompactWholeRow(resurrect, hlc.Timestamp{WallTime: 9999, Logical: 0}); purged || string(kept.Payload) != "v3" {
		t.Fatalf("live row must never be purged by CompactWholeRow: kept=%+v purged=%v", kept, purged)
	}
}

func TestCRDT_ConcurrentDisjointFieldsCountersAndTombstones(t *testing.T) {
	// 1. Field-Level HLC-LWW: NYC updates bio while Tokyo concurrently updates avatar -> BOTH survive.
	nycStamp := makeStamp(5000, 0, "us-nyc", 1)
	tokyoStamp := makeStamp(5000, 0, "ap-tokyo", 2)

	nycEnv, err := FromJSON([]byte(`{"bio": "hi from nyc"}`), nycStamp)
	if err != nil {
		t.Fatalf("FromJSON nyc: %v", err)
	}
	tokyoEnv, err := FromJSON([]byte(`{"avatar": "cat.png"}`), tokyoStamp)
	if err != nil {
		t.Fatalf("FromJSON tokyo: %v", err)
	}

	mergedAB := MergeFieldLWW(nycEnv, tokyoEnv)
	mergedBA := MergeFieldLWW(tokyoEnv, nycEnv)
	if !bytes.Equal(EncodeFieldLWW(mergedAB), EncodeFieldLWW(mergedBA)) {
		t.Fatalf("MergeFieldLWW not commutative for disjoint fields")
	}
	jsonBytes, err := mergedAB.MaterializeJSON()
	if err != nil {
		t.Fatalf("MaterializeJSON: %v", err)
	}
	const wantJSON = `{"avatar":"cat.png","bio":"hi from nyc"}`
	if string(jsonBytes) != wantJSON {
		t.Fatalf("MaterializeJSON = %s, want %s", jsonBytes, wantJSON)
	}

	// 2. Whole-row delete T_del blocks late T_old resurrection, while T_new > T_del resurrects cleanly.
	tDel := makeStamp(6000, 0, "eu-frankfurt", 3)
	var delEnv FieldLWWEnvelope
	delEnv.DeleteRow(tDel)

	tOld := makeStamp(4500, 0, "us-west", 4)
	lateOldEnv, err := FromJSON([]byte(`{"bio": "stale-zombie"}`), tOld)
	if err != nil {
		t.Fatalf("FromJSON lateOld: %v", err)
	}

	afterDel := MergeFieldLWW(MergeFieldLWW(mergedAB, delEnv), lateOldEnv)
	if !afterDel.IsDeleted() {
		t.Fatalf("expected row to remain deleted after late T_old write, got %+v", afterDel)
	}
	if mat, err := afterDel.MaterializeJSON(); err != nil || mat != nil {
		t.Fatalf("expected nil MaterializeJSON on deleted row, got (%q, %v)", mat, err)
	}

	tNew := makeStamp(7000, 0, "us-nyc", 1)
	resurrectEnv, err := FromJSON([]byte(`{"nickname": "phoenix"}`), tNew)
	if err != nil {
		t.Fatalf("FromJSON resurrect: %v", err)
	}
	afterRes := MergeFieldLWW(afterDel, resurrectEnv)
	if afterRes.IsDeleted() {
		t.Fatalf("expected row to be live after T_new > T_del resurrection")
	}
	resJSON, err := afterRes.MaterializeJSON()
	if err != nil {
		t.Fatalf("MaterializeJSON resurrected: %v", err)
	}
	if string(resJSON) != `{"nickname":"phoenix"}` {
		t.Fatalf("resurrected JSON = %s, want {\"nickname\":\"phoenix\"}", resJSON)
	}

	afterRes.DeleteField("temp", makeStamp(7100, 0, "us-nyc", 1))
	pruned, purgeable := afterRes.CompactMetadata(hlc.Timestamp{WallTime: 7200, Logical: 0})
	if purgeable {
		t.Fatalf("live resurrected row must not be purgeable")
	}
	if pruned < 2 {
		t.Fatalf("expected RowDeleteStamp (6000) and field tombstone (7100) to be pruned, got pruned=%d", pruned)
	}
	if !afterRes.RowDeleteStamp.IsZero() {
		t.Fatalf("expected old RowDeleteStamp to be cleared on live row after compaction")
	}
	if _, ok := afterRes.GetField("temp"); ok {
		t.Fatalf("expected old field tombstone temp to be pruned")
	}

	prunedDel, purgeableDel := afterDel.CompactMetadata(hlc.Timestamp{WallTime: 6001, Logical: 0})
	if !purgeableDel || prunedDel == 0 {
		t.Fatalf("expected fully deleted row < safeGlobalHLC to be purgeable (pruned=%d, purgeable=%v)", prunedDel, purgeableDel)
	}

	// Format-agnostic BSON/RowSchema raw bytes survive FieldLWW merge + binary codec round-trip.
	bsonDoc := NewFieldLWW(map[string][]byte{
		"col0": {0x02, 0x04, 0x00, 0x00, 0x00, 'f', 'o', 'o', 0x00},
		"col1": {0x10, 0x2a, 0x00, 0x00, 0x00},
	}, makeStamp(8000, 0, "us-east", 1))
	rowSchemaDoc := NewFieldLWW(map[string][]byte{
		"col2": {0x01, 0xfe, 0xed, 0xfa, 0xce},
	}, makeStamp(8000, 1, "eu-west", 2))
	mergedRaw := MergeFieldLWW(bsonDoc, rowSchemaDoc)
	decRaw, err := DecodeFieldLWW(EncodeFieldLWW(mergedRaw))
	if err != nil {
		t.Fatalf("DecodeFieldLWW raw: %v", err)
	}
	if got, ok := decRaw.Field("col2"); !ok || !bytes.Equal(got, []byte{0x01, 0xfe, 0xed, 0xfa, 0xce}) {
		t.Fatalf("raw binary field col2 did not survive merge/codec: ok=%v got=%x", ok, got)
	}

	// 3. 3-region concurrent +10 / -3 / +5 PN-Counter converges to +12 under duplicate delivery.
	var cUS, cEU, cAP PNCounter
	cUS.Add("us-nyc", 1, 10)
	cEU.Add("eu-fra", 2, -3)
	cAP.Add("ap-tok", 3, 5)

	sum1 := MergePNCounter(MergePNCounter(MergePNCounter(cUS, cEU), cUS), MergePNCounter(cAP, cEU))
	sum2 := MergePNCounter(MergePNCounter(cAP, cUS), MergePNCounter(cEU, cAP))
	if sum1.Value() != 12 || sum2.Value() != 12 {
		t.Fatalf("PN-Counter converged to (%d, %d), want 12", sum1.Value(), sum2.Value())
	}
	if !bytes.Equal(EncodePNCounter(sum1), EncodePNCounter(sum2)) {
		t.Fatalf("PN-Counter encodings differ under duplicate/reordered merges")
	}
	decC, err := DecodePNCounter(EncodePNCounter(sum1))
	if err != nil || decC.Value() != 12 {
		t.Fatalf("DecodePNCounter failed: err=%v val=%d", err, decC.Value())
	}

	// 4. OR-Set: concurrent Add(tag2) + Remove(observed tag1) resolves Add-Wins.
	tag1 := makeStamp(9000, 0, "us-nyc", 1)
	tag2 := makeStamp(9000, 0, "ap-tokyo", 2)
	var baseSet ORSet
	baseSet.Add([]byte("item-a"), tag1)

	replicaA := baseSet.Clone()
	replicaB := baseSet.Clone()

	removeTS := hlc.Timestamp{WallTime: 9005, Logical: 0}
	replicaA.Remove([]byte("item-a"), removeTS)
	if replicaA.Contains([]byte("item-a")) {
		t.Fatalf("replicaA should not contain item-a after Remove")
	}
	replicaB.Add([]byte("item-a"), tag2)

	mergedSetAB := MergeORSet(replicaA, replicaB)
	mergedSetBA := MergeORSet(replicaB, replicaA)
	if !bytes.Equal(EncodeORSet(mergedSetAB), EncodeORSet(mergedSetBA)) {
		t.Fatalf("MergeORSet not commutative")
	}
	if !mergedSetAB.Contains([]byte("item-a")) {
		t.Fatalf("ORSet concurrent Add+Remove must resolve Add-Wins")
	}

	// CompactMetadata MUST NOT prune tag1 at safeGlobalHLC <= removeTS (9005).
	if prunedEarly := mergedSetAB.CompactMetadata(hlc.Timestamp{WallTime: 9001, Logical: 0}); prunedEarly != 0 {
		t.Fatalf("ORSet pruned tombstone with RemovedAt=9005 at safeGlobalHLC=9001: pruned=%d", prunedEarly)
	}
	// Once safeGlobalHLC > max(Tag.Timestamp, RemovedAt), tombstone is safely pruned.
	if prunedTags := mergedSetAB.CompactMetadata(hlc.Timestamp{WallTime: 9006, Logical: 0}); prunedTags != 1 {
		t.Fatalf("expected 1 pruned ORSet tombstone at safeGlobalHLC=9006, got %d", prunedTags)
	}
	if !mergedSetAB.Contains([]byte("item-a")) || len(mergedSetAB.Removed) != 0 {
		t.Fatalf("ORSet state corrupted after CompactMetadata: %+v", mergedSetAB)
	}

	// 5. Dirty/non-canonical inputs, MaterializeMap, Elements, cross-magic decode rejection.
	dirtyA := FieldLWWEnvelope{
		RowDeleteStamp: makeStamp(100, 0, "r1", 1),
		Fields: []FieldEntry{
			{Name: "z", Stamp: makeStamp(200, 0, "r1", 1), Value: []byte(`"v1"`)},
			{Name: "a", Stamp: makeStamp(50, 0, "r1", 1), Value: []byte(`"superseded"`)},
			{Name: "z", Stamp: makeStamp(250, 0, "r2", 2), Deleted: true, Value: []byte("junk")},
		},
	}
	dirtyB := FieldLWWEnvelope{
		Fields: []FieldEntry{
			{Name: "m", Stamp: makeStamp(300, 0, "r3", 3), Value: []byte(`42`)},
			{Name: "m", Stamp: makeStamp(150, 0, "r1", 1), Value: []byte(`1`)},
		},
	}
	var sc MergeScratch
	if err := checkFieldLWWLaws(dirtyA, dirtyB, afterRes, &sc); err != nil {
		t.Fatalf("dirty FieldLWW semilattice law failed: %v", err)
	}
	mMap := mergedAB.MaterializeMap()
	if string(mMap["bio"]) != `"hi from nyc"` || string(mMap["avatar"]) != `"cat.png"` {
		t.Fatalf("unexpected MaterializeMap: %+v", mMap)
	}

	dirtyPC1 := PNCounter{Slots: []PNCounterSlot{
		{RegionID: "us", NodeID: 2, Pos: 5},
		{RegionID: "eu", NodeID: 1, Pos: 0, Neg: 0},
		{RegionID: "us", NodeID: 2, Pos: 9, Neg: 1},
	}}
	dirtyPC2 := PNCounter{Slots: []PNCounterSlot{{RegionID: "ap", NodeID: 1, Pos: 3}}}
	if err := checkPNCounterLaws(dirtyPC1, dirtyPC2, cUS, &sc); err != nil {
		t.Fatalf("dirty PNCounter semilattice law failed: %v", err)
	}

	dirtyOS1 := ORSet{
		Removed: []ORSetTombstone{
			{Tag: tag2, RemovedAt: hlc.Timestamp{WallTime: 9010}},
			{Tag: tag1, RemovedAt: hlc.Timestamp{WallTime: 9005}},
			{Tag: tag2, RemovedAt: hlc.Timestamp{WallTime: 9020}},
		},
		Entries: []ORSetEntry{
			{Element: []byte("b"), Tags: []OriginStamp{tag2, tag1}},
			{Element: []byte("a"), Tags: []OriginStamp{makeStamp(9500, 0, "us", 1), tag1}},
			{Element: []byte("a"), Tags: []OriginStamp{makeStamp(9600, 0, "eu", 2)}},
		},
	}
	if err := checkORSetLaws(dirtyOS1, replicaA, replicaB, &sc); err != nil {
		t.Fatalf("dirty ORSet semilattice law failed: %v", err)
	}
	elems := mergedSetAB.Elements()
	if len(elems) != 1 || string(elems[0]) != "item-a" {
		t.Fatalf("unexpected ORSet.Elements(): %q", elems)
	}
	replicaA.Add([]byte("item-a"), tag1)
	if replicaA.Contains([]byte("item-a")) {
		t.Fatalf("ORSet Add with already-removed tag must not resurrect element")
	}

	if _, err := FromJSON([]byte(`[1,2,3]`), nycStamp); err == nil {
		t.Fatalf("expected FromJSON to reject JSON array")
	}
	if _, err := DecodeFieldLWW(EncodePNCounter(sum1)); err == nil {
		t.Fatalf("expected DecodeFieldLWW to reject PNCounter bytes")
	}
	if _, err := DecodePNCounter(EncodeORSet(mergedSetAB)); err == nil {
		t.Fatalf("expected DecodePNCounter to reject ORSet bytes")
	}
	if _, err := DecodeORSet(EncodeFieldLWW(mergedAB)); err == nil {
		t.Fatalf("expected DecodeORSet to reject FieldLWW bytes")
	}
}

func TestCRDT_MergeScratchAccumulatorFoldNoAliasing(t *testing.T) {
	// Exercise multi-step acc = s.Merge*(acc, delta) with prepended smaller keys,
	// interleaved keys, and growing/shrinking value payloads, plus double-bank overlap fallback.
	var sc MergeScratch

	// 1. FieldLWWEnvelope accumulator fold (reverse key insertion + growing/shrinking values).
	var fieldDeltas []FieldLWWEnvelope
	for i := 40; i >= 0; i-- {
		var d FieldLWWEnvelope
		key := fmt.Sprintf("f_%02d", i)
		val := bytes.Repeat([]byte{byte('a' + (i % 26))}, 1+(i%17)*3)
		d.SetField(key, val, makeStamp(int64(1000+i), 0, "us-nyc", uint64(i%3+1)))
		if i%5 == 0 {
			// Also update an already-inserted higher key with a longer payload.
			d.SetField("f_39", bytes.Repeat([]byte("Z"), 64+i), makeStamp(int64(2000+i), 0, "eu-fra", 2))
		}
		fieldDeltas = append(fieldDeltas, d)
	}
	var accField, refField FieldLWWEnvelope
	for _, d := range fieldDeltas {
		accField = sc.MergeFieldLWW(accField, d)
		refField = MergeFieldLWW(refField, d)
		if !bytes.Equal(EncodeFieldLWW(accField), EncodeFieldLWW(refField)) {
			t.Fatalf("FieldLWW scratch fold diverged from stateless merge")
		}
	}
	// Verify simultaneous double-bank overlap fallback (merging two borrowed results from s).
	b0 := sc.MergeFieldLWW(fieldDeltas[0], fieldDeltas[1])
	b1 := sc.MergeFieldLWW(fieldDeltas[2], fieldDeltas[3])
	bBoth := sc.MergeFieldLWW(b0, b1)
	refBoth := MergeFieldLWW(MergeFieldLWW(fieldDeltas[0], fieldDeltas[1]), MergeFieldLWW(fieldDeltas[2], fieldDeltas[3]))
	if !bytes.Equal(EncodeFieldLWW(bBoth), EncodeFieldLWW(refBoth)) {
		t.Fatalf("FieldLWW double-bank overlap fallback diverged")
	}

	// 2. PNCounter accumulator fold (reverse origin insertion + updates).
	var pcDeltas []PNCounter
	for i := 30; i >= 0; i-- {
		var d PNCounter
		d.Add(fmt.Sprintf("reg_%02d", i), uint64(i%4+1), int64(i+1))
		d.Add("reg_29", 2, -int64(i+1))
		pcDeltas = append(pcDeltas, d)
	}
	var accPC, refPC PNCounter
	for _, d := range pcDeltas {
		accPC = sc.MergePNCounter(accPC, d)
		refPC = MergePNCounter(refPC, d)
		if !bytes.Equal(EncodePNCounter(accPC), EncodePNCounter(refPC)) {
			t.Fatalf("PNCounter scratch fold diverged from stateless merge")
		}
	}
	p0 := sc.MergePNCounter(pcDeltas[0], pcDeltas[1])
	p1 := sc.MergePNCounter(pcDeltas[2], pcDeltas[3])
	pBoth := sc.MergePNCounter(p0, p1)
	refPBoth := MergePNCounter(MergePNCounter(pcDeltas[0], pcDeltas[1]), MergePNCounter(pcDeltas[2], pcDeltas[3]))
	if !bytes.Equal(EncodePNCounter(pBoth), EncodePNCounter(refPBoth)) {
		t.Fatalf("PNCounter double-bank overlap fallback diverged")
	}

	// 3. ORSet accumulator fold (reverse element insertion + removals + multi-tag entries).
	var osDeltas []ORSet
	for i := 30; i >= 0; i-- {
		var d ORSet
		elem := []byte(fmt.Sprintf("elem_%02d_%s", i, bytes.Repeat([]byte("x"), i%11)))
		tag := makeStamp(int64(5000+i), uint32(i), "us-nyc", uint64(i%3+1))
		d.Add(elem, tag)
		if i%4 == 0 {
			d.Remove(elem, hlc.Timestamp{WallTime: int64(6000 + i)})
			d.Add([]byte("elem_29_xxxxxxx"), makeStamp(int64(7000+i), 0, "ap-tok", 2))
		}
		osDeltas = append(osDeltas, d)
	}
	var accOS, refOS ORSet
	for _, d := range osDeltas {
		accOS = sc.MergeORSet(accOS, d)
		refOS = MergeORSet(refOS, d)
		if !bytes.Equal(EncodeORSet(accOS), EncodeORSet(refOS)) {
			t.Fatalf("ORSet scratch fold diverged from stateless merge")
		}
	}
	o0 := sc.MergeORSet(osDeltas[0], osDeltas[1])
	o1 := sc.MergeORSet(osDeltas[2], osDeltas[3])
	oBoth := sc.MergeORSet(o0, o1)
	refOBoth := MergeORSet(MergeORSet(osDeltas[0], osDeltas[1]), MergeORSet(osDeltas[2], osDeltas[3]))
	if !bytes.Equal(EncodeORSet(oBoth), EncodeORSet(refOBoth)) {
		t.Fatalf("ORSet double-bank overlap fallback diverged")
	}
}

func TestCRDT_AsyncCompactionConvergence(t *testing.T) {
	safeHLC := hlc.Timestamp{WallTime: 500, Logical: 0}

	// 1. ORSet: Long-lived element added at T_add=100 (< safeHLC=500), removed at T_remove=600 (>= safeHLC).
	//    Compacting at 500 MUST NOT prune the tombstone, so merging stale live state never resurrects it.
	oldTag := makeStamp(100, 0, "us-nyc", 1)
	var repA, repB ORSet
	repA.Add([]byte("long-lived"), oldTag)
	repB.Add([]byte("long-lived"), oldTag)

	repA.Remove([]byte("long-lived"), hlc.Timestamp{WallTime: 600, Logical: 0})
	if pruned := repA.CompactMetadata(safeHLC); pruned != 0 {
		t.Fatalf("ORSet prematurely pruned live delete tombstone (RemovedAt=600 >= safe=500): pruned=%d", pruned)
	}
	// Stale repB still has live element added at 100 and gossips with repA.
	repA = MergeORSet(repA, repB)
	if repA.Contains([]byte("long-lived")) {
		t.Fatalf("ORSet zombie resurrection of long-lived element removed at 600!")
	}
	repB = MergeORSet(repB, repA)
	if !bytes.Equal(EncodeORSet(repA), EncodeORSet(repB)) {
		t.Fatalf("ORSet replicas diverged after gossip")
	}
	// Once safeGlobalHLC advances past 600, both prune identically.
	if repA.CompactMetadata(hlc.Timestamp{WallTime: 601}) != 1 || repB.CompactMetadata(hlc.Timestamp{WallTime: 601}) != 1 {
		t.Fatalf("expected both replicas to prune tombstone once safeGlobalHLC > 600")
	}
	if !bytes.Equal(EncodeORSet(repA), EncodeORSet(repB)) {
		t.Fatalf("ORSet replicas diverged after safe compaction")
	}

	// 2. FieldLWWEnvelope: Async compaction before vs after SetField(>=safe) + DeleteField(>=safe).
	var fA, fB FieldLWWEnvelope
	fA.DeleteRow(makeStamp(100, 0, "eu-fra", 1))
	fB = fA.Clone()

	// Replica A compacts at safeHLC=500 FIRST (row becomes purgeable zero envelope).
	_, purgeA := fA.CompactMetadata(safeHLC)
	if !purgeA || !fA.IsDeleted() {
		t.Fatalf("expected deleted row < safeHLC to be purgeable and deleted on repA")
	}
	// Both replicas now receive SetField("x", 600) and DeleteField("x", 650).
	var deltaSet, deltaDel FieldLWWEnvelope
	deltaSet.SetField("x", []byte(`"v"`), makeStamp(600, 0, "us-nyc", 2))
	deltaDel.DeleteField("x", makeStamp(650, 0, "us-nyc", 2))

	fA = MergeFieldLWW(MergeFieldLWW(fA, deltaSet), deltaDel)
	fB = MergeFieldLWW(MergeFieldLWW(fB, deltaSet), deltaDel)
	if fA.IsDeleted() || fB.IsDeleted() {
		t.Fatalf("expected resurrected empty-field row to remain live on both replicas: fA=%v fB=%v", fA.IsDeleted(), fB.IsDeleted())
	}
	jA, errA := fA.MaterializeJSON()
	jB, errB := fB.MaterializeJSON()
	if errA != nil || errB != nil || string(jA) != "{}" || string(jB) != "{}" {
		t.Fatalf("expected live empty JSON {} on both replicas, got (%q,%v) (%q,%v)", jA, errA, jB, errB)
	}
	// Now Replica B compacts at safeHLC=500 later -> MUST match Replica A bit-for-bit!
	fB.CompactMetadata(safeHLC)
	if !bytes.Equal(EncodeFieldLWW(fA), EncodeFieldLWW(fB)) {
		t.Fatalf("FieldLWW async compaction diverged: %+v != %+v", fA, fB)
	}

	// 3. FieldLWWEnvelope: DeleteField alone on a purged/deleted row MUST NOT resurrect {}.
	var gA, gB FieldLWWEnvelope
	gA.DeleteRow(makeStamp(100, 0, "eu-fra", 1))
	gB = gA.Clone()
	gA.CompactMetadata(safeHLC) // gA compacted early -> zero envelope
	gA = MergeFieldLWW(gA, deltaDel)
	gB = MergeFieldLWW(gB, deltaDel)
	if !gA.IsDeleted() || !gB.IsDeleted() {
		t.Fatalf("DeleteField alone must never resurrect a deleted row: gA.IsDeleted=%v gB.IsDeleted=%v", gA.IsDeleted(), gB.IsDeleted())
	}
	gB.CompactMetadata(safeHLC)
	if !bytes.Equal(EncodeFieldLWW(gA), EncodeFieldLWW(gB)) {
		t.Fatalf("FieldLWW DeleteField-only async compaction diverged: %+v != %+v", gA, gB)
	}

	// Empty JSON object {} with stamp > RowDeleteStamp resurrects cleanly.
	emptyLive, err := FromJSON([]byte(`{}`), makeStamp(700, 0, "us-nyc", 1))
	if err != nil {
		t.Fatalf("FromJSON {}: %v", err)
	}
	resEmpty := MergeFieldLWW(gB, emptyLive)
	if resEmpty.IsDeleted() {
		t.Fatalf("FromJSON({}, 700) must resurrect row deleted at 100")
	}
	if mat, err := resEmpty.MaterializeJSON(); err != nil || string(mat) != "{}" {
		t.Fatalf("expected {}, got (%q, %v)", mat, err)
	}

	// 4. Randomized 500-trial async compaction convergence for FieldLWW + ORSet.
	rng := rand.New(rand.NewPCG(136, 2026))
	regions := []string{"us-nyc", "eu-fra", "ap-tok"}
	fields := []string{"a", "b", "c", "d"}
	elems := [][]byte{[]byte("e1"), []byte("e2"), []byte("e3")}
	for trial := 0; trial < 500; trial++ {
		var preF FieldLWWEnvelope
		var preOS ORSet
		// Phase 1: mutations strictly < safeHLC (100..490).
		for k := 0; k < 5; k++ {
			st := makeStamp(int64(100+rng.IntN(390)), uint32(k), regions[rng.IntN(3)], uint64(k%3+1))
			switch rng.IntN(3) {
			case 0:
				preF.SetField(fields[rng.IntN(4)], []byte(`"old"`), st)
			case 1:
				preF.DeleteField(fields[rng.IntN(4)], st)
			case 2:
				preF.DeleteRow(st)
			}
			el := elems[rng.IntN(3)]
			if rng.IntN(3) == 0 {
				preOS.Remove(el, hlc.Timestamp{WallTime: int64(100 + rng.IntN(390))})
			} else {
				preOS.Add(el, st)
			}
		}

		// Fork into Replica A (compacts at safeHLC=500 NOW) and Replica B (compacts LATER).
		rAF, rBF := preF.Clone(), preF.Clone()
		rAO, rBO := preOS.Clone(), preOS.Clone()
		rAF.CompactMetadata(safeHLC)
		rAO.CompactMetadata(safeHLC)

		// Phase 2: mutations >= safeHLC (500..900) applied to both replicas.
		for k := 0; k < 5; k++ {
			st := makeStamp(int64(500+rng.IntN(400)), uint32(k), regions[rng.IntN(3)], uint64(k%3+1))
			var df FieldLWWEnvelope
			switch rng.IntN(3) {
			case 0:
				df.SetField(fields[rng.IntN(4)], []byte(`"new"`), st)
			case 1:
				df.DeleteField(fields[rng.IntN(4)], st)
			case 2:
				df.DeleteRow(st)
			}
			rAF = MergeFieldLWW(rAF, df)
			rBF = MergeFieldLWW(rBF, df)

			el := elems[rng.IntN(3)]
			if rng.IntN(2) == 0 {
				var dOS ORSet
				dOS.Add(el, st)
				rAO = MergeORSet(rAO, dOS)
				rBO = MergeORSet(rBO, dOS)
			} else {
				remTS := hlc.Timestamp{WallTime: int64(500 + rng.IntN(400))}
				var dRem ORSet
				for _, ent := range rBO.Entries {
					if bytes.Equal(ent.Element, el) {
						for _, tag := range ent.Tags {
							dRem.Removed = append(dRem.Removed, ORSetTombstone{Tag: tag, RemovedAt: remTS})
						}
					}
				}
				rAO = MergeORSet(rAO, dRem)
				rBO = MergeORSet(rBO, dRem)
			}
		}

		// Replica B now compacts at safeHLC=500; both MUST agree bit-for-bit!
		rBF.CompactMetadata(safeHLC)
		rBO.CompactMetadata(safeHLC)
		if rAF.IsDeleted() != rBF.IsDeleted() || !bytes.Equal(EncodeFieldLWW(rAF), EncodeFieldLWW(rBF)) {
			t.Fatalf("trial %d: FieldLWW async compaction diverged: A=%+v B=%+v", trial, rAF, rBF)
		}
		if !bytes.Equal(EncodeORSet(rAO), EncodeORSet(rBO)) {
			t.Fatalf("trial %d: ORSet async compaction diverged: A=%+v B=%+v", trial, rAO, rBO)
		}
	}
}

func TestCRDT_ZeroAndNegativeStampAssociativity_DirtyIsDeleted_PNCounterSaturation(t *testing.T) {
	// 1. OriginStamp{} (bottom) < negative WallTime < positive WallTime across all CRDT types.
	zero := OriginStamp{}
	negOld := makeStamp(-500, 0, "us-east", 1)
	negNew := makeStamp(-10, 0, "eu-west", 2)
	pos := makeStamp(100, 0, "ap-tok", 3)

	if zero.Compare(negOld) >= 0 || negOld.Compare(zero) <= 0 {
		t.Fatalf("zero OriginStamp must be strictly less than negative WallTime stamp")
	}
	if negOld.Compare(negNew) >= 0 || negNew.Compare(pos) >= 0 {
		t.Fatalf("negative/positive OriginStamp total order violated")
	}

	var sc MergeScratch
	wStates := []WholeRowLWW{
		{Stamp: zero, Payload: []byte("z")},
		{Stamp: negOld, Deleted: true},
		{Stamp: negNew, Payload: []byte("neg")},
		{Stamp: pos, Payload: []byte("pos")},
	}
	for _, a := range wStates {
		for _, b := range wStates {
			for _, c := range wStates {
				if err := checkWholeRowLaws(a, b, c); err != nil {
					t.Fatalf("WholeRowLWW negative/zero law failed: %v", err)
				}
			}
		}
	}

	fStates := []FieldLWWEnvelope{
		{RowDeleteStamp: zero, Fields: []FieldEntry{{Name: "k", Stamp: negOld, Value: []byte(`1`)}}},
		{RowDeleteStamp: negOld, Fields: []FieldEntry{{Name: "k", Stamp: zero, Value: []byte(`0`)}}},
		{RowDeleteStamp: negNew},
		{RowAliveStamp: pos, Fields: []FieldEntry{{Name: "k", Stamp: pos, Value: []byte(`2`)}}},
	}
	for _, a := range fStates {
		for _, b := range fStates {
			for _, c := range fStates {
				if err := checkFieldLWWLaws(a, b, c, &sc); err != nil {
					t.Fatalf("FieldLWW negative/zero law failed: %v (a=%+v b=%+v c=%+v)", err, a, b, c)
				}
			}
		}
	}

	oStates := []ORSet{
		{Entries: []ORSetEntry{{Element: []byte("x"), Tags: []OriginStamp{zero, negOld}}}},
		{Removed: []ORSetTombstone{{Tag: negOld, RemovedAt: hlc.Timestamp{WallTime: -5}}}},
		{Entries: []ORSetEntry{{Element: []byte("x"), Tags: []OriginStamp{negNew, pos}}}},
	}
	for _, a := range oStates {
		for _, b := range oStates {
			for _, c := range oStates {
				if err := checkORSetLaws(a, b, c, &sc); err != nil {
					t.Fatalf("ORSet negative/zero law failed: %v", err)
				}
			}
		}
	}

	// 2. Dirty IsDeleted() canonicalization: superseded live field + missing RowAliveStamp.
	dirtyLive := FieldLWWEnvelope{
		RowDeleteStamp: makeStamp(100, 0, "r1", 1),
		Fields: []FieldEntry{
			{Name: "b", Stamp: makeStamp(200, 0, "r1", 1), Value: []byte(`"live"`)},
			{Name: "a", Stamp: makeStamp(50, 0, "r1", 1), Value: []byte(`"old"`)},
		},
	}
	if dirtyLive.IsDeleted() {
		t.Fatalf("dirtyLive with field@200 > RowDeleteStamp@100 must NOT report deleted")
	}
	dirtyDead := FieldLWWEnvelope{
		RowAliveStamp:  makeStamp(50, 0, "r1", 1),
		RowDeleteStamp: makeStamp(100, 0, "r1", 1),
		Fields: []FieldEntry{
			{Name: "a", Stamp: makeStamp(80, 0, "r1", 1), Value: []byte(`"superseded"`)},
		},
	}
	if !dirtyDead.IsDeleted() {
		t.Fatalf("dirtyDead with only fields <= RowDeleteStamp must report deleted")
	}

	// 3. PNCounter saturating uint64 addition on repeated MinInt64 / MaxInt64 deltas.
	var satC PNCounter
	satC.Add("us-east", 1, math.MinInt64)
	if len(satC.Slots) != 1 || satC.Slots[0].Neg != (uint64(1)<<63) {
		t.Fatalf("unexpected first MinInt64 Neg: %+v", satC.Slots)
	}
	satC.Add("us-east", 1, math.MinInt64)
	if len(satC.Slots) != 1 || satC.Slots[0].Neg != math.MaxUint64 {
		t.Fatalf("expected saturating Neg == MaxUint64 on second MinInt64, got %+v", satC.Slots)
	}
	satC.Add("us-east", 1, math.MaxInt64)
	satC.Add("us-east", 1, math.MaxInt64)
	satC.Add("us-east", 1, math.MaxInt64)
	if satC.Slots[0].Pos != math.MaxUint64 {
		t.Fatalf("expected saturating Pos == MaxUint64 on repeated MaxInt64, got %+v", satC.Slots)
	}
}

func TestDST_CRDTSemilatticeLaws_10000Permutations(t *testing.T) {
	// 100 DST seeds * 100 randomized mutation DAGs per seed = 10,000 permutations
	// delivered in independent random orders with duplicates across 5 simulated replicas.
	opts := dsttest.Options{
		Seeds: 100,
	}
	const (
		dagsPerSeed = 100
		numReplicas = 5
	)

	regions := []string{"us-nyc", "us-sfo", "eu-fra", "ap-tok", "sa-gru"}
	fieldNames := []string{"avatar", "bio", "email", "flags", "nick", "score", "tier"}
	setElems := [][]byte{[]byte("alpha"), []byte("beta"), []byte("gamma"), []byte("delta"), []byte("eps")}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		markWholeRowTie := h.Sometimes("whole_row_exact_stamp_tie")
		markFieldResurrect := h.Sometimes("field_lww_resurrect_after_delete")
		markORSetAddWins := h.Sometimes("orset_concurrent_add_wins")
		markCompacted := h.Sometimes("metadata_compacted")

		h.Host("crdt-mesh", func(w *dst.World) {
			rng := w.Rand()
			var scratch MergeScratch

			for dag := 0; dag < dagsPerSeed; dag++ {
				wholeDeltas := make([]WholeRowLWW, 0, 10)
				fieldDeltas := make([]FieldLWWEnvelope, 0, 10)
				counterDeltas := make([]PNCounter, 0, 10)
				orSetDeltas := make([]ORSet, 0, 10)

				var sharedORBase ORSet
				baseWall := int64(10_000 + rng.IntN(500))
				for k := 0; k < 2; k++ {
					elem := setElems[rng.IntN(len(setElems))]
					tag := makeStamp(baseWall+int64(k), uint32(k), regions[k], uint64(k+1))
					sharedORBase.Add(elem, tag)
				}

				deltaCount := 6 + rng.IntN(6)
				var baseCounter PNCounter
				for i := 0; i < deltaCount; i++ {
					reg := regions[rng.IntN(len(regions))]
					node := uint64(1 + rng.IntN(3))
					wall := baseWall + int64(rng.IntN(8))
					logical := uint32(rng.IntN(3))
					st := makeStamp(wall, logical, reg, node)

					var wr WholeRowLWW
					wr.Stamp = st
					if rng.IntN(4) == 0 {
						wr.Deleted = true
					} else {
						wr.Payload = []byte{byte('a' + rng.IntN(26)), byte('0' + rng.IntN(10))}
					}
					if i > 0 && rng.IntN(6) == 0 {
						wr.Stamp = wholeDeltas[i-1].Stamp
						markWholeRowTie()
					}
					wholeDeltas = append(wholeDeltas, wr)

					var fl FieldLWWEnvelope
					if i > 0 && rng.IntN(3) == 0 {
						fl = fieldDeltas[rng.IntN(len(fieldDeltas))].Clone()
					}
					switch rng.IntN(4) {
					case 0:
						fl.DeleteRow(st)
					case 1:
						fl.DeleteField(fieldNames[rng.IntN(len(fieldNames))], st)
					default:
						nFields := 1 + rng.IntN(3)
						for f := 0; f < nFields; f++ {
							fn := fieldNames[rng.IntN(len(fieldNames))]
							val := []byte{'"', byte('a' + rng.IntN(26)), byte('0' + rng.IntN(10)), '"'}
							fl.SetField(fn, val, st)
						}
					}
					fieldDeltas = append(fieldDeltas, fl)

					var pc PNCounter
					if rng.IntN(2) == 0 {
						pc = baseCounter.Clone()
					}
					pc.Add(reg, node, int64(rng.IntN(21)-10))
					baseCounter = MergePNCounter(baseCounter, pc)
					counterDeltas = append(counterDeltas, pc)

					var os ORSet
					if i == 0 || rng.IntN(2) == 0 {
						os = sharedORBase.Clone()
					} else {
						os = orSetDeltas[rng.IntN(len(orSetDeltas))].Clone()
					}
					elem := setElems[rng.IntN(len(setElems))]
					if rng.IntN(3) == 0 {
						os.Remove(elem, hlc.Timestamp{WallTime: wall + int64(i+1), Logical: uint32(i)})
					} else {
						addTag := makeStamp(wall+int64(i+1), uint32(i), reg, node)
						os.Add(elem, addTag)
					}
					orSetDeltas = append(orSetDeltas, os)
				}

				if err := checkWholeRowLaws(wholeDeltas[0], wholeDeltas[1], wholeDeltas[2]); err != nil {
					h.Failf("dag %d WholeRowLWW law failed: %v", dag, err)
					return
				}
				if err := checkFieldLWWLaws(fieldDeltas[0], fieldDeltas[1], fieldDeltas[2], &scratch); err != nil {
					h.Failf("dag %d FieldLWW law failed: %v", dag, err)
					return
				}
				if err := checkPNCounterLaws(counterDeltas[0], counterDeltas[1], counterDeltas[2], &scratch); err != nil {
					h.Failf("dag %d PNCounter law failed: %v", dag, err)
					return
				}
				if err := checkORSetLaws(orSetDeltas[0], orSetDeltas[1], orSetDeltas[2], &scratch); err != nil {
					h.Failf("dag %d ORSet law failed: %v", dag, err)
					return
				}

				var wrReps [numReplicas]WholeRowLWW
				var flReps [numReplicas]FieldLWWEnvelope
				var pcReps [numReplicas]PNCounter
				var osReps [numReplicas]ORSet

				for rep := 0; rep < numReplicas; rep++ {
					order := permWithDuplicates(rng, deltaCount)
					for step, idx := range order {
						if step == 0 {
							wrReps[rep] = wholeDeltas[idx]
							flReps[rep] = fieldDeltas[idx].Clone()
							pcReps[rep] = counterDeltas[idx].Clone()
							osReps[rep] = orSetDeltas[idx].Clone()
						} else {
							wrReps[rep] = MergeWholeRow(wrReps[rep], wholeDeltas[idx])
							flReps[rep] = MergeFieldLWW(flReps[rep], fieldDeltas[idx])
							pcReps[rep] = MergePNCounter(pcReps[rep], counterDeltas[idx])
							osReps[rep] = MergeORSet(osReps[rep], orSetDeltas[idx])
						}
					}
				}

				refWR := EncodeWholeRow(wrReps[0])
				refFL := EncodeFieldLWW(flReps[0])
				refPC := EncodePNCounter(pcReps[0])
				refOS := EncodeORSet(osReps[0])

				for rep := 1; rep < numReplicas; rep++ {
					if got := EncodeWholeRow(wrReps[rep]); !bytes.Equal(refWR, got) {
						h.Failf("dag %d WholeRowLWW replica %d diverged: %x != %x", dag, rep, refWR, got)
						return
					}
					if got := EncodeFieldLWW(flReps[rep]); !bytes.Equal(refFL, got) {
						h.Failf("dag %d FieldLWW replica %d diverged: %x != %x", dag, rep, refFL, got)
						return
					}
					if got := EncodePNCounter(pcReps[rep]); !bytes.Equal(refPC, got) {
						h.Failf("dag %d PNCounter replica %d diverged: %x != %x", dag, rep, refPC, got)
						return
					}
					if got := EncodeORSet(osReps[rep]); !bytes.Equal(refOS, got) {
						h.Failf("dag %d ORSet replica %d diverged: %x != %x", dag, rep, refOS, got)
						return
					}
				}

				if !flReps[0].RowDeleteStamp.IsZero() && !flReps[0].IsDeleted() {
					markFieldResurrect()
				}
				if len(osReps[0].Removed) > 0 && len(osReps[0].Entries) > 0 {
					markORSetAddWins()
				}

				if dag%10 == 0 {
					safeHLC := hlc.Timestamp{WallTime: baseWall + 4, Logical: 0}
					for rep := 0; rep < numReplicas; rep++ {
						flReps[rep].CompactMetadata(safeHLC)
						osReps[rep].CompactMetadata(safeHLC)
					}
					cFL := EncodeFieldLWW(flReps[0])
					cOS := EncodeORSet(osReps[0])
					for rep := 1; rep < numReplicas; rep++ {
						if !bytes.Equal(cFL, EncodeFieldLWW(flReps[rep])) {
							h.Failf("dag %d FieldLWW diverged after CompactMetadata", dag)
							return
						}
						if !bytes.Equal(cOS, EncodeORSet(osReps[rep])) {
							h.Failf("dag %d ORSet diverged after CompactMetadata", dag)
							return
						}
					}
					markCompacted()
				}
			}
		})
	})
}

func permWithDuplicates(rng dst.Rand, n int) []int {
	order := make([]int, 0, n+4)
	for i := 0; i < n; i++ {
		order = append(order, i)
	}
	extra := rng.IntN(4)
	for i := 0; i < extra; i++ {
		order = append(order, rng.IntN(n))
	}
	rng.Shuffle(len(order), func(i, j int) {
		order[i], order[j] = order[j], order[i]
	})
	return order
}

func checkWholeRowLaws(a, b, c WholeRowLWW) error {
	if !bytes.Equal(EncodeWholeRow(MergeWholeRow(a, b)), EncodeWholeRow(MergeWholeRow(b, a))) {
		return errLaw("commutativity")
	}
	lhs := EncodeWholeRow(MergeWholeRow(a, MergeWholeRow(b, c)))
	rhs := EncodeWholeRow(MergeWholeRow(MergeWholeRow(a, b), c))
	if !bytes.Equal(lhs, rhs) {
		return errLaw("associativity")
	}
	if !bytes.Equal(EncodeWholeRow(MergeWholeRow(a, a)), EncodeWholeRow(a)) {
		return errLaw("idempotence")
	}
	return nil
}

func checkFieldLWWLaws(a, b, c FieldLWWEnvelope, scratch *MergeScratch) error {
	ab := EncodeFieldLWW(MergeFieldLWW(a, b))
	ba := EncodeFieldLWW(MergeFieldLWW(b, a))
	if !bytes.Equal(ab, ba) {
		return errLaw("commutativity")
	}
	if !bytes.Equal(ab, EncodeFieldLWW(scratch.MergeFieldLWW(a, b))) {
		return errLaw("scratch mismatch")
	}
	lhs := EncodeFieldLWW(MergeFieldLWW(a, MergeFieldLWW(b, c)))
	rhs := EncodeFieldLWW(MergeFieldLWW(MergeFieldLWW(a, b), c))
	if !bytes.Equal(lhs, rhs) {
		return errLaw("associativity")
	}
	if !bytes.Equal(EncodeFieldLWW(MergeFieldLWW(a, a)), EncodeFieldLWW(a)) {
		return errLaw("idempotence")
	}
	return nil
}

func checkPNCounterLaws(a, b, c PNCounter, scratch *MergeScratch) error {
	ab := EncodePNCounter(MergePNCounter(a, b))
	ba := EncodePNCounter(MergePNCounter(b, a))
	if !bytes.Equal(ab, ba) {
		return errLaw("commutativity")
	}
	if !bytes.Equal(ab, EncodePNCounter(scratch.MergePNCounter(a, b))) {
		return errLaw("scratch mismatch")
	}
	lhs := EncodePNCounter(MergePNCounter(a, MergePNCounter(b, c)))
	rhs := EncodePNCounter(MergePNCounter(MergePNCounter(a, b), c))
	if !bytes.Equal(lhs, rhs) {
		return errLaw("associativity")
	}
	if !bytes.Equal(EncodePNCounter(MergePNCounter(a, a)), EncodePNCounter(a)) {
		return errLaw("idempotence")
	}
	return nil
}

func checkORSetLaws(a, b, c ORSet, scratch *MergeScratch) error {
	ab := EncodeORSet(MergeORSet(a, b))
	ba := EncodeORSet(MergeORSet(b, a))
	if !bytes.Equal(ab, ba) {
		return errLaw("commutativity")
	}
	if !bytes.Equal(ab, EncodeORSet(scratch.MergeORSet(a, b))) {
		return errLaw("scratch mismatch")
	}
	lhs := EncodeORSet(MergeORSet(a, MergeORSet(b, c)))
	rhs := EncodeORSet(MergeORSet(MergeORSet(a, b), c))
	if !bytes.Equal(lhs, rhs) {
		return errLaw("associativity")
	}
	if !bytes.Equal(EncodeORSet(MergeORSet(a, a)), EncodeORSet(a)) {
		return errLaw("idempotence")
	}
	return nil
}

type lawError string

func (e lawError) Error() string { return string(e) }
func errLaw(msg string) error    { return lawError(msg) }

func makeBenchFieldEnvelopes(format string) (FieldLWWEnvelope, FieldLWWEnvelope) {
	colNames := [16]string{
		"col_00", "col_01", "col_02", "col_03",
		"col_04", "col_05", "col_06", "col_07",
		"col_08", "col_09", "col_10", "col_11",
		"col_12", "col_13", "col_14", "col_15",
	}
	makeVal := func(i int, rev byte) []byte {
		switch format {
		case "JSON":
			return []byte{'"', 'v', 'a', 'l', '_', byte('a' + i), '_', rev, '"'}
		case "BSON":
			var b [12]byte
			b[0] = 0x12
			binary.LittleEndian.PutUint64(b[1:9], uint64(i)*1000+uint64(rev))
			b[9] = rev
			return b[:]
		default:
			var b [16]byte
			binary.BigEndian.PutUint64(b[0:8], uint64(i))
			binary.BigEndian.PutUint64(b[8:16], uint64(rev))
			return b[:]
		}
	}

	var a, b FieldLWWEnvelope
	a.Fields = make([]FieldEntry, 16)
	b.Fields = make([]FieldEntry, 16)
	for i := 0; i < 16; i++ {
		wallA := int64(100_000 + i*10)
		wallB := int64(100_000 + i*10)
		if i%2 == 0 {
			wallA += 5
		} else {
			wallB += 5
		}
		stA := makeStamp(wallA, 0, "us-nyc", 1)
		stB := makeStamp(wallB, 0, "ap-tok", 2)
		a.Fields[i] = FieldEntry{Name: colNames[i], Stamp: stA, Value: makeVal(i, 'A')}
		b.Fields[i] = FieldEntry{Name: colNames[i], Stamp: stB, Value: makeVal(i, 'B')}
		a.RowAliveStamp = maxStamp(a.RowAliveStamp, stA)
		b.RowAliveStamp = maxStamp(b.RowAliveStamp, stB)
	}
	return a, b
}

func BenchmarkMerge_FieldLevelLWW16Cols(b *testing.B) {
	for _, format := range []string{"JSON", "BSON", "RowSchema"} {
		envA, envB := makeBenchFieldEnvelopes(format)
		b.Run(format+"/Scratch", func(b *testing.B) {
			var scratch MergeScratch
			// Warm both double-buffered scratch banks outside the measured loop.
			_ = scratch.MergeFieldLWW(envA, envB)
			_ = scratch.MergeFieldLWW(envA, envB)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out := scratch.MergeFieldLWW(envA, envB)
				if len(out.Fields) != 16 {
					b.Fatalf("unexpected field count %d", len(out.Fields))
				}
			}
		})
		b.Run(format+"/Stateless", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out := MergeFieldLWW(envA, envB)
				if len(out.Fields) != 16 {
					b.Fatalf("unexpected field count %d", len(out.Fields))
				}
			}
		})
	}
}

func BenchmarkMerge_PNCounterORSet(b *testing.B) {
	var pcA, pcB PNCounter
	regions := []string{"ap-tok", "eu-fra", "sa-gru", "us-nyc", "us-sfo"}
	for i, reg := range regions {
		pcA.Add(reg, uint64(i+1), int64(100+i))
		pcB.Add(reg, uint64(i+1), int64(50+i*2))
		pcB.Add(reg, uint64(i+1), -int64(10+i))
	}

	var osA, osB ORSet
	for i := 0; i < 8; i++ {
		elem := []byte{'k', 'e', 'y', '_', byte('0' + i)}
		t1 := makeStamp(50_000+int64(i), 0, "us-nyc", 1)
		t2 := makeStamp(50_000+int64(i), 1, "ap-tok", 2)
		osA.Add(elem, t1)
		osB.Add(elem, t1)
		if i%3 == 0 {
			osA.Remove(elem, hlc.Timestamp{WallTime: 51_000 + int64(i)})
		}
		if i%2 == 0 {
			osB.Add(elem, t2)
		}
	}

	b.Run("PNCounter/Scratch", func(b *testing.B) {
		var scratch MergeScratch
		_ = scratch.MergePNCounter(pcA, pcB)
		_ = scratch.MergePNCounter(pcA, pcB)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := scratch.MergePNCounter(pcA, pcB)
			if len(out.Slots) != 5 {
				b.Fatalf("unexpected slots %d", len(out.Slots))
			}
		}
	})
	b.Run("PNCounter/Stateless", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := MergePNCounter(pcA, pcB)
			if len(out.Slots) != 5 {
				b.Fatalf("unexpected slots %d", len(out.Slots))
			}
		}
	})
	b.Run("ORSet/Scratch", func(b *testing.B) {
		var scratch MergeScratch
		_ = scratch.MergeORSet(osA, osB)
		_ = scratch.MergeORSet(osA, osB)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := scratch.MergeORSet(osA, osB)
			if len(out.Entries) == 0 {
				b.Fatalf("unexpected empty ORSet")
			}
		}
	})
	b.Run("ORSet/Stateless", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := MergeORSet(osA, osB)
			if len(out.Entries) == 0 {
				b.Fatalf("unexpected empty ORSet")
			}
		}
	})
}
