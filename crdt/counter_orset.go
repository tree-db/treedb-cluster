package crdt

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"

	"github.com/tree-db/treedb-distributed/hlc"
)

// PNCounterSlot stores per-origin monotonic positive and negative accumulators.
type PNCounterSlot struct {
	RegionID string
	NodeID   uint64
	Pos      uint64
	Neg      uint64
}

// PNCounter is a state-based Positive-Negative Counter CRDT.
type PNCounter struct {
	Slots []PNCounterSlot
}

func cmpSlot(a, b PNCounterSlot) int {
	switch {
	case a.RegionID < b.RegionID:
		return -1
	case a.RegionID > b.RegionID:
		return 1
	case a.NodeID < b.NodeID:
		return -1
	case a.NodeID > b.NodeID:
		return 1
	default:
		return 0
	}
}

func addSatUint64(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

// Add increments (delta > 0) or decrements (delta < 0) the accumulator owned by
// (regionID, nodeID), using saturating uint64 addition to preserve monotonicity.
func (c *PNCounter) Add(regionID string, nodeID uint64, delta int64) {
	if delta == 0 {
		return
	}
	*c = ensureCanonicalPNCounter(*c)
	var addPos, addNeg uint64
	if delta > 0 {
		addPos = uint64(delta)
	} else {
		addNeg = uint64(-(delta + 1)) + 1 // overflow-safe for math.MinInt64
	}
	key := PNCounterSlot{RegionID: regionID, NodeID: nodeID, Pos: addPos, Neg: addNeg}
	if idx, ok := slices.BinarySearchFunc(c.Slots, key, cmpSlot); ok {
		c.Slots[idx].Pos = addSatUint64(c.Slots[idx].Pos, addPos)
		c.Slots[idx].Neg = addSatUint64(c.Slots[idx].Neg, addNeg)
	} else {
		c.Slots = slices.Insert(c.Slots, idx, key)
	}
}

// Value returns the counter's net signed value sum(Pos) - sum(Neg).
func (c PNCounter) Value() int64 {
	c = ensureCanonicalPNCounter(c)
	var pos, neg uint64
	for i := range c.Slots {
		pos += c.Slots[i].Pos
		neg += c.Slots[i].Neg
	}
	return int64(pos - neg)
}

// Clone returns a deep copy of c in canonical form.
func (c PNCounter) Clone() PNCounter {
	return PNCounter{Slots: slices.Clone(ensureCanonicalPNCounter(c).Slots)}
}

func ensureCanonicalPNCounter(c PNCounter) PNCounter {
	for i := range c.Slots {
		if (c.Slots[i].Pos == 0 && c.Slots[i].Neg == 0) || (i > 0 && cmpSlot(c.Slots[i-1], c.Slots[i]) >= 0) {
			return normalizePNCounter(c)
		}
	}
	return c
}

func normalizePNCounter(c PNCounter) PNCounter {
	tmp := make([]PNCounterSlot, 0, len(c.Slots))
	for _, s := range c.Slots {
		if s.Pos != 0 || s.Neg != 0 {
			tmp = append(tmp, s)
		}
	}
	slices.SortFunc(tmp, cmpSlot)
	dedup := tmp[:0]
	for _, s := range tmp {
		if n := len(dedup); n > 0 && dedup[n-1].RegionID == s.RegionID && dedup[n-1].NodeID == s.NodeID {
			dedup[n-1].Pos, dedup[n-1].Neg = max(dedup[n-1].Pos, s.Pos), max(dedup[n-1].Neg, s.Neg)
			continue
		}
		dedup = append(dedup, s)
	}
	return PNCounter{Slots: nilIfEmpty(dedup)}
}

// MergePNCounter computes the bit-deterministic join-semilattice merge of two PNCounters.
func MergePNCounter(a, b PNCounter) PNCounter { return mergePNCounter(nil, a, b) }

// MergePNCounter merges two PNCounters reusing a non-overlapping double-buffered
// scratch bank in s, safe for acc = s.MergePNCounter(acc, delta).
func (s *MergeScratch) MergePNCounter(a, b PNCounter) PNCounter {
	idx := s.slotIdx & 1
	alt := idx ^ 1
	if !slicesOverlap(a.Slots, s.slotBank[idx]) && !slicesOverlap(b.Slots, s.slotBank[idx]) {
		s.slotIdx = alt
		return mergePNCounter(&s.slotBank[idx], a, b)
	}
	if !slicesOverlap(a.Slots, s.slotBank[alt]) && !slicesOverlap(b.Slots, s.slotBank[alt]) {
		s.slotIdx = idx
		return mergePNCounter(&s.slotBank[alt], a, b)
	}
	return mergePNCounter(nil, a, b)
}

func mergePNCounter(bank *[]PNCounterSlot, a, b PNCounter) PNCounter {
	var base []PNCounterSlot
	if bank != nil {
		base = *bank
	}
	slots, ok := mergePNSlotsFast(allocBuf(base, max(len(a.Slots), len(b.Slots))), a.Slots, b.Slots)
	if !ok {
		a, b = normalizePNCounter(a), normalizePNCounter(b)
		slots, _ = mergePNSlotsFast(allocBuf(base, max(len(a.Slots), len(b.Slots))), a.Slots, b.Slots)
	}
	if bank != nil {
		*bank = slots
	}
	return PNCounter{Slots: nilIfEmpty(slots)}
}

func mergePNSlotsFast(dst, a, b []PNCounterSlot) ([]PNCounterSlot, bool) {
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		c := 0
		if i == len(a) {
			c = 1
		} else if j == len(b) {
			c = -1
		} else {
			c = cmpSlot(a[i], b[j])
		}
		var out PNCounterSlot
		if c <= 0 {
			if (a[i].Pos == 0 && a[i].Neg == 0) || (i > 0 && cmpSlot(a[i-1], a[i]) >= 0) {
				return nil, false
			}
			out, i = a[i], i+1
		}
		if c >= 0 {
			if (b[j].Pos == 0 && b[j].Neg == 0) || (j > 0 && cmpSlot(b[j-1], b[j]) >= 0) {
				return nil, false
			}
			if c == 0 {
				out.Pos, out.Neg = max(out.Pos, b[j].Pos), max(out.Neg, b[j].Neg)
			} else {
				out = b[j]
			}
			j++
		}
		dst = append(dst, out)
	}
	return dst, true
}

func appendEncodedPNCounterCanonical(dst []byte, c PNCounter) []byte {
	dst = binary.AppendUvarint(append(dst, codecMagicPNCounter, codecVersion1), uint64(len(c.Slots)))
	for i := range c.Slots {
		s := &c.Slots[i]
		dst = binary.BigEndian.AppendUint64(appendString(dst, s.RegionID), s.NodeID)
		dst = binary.AppendUvarint(binary.AppendUvarint(dst, s.Pos), s.Neg)
	}
	return dst
}

// AppendEncodePNCounter appends the canonical deterministic binary encoding of c to dst.
func AppendEncodePNCounter(dst []byte, c PNCounter) []byte {
	return appendEncodedPNCounterCanonical(dst, ensureCanonicalPNCounter(c))
}

// EncodePNCounter returns the canonical deterministic binary encoding of c.
func EncodePNCounter(c PNCounter) []byte {
	c = ensureCanonicalPNCounter(c)
	return appendEncodedPNCounterCanonical(make([]byte, 0, 8+len(c.Slots)*24), c)
}

// DecodePNCounter decodes a PNCounter encoded by EncodePNCounter.
func DecodePNCounter(raw []byte) (PNCounter, error) {
	r := newBinReader(raw, codecMagicPNCounter)
	count := r.count()
	slots := nilIfEmpty(make([]PNCounterSlot, count))
	for i := 0; i < count && r.err == nil; i++ {
		slots[i] = PNCounterSlot{RegionID: r.str(), NodeID: r.uint64(), Pos: r.uvarint(), Neg: r.uvarint()}
	}
	if err := r.done(); err != nil {
		return PNCounter{}, err
	}
	return ensureCanonicalPNCounter(PNCounter{Slots: slots}), nil
}

// ORSetTombstone pairs a removed add-tag with the HLC timestamp at which the
// removal occurred so CompactMetadata never prunes a live delete before all
// replicas have observed it.
type ORSetTombstone struct {
	Tag       OriginStamp
	RemovedAt hlc.Timestamp
}

// ORSetEntry stores a live element and its canonically sorted unique add-tags.
type ORSetEntry struct {
	Element []byte
	Tags    []OriginStamp
}

// ORSet is an Add-Wins Observed-Remove Set CRDT.
type ORSet struct {
	Entries []ORSetEntry
	Removed []ORSetTombstone
}

func cmpOREntryElem(e ORSetEntry, target []byte) int { return bytes.Compare(e.Element, target) }

func maxHLC(a, b hlc.Timestamp) hlc.Timestamp {
	if a.Compare(b) >= 0 {
		return a
	}
	return b
}

func containsTombstone(sorted []ORSetTombstone, target *OriginStamp) bool {
	lo, hi := 0, len(sorted)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if c := compareStampPtr(&sorted[mid].Tag, target); c == 0 {
			return true
		} else if c < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return false
}

// Add inserts elem tagged with a unique causal OriginStamp tag.
func (s *ORSet) Add(elem []byte, tag OriginStamp) {
	*s = ensureCanonicalORSet(*s)
	if containsTombstone(s.Removed, &tag) {
		return
	}
	if idx, ok := slices.BinarySearchFunc(s.Entries, elem, cmpOREntryElem); ok {
		if tIdx, exists := slices.BinarySearchFunc(s.Entries[idx].Tags, tag, OriginStamp.Compare); !exists {
			s.Entries[idx].Tags = slices.Insert(s.Entries[idx].Tags, tIdx, tag)
		}
	} else {
		s.Entries = slices.Insert(s.Entries, idx, ORSetEntry{Element: cloneBytes(elem), Tags: []OriginStamp{tag}})
	}
}

// Remove moves all currently observed add-tags of elem into Removed stamped with removeTS.
func (s *ORSet) Remove(elem []byte, removeTS hlc.Timestamp) {
	*s = ensureCanonicalORSet(*s)
	idx, ok := slices.BinarySearchFunc(s.Entries, elem, cmpOREntryElem)
	if !ok {
		return
	}
	added := make([]ORSetTombstone, len(s.Entries[idx].Tags))
	for i, tag := range s.Entries[idx].Tags {
		added[i] = ORSetTombstone{Tag: tag, RemovedAt: removeTS}
	}
	s.Removed = dedupSortedTombstones(append(slices.Clone(s.Removed), added...))
	s.Entries = nilIfEmpty(slices.Delete(s.Entries, idx, idx+1))
}

// Contains reports whether elem is currently present in the set.
func (s ORSet) Contains(elem []byte) bool {
	_, ok := slices.BinarySearchFunc(ensureCanonicalORSet(s).Entries, elem, cmpOREntryElem)
	return ok
}

// Elements returns defensive copies of all live elements in canonical byte order.
func (s ORSet) Elements() [][]byte {
	s = ensureCanonicalORSet(s)
	out := nilIfEmpty(make([][]byte, len(s.Entries)))
	for i := range s.Entries {
		out[i] = cloneBytes(s.Entries[i].Element)
	}
	return out
}

// Clone returns a deep copy of s in canonical form.
func (s ORSet) Clone() ORSet { return MergeORSet(s, ORSet{}) }

// CompactMetadata prunes Removed tombstones only when BOTH RemovedAt and
// Tag.Timestamp are strictly older than safeGlobalHLC, preventing zombie
// resurrection of long-lived elements removed at or after safeGlobalHLC.
func (s *ORSet) CompactMetadata(safeGlobalHLC hlc.Timestamp) int {
	*s = ensureCanonicalORSet(*s)
	pruned, kept := 0, s.Removed[:0]
	for _, t := range s.Removed {
		if t.RemovedAt.Less(safeGlobalHLC) && t.Tag.Timestamp.Less(safeGlobalHLC) {
			pruned++
			continue
		}
		kept = append(kept, t)
	}
	s.Removed = nilIfEmpty(kept)
	return pruned
}

func orSetSizing(entries []ORSetEntry) (totalTags, totalBytes int) {
	for i := range entries {
		totalTags += len(entries[i].Tags)
		totalBytes += len(entries[i].Element)
	}
	return totalTags, totalBytes
}

func unionSortedTombstonesFast(dst, a, b []ORSetTombstone) ([]ORSetTombstone, bool) {
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		c := 0
		if i == len(a) {
			c = 1
		} else if j == len(b) {
			c = -1
		} else {
			c = compareStampPtr(&a[i].Tag, &b[j].Tag)
		}
		var out ORSetTombstone
		if c <= 0 {
			if i > 0 && compareStampPtr(&a[i-1].Tag, &a[i].Tag) >= 0 {
				return nil, false
			}
			out, i = a[i], i+1
		}
		if c >= 0 {
			if j > 0 && compareStampPtr(&b[j-1].Tag, &b[j].Tag) >= 0 {
				return nil, false
			}
			if c == 0 {
				out.RemovedAt = maxHLC(out.RemovedAt, b[j].RemovedAt)
			} else {
				out = b[j]
			}
			j++
		}
		dst = append(dst, out)
	}
	return dst, true
}

func unionSortedStampsMinusFast(dst, a, b []OriginStamp, removed []ORSetTombstone) ([]OriginStamp, bool) {
	i, j, hasRem := 0, 0, len(removed) > 0
	for i < len(a) || j < len(b) {
		c := 0
		if i == len(a) {
			c = 1
		} else if j == len(b) {
			c = -1
		} else {
			c = compareStampPtr(&a[i], &b[j])
		}
		var tp *OriginStamp
		if c <= 0 {
			if i > 0 && compareStampPtr(&a[i-1], &a[i]) >= 0 {
				return nil, false
			}
			tp, i = &a[i], i+1
		}
		if c >= 0 {
			if j > 0 && compareStampPtr(&b[j-1], &b[j]) >= 0 {
				return nil, false
			}
			tp, j = &b[j], j+1
		}
		if !hasRem || !containsTombstone(removed, tp) {
			dst = append(dst, *tp)
		}
	}
	return dst, true
}

func ensureCanonicalORSet(s ORSet) ORSet {
	for i := 1; i < len(s.Removed); i++ {
		if s.Removed[i-1].Tag.Compare(s.Removed[i].Tag) >= 0 {
			return normalizeORSet(s)
		}
	}
	hasRem := len(s.Removed) > 0
	for i := range s.Entries {
		e := &s.Entries[i]
		if len(e.Tags) == 0 || (i > 0 && bytes.Compare(s.Entries[i-1].Element, e.Element) >= 0) {
			return normalizeORSet(s)
		}
		for j := range e.Tags {
			if (j > 0 && compareStampPtr(&e.Tags[j-1], &e.Tags[j]) >= 0) || (hasRem && containsTombstone(s.Removed, &e.Tags[j])) {
				return normalizeORSet(s)
			}
		}
	}
	return s
}

func normalizeORSet(s ORSet) ORSet {
	rem := dedupSortedTombstones(slices.Clone(s.Removed))
	if len(s.Entries) == 0 {
		return ORSet{Removed: rem}
	}
	tmp := slices.Clone(s.Entries)
	slices.SortFunc(tmp, func(a, b ORSetEntry) int { return bytes.Compare(a.Element, b.Element) })
	var entries []ORSetEntry
	for i := 0; i < len(tmp); {
		j := i + 1
		for j < len(tmp) && bytes.Equal(tmp[j].Element, tmp[i].Element) {
			j++
		}
		var tags []OriginStamp
		for k := i; k < j; k++ {
			for _, t := range tmp[k].Tags {
				if !containsTombstone(rem, &t) {
					tags = append(tags, t)
				}
			}
		}
		if tags = dedupSortedStamps(tags); len(tags) > 0 {
			entries = append(entries, ORSetEntry{Element: cloneBytes(tmp[i].Element), Tags: tags})
		}
		i = j
	}
	return ORSet{Entries: entries, Removed: rem}
}

func dedupSortedStamps(s []OriginStamp) []OriginStamp {
	if len(s) == 0 {
		return nil
	}
	slices.SortFunc(s, OriginStamp.Compare)
	out := s[:0]
	for _, t := range s {
		if n := len(out); n == 0 || !out[n-1].Equal(t) {
			out = append(out, t)
		}
	}
	return out
}

func dedupSortedTombstones(s []ORSetTombstone) []ORSetTombstone {
	if len(s) == 0 {
		return nil
	}
	slices.SortFunc(s, func(a, b ORSetTombstone) int { return a.Tag.Compare(b.Tag) })
	out := s[:0]
	for _, t := range s {
		if n := len(out); n > 0 && out[n-1].Tag.Equal(t.Tag) {
			out[n-1].RemovedAt = maxHLC(out[n-1].RemovedAt, t.RemovedAt)
			continue
		}
		out = append(out, t)
	}
	return out
}

func orBankOverlaps(bank *orSetScratchBank, s *ORSet) bool {
	if slicesOverlap(s.Removed, bank.removed) || slicesOverlap(s.Entries, bank.entries) {
		return true
	}
	tStart, tEnd, checkTags := sliceCapBounds(bank.tags)
	eStart, eEnd, checkElem := sliceCapBounds(bank.elemBuf)
	if checkTags || checkElem {
		for i := range s.Entries {
			if (checkTags && sliceOverlapsRange(s.Entries[i].Tags, tStart, tEnd)) ||
				(checkElem && sliceOverlapsRange(s.Entries[i].Element, eStart, eEnd)) {
				return true
			}
		}
	}
	return false
}

// MergeORSet computes the bit-deterministic add-wins join-semilattice merge of two ORSets.
func MergeORSet(a, b ORSet) ORSet { return mergeORSet(nil, a, b) }

// MergeORSet merges two ORSets reusing a non-overlapping double-buffered scratch
// bank in s for zero steady-state allocations, safe for acc = s.MergeORSet(acc, delta).
func (s *MergeScratch) MergeORSet(a, b ORSet) ORSet {
	idx := s.orIdx & 1
	alt := idx ^ 1
	if !orBankOverlaps(&s.orBank[idx], &a) && !orBankOverlaps(&s.orBank[idx], &b) {
		s.orIdx = alt
		return mergeORSet(&s.orBank[idx], a, b)
	}
	if !orBankOverlaps(&s.orBank[alt], &a) && !orBankOverlaps(&s.orBank[alt], &b) {
		s.orIdx = idx
		return mergeORSet(&s.orBank[alt], a, b)
	}
	return mergeORSet(nil, a, b)
}

func mergeORSet(bank *orSetScratchBank, a, b ORSet) ORSet {
	var remBase []ORSetTombstone
	var entBase []ORSetEntry
	var tagBase []OriginStamp
	var elemBase []byte
	if bank != nil {
		remBase, entBase, tagBase, elemBase = bank.removed, bank.entries, bank.tags, bank.elemBuf
	}
	rem, ok := unionSortedTombstonesFast(allocBuf(remBase, len(a.Removed)+len(b.Removed)), a.Removed, b.Removed)
	if !ok {
		return mergeORSet(bank, normalizeORSet(a), normalizeORSet(b))
	}
	if bank != nil {
		bank.removed = rem
	}
	if len(a.Entries)+len(b.Entries) == 0 {
		return ORSet{Removed: nilIfEmpty(rem)}
	}
	ta, ba := orSetSizing(a.Entries)
	tb, bb := orSetSizing(b.Entries)
	entCap := max(len(a.Entries), len(b.Entries))
	if bank != nil {
		entCap = len(a.Entries) + len(b.Entries)
	}
	entries, tags, elemBuf, ok := mergeOREntriesFast(allocBuf(entBase, entCap), allocBuf(tagBase, ta+tb), allocBuf(elemBase, ba+bb), a.Entries, b.Entries, rem)
	if !ok {
		return mergeORSet(bank, normalizeORSet(a), normalizeORSet(b))
	}
	if bank != nil {
		bank.entries, bank.tags, bank.elemBuf = entries, tags, elemBuf
	}
	return ORSet{Entries: nilIfEmpty(entries), Removed: nilIfEmpty(rem)}
}

func mergeOREntriesFast(dst []ORSetEntry, tagSlab []OriginStamp, elemSlab []byte, ae, be []ORSetEntry, rem []ORSetTombstone) ([]ORSetEntry, []OriginStamp, []byte, bool) {
	i, j := 0, 0
	for i < len(ae) || j < len(be) {
		c := 0
		if i == len(ae) {
			c = 1
		} else if j == len(be) {
			c = -1
		} else {
			c = bytes.Compare(ae[i].Element, be[j].Element)
		}
		var elem []byte
		var tagsA, tagsB []OriginStamp
		if c <= 0 {
			if i > 0 && bytes.Compare(ae[i-1].Element, ae[i].Element) >= 0 {
				return nil, nil, nil, false
			}
			elem, tagsA, i = ae[i].Element, ae[i].Tags, i+1
		}
		if c >= 0 {
			if j > 0 && bytes.Compare(be[j-1].Element, be[j].Element) >= 0 {
				return nil, nil, nil, false
			}
			elem, tagsB, j = be[j].Element, be[j].Tags, j+1
		}
		startTag := len(tagSlab)
		var ok bool
		if tagSlab, ok = unionSortedStampsMinusFast(tagSlab, tagsA, tagsB, rem); !ok {
			return nil, nil, nil, false
		}
		if len(tagSlab) == startTag {
			continue
		}
		var el []byte
		if n := len(elem); n > 0 {
			startByte := len(elemSlab)
			elemSlab = append(elemSlab, elem...)
			el = elemSlab[startByte : startByte+n : startByte+n]
		}
		dst = append(dst, ORSetEntry{Element: el, Tags: tagSlab[startTag:len(tagSlab):len(tagSlab)]})
	}
	return dst, tagSlab, elemSlab, true
}

func appendEncodedORSetCanonical(dst []byte, s ORSet) []byte {
	dst = binary.AppendUvarint(append(dst, codecMagicORSet, codecVersion1), uint64(len(s.Removed)))
	for i := range s.Removed {
		dst = s.Removed[i].RemovedAt.AppendBytes(appendOriginStamp(dst, s.Removed[i].Tag))
	}
	dst = binary.AppendUvarint(dst, uint64(len(s.Entries)))
	for i := range s.Entries {
		e := &s.Entries[i]
		dst = binary.AppendUvarint(appendBytes(dst, e.Element), uint64(len(e.Tags)))
		for j := range e.Tags {
			dst = appendOriginStamp(dst, e.Tags[j])
		}
	}
	return dst
}

// AppendEncodeORSet appends the canonical deterministic binary encoding of s to dst.
func AppendEncodeORSet(dst []byte, s ORSet) []byte {
	return appendEncodedORSetCanonical(dst, ensureCanonicalORSet(s))
}

// EncodeORSet returns the canonical deterministic binary encoding of s.
func EncodeORSet(s ORSet) []byte {
	s = ensureCanonicalORSet(s)
	return appendEncodedORSetCanonical(make([]byte, 0, 16+len(s.Removed)*36+len(s.Entries)*48), s)
}

// DecodeORSet decodes an ORSet encoded by EncodeORSet.
func DecodeORSet(raw []byte) (ORSet, error) {
	r := newBinReader(raw, codecMagicORSet)
	rem := nilIfEmpty(make([]ORSetTombstone, r.count()))
	for i := 0; i < len(rem) && r.err == nil; i++ {
		rem[i] = ORSetTombstone{Tag: r.stamp(), RemovedAt: r.hlcTS()}
	}
	entries := nilIfEmpty(make([]ORSetEntry, r.count()))
	for i := 0; i < len(entries) && r.err == nil; i++ {
		elem, tags := cloneBytes(r.bytesSlice()), nilIfEmpty(make([]OriginStamp, r.count()))
		for j := 0; j < len(tags) && r.err == nil; j++ {
			tags[j] = r.stamp()
		}
		entries[i] = ORSetEntry{Element: elem, Tags: tags}
	}
	if err := r.done(); err != nil {
		return ORSet{}, err
	}
	return ensureCanonicalORSet(ORSet{Entries: entries, Removed: rem}), nil
}
