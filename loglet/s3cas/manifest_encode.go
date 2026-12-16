package s3cas

import (
	"encoding/json"
	"strconv"
)

func appendJSONString(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c >= 0x7f || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			enc, err := json.Marshal(s)
			if err != nil {
				return append(dst, `""`...)
			}
			return append(dst, enc...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, s...)
	dst = append(dst, '"')
	return dst
}

func appendSegmentDescriptorJSON(dst []byte, d SegmentDescriptor) []byte {
	dst = append(dst, `{"epoch":`...)
	dst = strconv.AppendUint(dst, d.Epoch, 10)
	dst = append(dst, `,"first_index":`...)
	dst = strconv.AppendUint(dst, d.FirstIndex, 10)
	dst = append(dst, `,"last_index":`...)
	dst = strconv.AppendUint(dst, d.LastIndex, 10)
	dst = append(dst, `,"key":`...)
	dst = appendJSONString(dst, d.Key)
	dst = append(dst, `,"size_bytes":`...)
	dst = strconv.AppendInt(dst, d.SizeBytes, 10)
	dst = append(dst, `,"record_count":`...)
	dst = strconv.AppendInt(dst, int64(d.RecordCount), 10)
	dst = append(dst, '}')
	return dst
}

func appendEpochManifestJSON(dst []byte, m *EpochManifest) []byte {
	dst = append(dst, `{"version":`...)
	dst = strconv.AppendInt(dst, int64(m.Version), 10)
	dst = append(dst, `,"partition_id":`...)
	dst = appendJSONString(dst, m.PartitionID)
	dst = append(dst, `,"epoch":`...)
	dst = strconv.AppendUint(dst, m.Epoch, 10)
	dst = append(dst, `,"owner_id":`...)
	dst = appendJSONString(dst, m.OwnerID)
	if m.Sealed {
		dst = append(dst, `,"sealed":true`...)
	} else {
		dst = append(dst, `,"sealed":false`...)
	}
	if m.SealedIndex != 0 {
		dst = append(dst, `,"sealed_index":`...)
		dst = strconv.AppendUint(dst, m.SealedIndex, 10)
	}
	dst = append(dst, `,"last_index":`...)
	dst = strconv.AppendUint(dst, m.LastIndex, 10)
	if m.PrunedThrough != 0 {
		dst = append(dst, `,"pruned_through":`...)
		dst = strconv.AppendUint(dst, m.PrunedThrough, 10)
	}
	if m.Segments == nil {
		dst = append(dst, `,"segments":null`...)
	} else {
		dst = append(dst, `,"segments":[`...)
		for i := range m.Segments {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendSegmentDescriptorJSON(dst, m.Segments[i])
		}
		dst = append(dst, ']')
	}
	if m.PrevSealed != nil {
		dst = append(dst, `,"prev_sealed":`...)
		dst = appendEpochManifestJSON(dst, m.PrevSealed)
	}
	dst = append(dst, '}')
	return dst
}

// encodeManifestJSON serializes m using a zero-reflection JSON encoder whose
// wire output is byte-for-byte compatible with encoding/json.Marshal/Unmarshal.
func encodeManifestJSON(m *EpochManifest) []byte {
	est := 160 + len(m.PartitionID) + len(m.OwnerID) + len(m.Segments)*192
	if m.PrevSealed != nil {
		est += 160 + len(m.PrevSealed.Segments)*192
	}
	buf := make([]byte, 0, est)
	return appendEpochManifestJSON(buf, m)
}

// encodeSegmentsListBodyJSON encodes segments as comma-separated JSON objects
// (without enclosing '[' and ']') for O(1) incremental manifest commits.
func encodeSegmentsListBodyJSON(segments []SegmentDescriptor) []byte {
	if len(segments) == 0 {
		return nil
	}
	buf := make([]byte, 0, len(segments)*192)
	for i := range segments {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = appendSegmentDescriptorJSON(buf, segments[i])
	}
	return buf
}

// encodeIncrementalManifestJSON constructs an unsealed EpochManifest JSON
// document in O(1) encoding work by splicing pre-encoded cachedSegsJSON with
// the newly appended segment descriptor fragment newDescJSON.
func encodeIncrementalManifestJSON(
	version int,
	partitionID string,
	epoch uint64,
	ownerID string,
	lastIndex uint64,
	prunedThrough uint64,
	cachedSegsJSON []byte,
	newDescJSON []byte,
) []byte {
	est := 192 + len(partitionID) + len(ownerID) + len(cachedSegsJSON) + len(newDescJSON)
	dst := make([]byte, 0, est)
	dst = append(dst, `{"version":`...)
	dst = strconv.AppendInt(dst, int64(version), 10)
	dst = append(dst, `,"partition_id":`...)
	dst = appendJSONString(dst, partitionID)
	dst = append(dst, `,"epoch":`...)
	dst = strconv.AppendUint(dst, epoch, 10)
	dst = append(dst, `,"owner_id":`...)
	dst = appendJSONString(dst, ownerID)
	dst = append(dst, `,"sealed":false,"last_index":`...)
	dst = strconv.AppendUint(dst, lastIndex, 10)
	if prunedThrough != 0 {
		dst = append(dst, `,"pruned_through":`...)
		dst = strconv.AppendUint(dst, prunedThrough, 10)
	}
	dst = append(dst, `,"segments":[`...)
	if len(cachedSegsJSON) > 0 {
		dst = append(dst, cachedSegsJSON...)
		dst = append(dst, ',')
	}
	dst = append(dst, newDescJSON...)
	dst = append(dst, "]}"...)
	return dst
}
