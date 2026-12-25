// Package tcp provides a pure-Go multi-host framed TCP/TLS Raft transport
// (with groupKey multiplexing for multi-partition / multi-epoch clusters) and
// a peer-to-peer HTTP snapshot store (P2PSnapshotServer / P2PSnapshotClient)
// for Mode A Self-Hosted No-S3 deployments.
package tcp

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sync"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	wireMagic   = "TSKT"
	wireVersion = byte(1)

	// wireHeaderBytes is magic(4) + version(1) + groupKeyLen(2) + payloadLen(4).
	wireHeaderBytes   = 4 + 1 + 2 + 4
	wireChecksumBytes = 4

	// DefaultMaxFrameBytes caps protobuf raftpb.Message payloads at 16 MiB.
	DefaultMaxFrameBytes = 16 << 20
	// MaxGroupKeyBytes caps the multiplexing groupKey length.
	MaxGroupKeyBytes = 1024

	// maxPooledFrameBytes caps pooled outbound/per-conn frame buffers at 64 KiB
	// so large snapshot/entry frames (up to 16 MiB) are never retained long-term.
	maxPooledFrameBytes  = 64 << 10
	smallFramePoolCap    = 1 << 10
	mediumFramePoolCap   = 8 << 10
	largeFramePoolCap    = maxPooledFrameBytes
	framePoolBucketCount = 3

	// maxPooledDecodeFrameBytes caps short-lived inbound decode scratch buffers
	// borrowed strictly for the duration of readFrameWithState/readFrameWithScratch
	// and released via defer before returning (zero aliasing with caller messages).
	maxPooledDecodeFrameBytes = 512 << 10
	maxCachedGroupKeys        = 4096
)

var (
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrCorruptFrame indicates an invalid magic, version, or CRC32C checksum.
	ErrCorruptFrame = errors.New("tcp transport: corrupt frame")
	// ErrFrameTooLarge indicates a groupKey or payload exceeds configured bounds.
	ErrFrameTooLarge = errors.New("tcp transport: frame exceeds maximum size")

	frameBufPools      [framePoolBucketCount]sync.Pool
	decodeLargeBufPool sync.Pool
)

func getLargeDecodeBuf(need int) ([]byte, *[]byte) {
	if need > maxPooledDecodeFrameBytes {
		return make([]byte, need), nil
	}
	if v := decodeLargeBufPool.Get(); v != nil {
		bp := v.(*[]byte)
		if cap(*bp) >= need && cap(*bp) <= maxPooledDecodeFrameBytes {
			return (*bp)[:need], bp
		}
	}
	allocCap := maxPooledDecodeFrameBytes
	if need <= 128<<10 {
		allocCap = 128 << 10
	} else if need <= 256<<10 {
		allocCap = 256 << 10
	}
	buf := make([]byte, need, allocCap)
	bp := &buf
	return buf, bp
}

func putLargeDecodeBuf(bp *[]byte) {
	if bp == nil || cap(*bp) > maxPooledDecodeFrameBytes {
		return
	}
	*bp = (*bp)[:0]
	decodeLargeBufPool.Put(bp)
}

type frameReadState struct {
	hdr           [wireHeaderBytes]byte
	scratch       []byte
	lastGroupKey  string
	groupKeyCache map[string]string
}

func (s *frameReadState) internGroupKey(keyBytes []byte) string {
	if len(keyBytes) == 0 {
		return ""
	}
	if len(keyBytes) == len(s.lastGroupKey) && string(keyBytes) == s.lastGroupKey {
		return s.lastGroupKey
	}
	if s.groupKeyCache != nil {
		if cached, ok := s.groupKeyCache[string(keyBytes)]; ok {
			s.lastGroupKey = cached
			return cached
		}
	}
	k := string(keyBytes)
	s.lastGroupKey = k
	if s.groupKeyCache == nil {
		s.groupKeyCache = make(map[string]string, 16)
	}
	if len(s.groupKeyCache) < maxCachedGroupKeys {
		s.groupKeyCache[k] = k
	}
	return k
}

type raftMsgSlab struct {
	msg        raftpb.Message
	msgType    raftpb.MessageType
	to         uint64
	from       uint64
	term       uint64
	logTerm    uint64
	index      uint64
	commit     uint64
	rejectHint uint64
	vote       uint64
	reject     bool
}

type raftEntrySlab struct {
	entry   raftpb.Entry
	entType raftpb.EntryType
	term    uint64
	index   uint64
}

type singleEntrySlab struct {
	e    [1]raftEntrySlab
	ptrs [1]*raftpb.Entry
}

// unmarshalRaftMessageFast decodes common Raft messages (MsgApp, MsgAppResp,
// MsgHeartbeat, MsgHeartbeatResp, MsgVote, MsgReadIndex, etc.) into a compact
// caller-owned slab without proto2 per-scalar pointer allocations and without
// aliasing b. Messages containing Snapshot, Responses, or unknown fields fall
// back cleanly to standard proto.Unmarshal.
func unmarshalRaftMessageFast(b []byte) (*raftpb.Message, error) {
	slab := new(raftMsgSlab)
	var (
		entryBuf       [8][]byte
		entryRaws      = entryBuf[:0]
		totalEntryData int
		ctxRaw         []byte
		hasCtx         bool
	)

	rem := b
	for len(rem) > 0 {
		num, typ, n := protowire.ConsumeTag(rem)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		rem = rem[n:]

		switch num {
		case 1: // Type (enum/varint)
			if typ != protowire.VarintType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeVarint(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			slab.msgType = raftpb.MessageType(int32(v))
			slab.msg.Type = &slab.msgType
			rem = rem[m:]
		case 2: // To (uint64)
			if typ != protowire.VarintType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeVarint(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			slab.to = v
			slab.msg.To = &slab.to
			rem = rem[m:]
		case 3: // From (uint64)
			if typ != protowire.VarintType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeVarint(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			slab.from = v
			slab.msg.From = &slab.from
			rem = rem[m:]
		case 4: // Term (uint64)
			if typ != protowire.VarintType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeVarint(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			slab.term = v
			slab.msg.Term = &slab.term
			rem = rem[m:]
		case 5: // LogTerm (uint64)
			if typ != protowire.VarintType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeVarint(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			slab.logTerm = v
			slab.msg.LogTerm = &slab.logTerm
			rem = rem[m:]
		case 6: // Index (uint64)
			if typ != protowire.VarintType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeVarint(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			slab.index = v
			slab.msg.Index = &slab.index
			rem = rem[m:]
		case 7: // Entries (repeated bytes)
			if typ != protowire.BytesType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeBytes(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			entryRaws = append(entryRaws, v)
			rem = rem[m:]
		case 8: // Commit (uint64)
			if typ != protowire.VarintType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeVarint(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			slab.commit = v
			slab.msg.Commit = &slab.commit
			rem = rem[m:]
		case 10: // Reject (bool/varint)
			if typ != protowire.VarintType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeVarint(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			slab.reject = v != 0
			slab.msg.Reject = &slab.reject
			rem = rem[m:]
		case 11: // RejectHint (uint64)
			if typ != protowire.VarintType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeVarint(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			slab.rejectHint = v
			slab.msg.RejectHint = &slab.rejectHint
			rem = rem[m:]
		case 12: // Context (bytes)
			if typ != protowire.BytesType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeBytes(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			ctxRaw = v
			hasCtx = true
			rem = rem[m:]
		case 13: // Vote (uint64)
			if typ != protowire.VarintType {
				return unmarshalRaftMessageFallback(b)
			}
			v, m := protowire.ConsumeVarint(rem)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			slab.vote = v
			slab.msg.Vote = &slab.vote
			rem = rem[m:]
		default:
			// Snapshot (9), Responses (14), or unknown extension fields: delegate to proto.Unmarshal.
			return unmarshalRaftMessageFallback(b)
		}
	}

	if hasCtx {
		if len(ctxRaw) == 0 {
			slab.msg.Context = []byte{}
		} else {
			cp := make([]byte, len(ctxRaw))
			copy(cp, ctxRaw)
			slab.msg.Context = cp
		}
	}

	if nEntries := len(entryRaws); nEntries > 0 {
		var (
			entries []raftEntrySlab
			ptrs    []*raftpb.Entry
		)
		if nEntries == 1 {
			one := new(singleEntrySlab)
			entries = one.e[:]
			ptrs = one.ptrs[:]
		} else {
			entries = make([]raftEntrySlab, nEntries)
			ptrs = make([]*raftpb.Entry, nEntries)
		}

		// First pass parses entry headers and tracks raw Data slices inside b.
		var dataStack [8][]byte
		dataRaws := dataStack[:0]
		if nEntries > len(dataStack) {
			dataRaws = make([][]byte, 0, nEntries)
		}
		var hasDataStack [8]bool
		hasData := hasDataStack[:0]
		if nEntries > len(hasDataStack) {
			hasData = make([]bool, 0, nEntries)
		}

		for i, raw := range entryRaws {
			es := &entries[i]
			var (
				dRaw []byte
				dSet bool
			)
			er := raw
			for len(er) > 0 {
				num, typ, n := protowire.ConsumeTag(er)
				if n < 0 {
					return nil, protowire.ParseError(n)
				}
				er = er[n:]
				switch num {
				case 1: // Type (enum/varint)
					if typ != protowire.VarintType {
						return unmarshalRaftMessageFallback(b)
					}
					v, m := protowire.ConsumeVarint(er)
					if m < 0 {
						return nil, protowire.ParseError(m)
					}
					es.entType = raftpb.EntryType(int32(v))
					es.entry.Type = &es.entType
					er = er[m:]
				case 2: // Term (uint64)
					if typ != protowire.VarintType {
						return unmarshalRaftMessageFallback(b)
					}
					v, m := protowire.ConsumeVarint(er)
					if m < 0 {
						return nil, protowire.ParseError(m)
					}
					es.term = v
					es.entry.Term = &es.term
					er = er[m:]
				case 3: // Index (uint64)
					if typ != protowire.VarintType {
						return unmarshalRaftMessageFallback(b)
					}
					v, m := protowire.ConsumeVarint(er)
					if m < 0 {
						return nil, protowire.ParseError(m)
					}
					es.index = v
					es.entry.Index = &es.index
					er = er[m:]
				case 4: // Data (bytes)
					if typ != protowire.BytesType {
						return unmarshalRaftMessageFallback(b)
					}
					v, m := protowire.ConsumeBytes(er)
					if m < 0 {
						return nil, protowire.ParseError(m)
					}
					dRaw = v
					dSet = true
					er = er[m:]
				default:
					return unmarshalRaftMessageFallback(b)
				}
			}
			dataRaws = append(dataRaws, dRaw)
			hasData = append(hasData, dSet)
			totalEntryData += len(dRaw)
			ptrs[i] = &es.entry
		}

		var dataArena []byte
		if totalEntryData > 0 {
			dataArena = make([]byte, totalEntryData)
		}
		off := 0
		for i := 0; i < nEntries; i++ {
			if !hasData[i] {
				continue
			}
			d := dataRaws[i]
			if len(d) == 0 {
				entries[i].entry.Data = []byte{}
				continue
			}
			end := off + len(d)
			copy(dataArena[off:end], d)
			// Three-index slice caps capacity so caller append never aliases
			// an adjacent entry's bytes in dataArena.
			entries[i].entry.Data = dataArena[off:end:end]
			off = end
		}
		slab.msg.Entries = ptrs
	}

	return &slab.msg, nil
}

func unmarshalRaftMessageFallback(b []byte) (*raftpb.Message, error) {
	msg := &raftpb.Message{}
	if err := proto.Unmarshal(b, msg); err != nil {
		return nil, err
	}
	return msg, nil
}

func framePoolBucket(size int) (idx int, allocCap int, ok bool) {
	switch {
	case size <= smallFramePoolCap:
		return 0, smallFramePoolCap, true
	case size <= mediumFramePoolCap:
		return 1, mediumFramePoolCap, true
	case size <= largeFramePoolCap:
		return 2, largeFramePoolCap, true
	default:
		return -1, 0, false
	}
}

func getFrameBuf(minCap int) ([]byte, *[]byte, int) {
	idx, allocCap, ok := framePoolBucket(minCap)
	if !ok {
		return make([]byte, 0, minCap), nil, -1
	}
	if v := frameBufPools[idx].Get(); v != nil {
		bp := v.(*[]byte)
		if cap(*bp) >= minCap && cap(*bp) <= maxPooledFrameBytes {
			return (*bp)[:0], bp, idx
		}
	}
	buf := make([]byte, 0, allocCap)
	bp := &buf
	return buf, bp, idx
}

func putFrameBuf(bp *[]byte, idx int) {
	if bp == nil || idx < 0 || idx >= framePoolBucketCount {
		return
	}
	if cap(*bp) > maxPooledFrameBytes {
		return
	}
	*bp = (*bp)[:0]
	frameBufPools[idx].Put(bp)
}

// outboundFrame owns an encoded wire frame buffer (optionally backed by
// frameBufPools). Ownership transfers strictly from sendScoped -> peerSender.ch
// -> peerWriteLoop, which calls release() once the frame has been written or
// copied into coalesceBuf.
type outboundFrame struct {
	data    []byte
	pool    *[]byte
	poolIdx int
}

func (f *outboundFrame) release() {
	if f.pool != nil {
		putFrameBuf(f.pool, f.poolIdx)
		f.pool = nil
		f.poolIdx = -1
	}
	f.data = nil
}

func encodeFrameSized(buf []byte, groupKey string, msg *raftpb.Message, payloadSize, maxFrameBytes int) ([]byte, error) {
	headerEnd := wireHeaderBytes + len(groupKey)
	total := headerEnd + payloadSize + wireChecksumBytes
	if cap(buf) < total {
		buf = make([]byte, headerEnd, total)
	} else {
		buf = buf[:headerEnd]
	}

	buf[0] = wireMagic[0]
	buf[1] = wireMagic[1]
	buf[2] = wireMagic[2]
	buf[3] = wireMagic[3]
	buf[4] = wireVersion
	binary.BigEndian.PutUint16(buf[5:7], uint16(len(groupKey)))
	binary.BigEndian.PutUint32(buf[7:11], uint32(payloadSize))
	copy(buf[wireHeaderBytes:headerEnd], groupKey)

	out, err := proto.MarshalOptions{}.MarshalAppend(buf, msg)
	if err != nil {
		return nil, fmt.Errorf("tcp transport: marshal raft message: %w", err)
	}
	actualPayloadLen := len(out) - headerEnd
	if actualPayloadLen > maxFrameBytes {
		return nil, fmt.Errorf("%w: payload length %d > %d", ErrFrameTooLarge, actualPayloadLen, maxFrameBytes)
	}
	if actualPayloadLen != payloadSize {
		binary.BigEndian.PutUint32(out[7:11], uint32(actualPayloadLen))
	}
	sum := crc32.Checksum(out, castagnoliTable)
	out = binary.BigEndian.AppendUint32(out, sum)
	return out, nil
}

func validateFrameInputs(groupKey string, msg *raftpb.Message, maxFrameBytes int) (payloadSize int, limit int, err error) {
	if msg == nil {
		return 0, 0, errors.New("tcp transport: nil raft message")
	}
	if len(groupKey) > MaxGroupKeyBytes {
		return 0, 0, fmt.Errorf("%w: groupKey length %d > %d", ErrFrameTooLarge, len(groupKey), MaxGroupKeyBytes)
	}
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultMaxFrameBytes
	}
	payloadSize = proto.Size(msg)
	if payloadSize > maxFrameBytes {
		return 0, 0, fmt.Errorf("%w: payload length %d > %d", ErrFrameTooLarge, payloadSize, maxFrameBytes)
	}
	return payloadSize, maxFrameBytes, nil
}

func encodeFramePooled(groupKey string, msg *raftpb.Message, maxFrameBytes int) (outboundFrame, error) {
	payloadSize, limit, err := validateFrameInputs(groupKey, msg, maxFrameBytes)
	if err != nil {
		return outboundFrame{}, err
	}

	total := wireHeaderBytes + len(groupKey) + payloadSize + wireChecksumBytes
	buf, bp, idx := getFrameBuf(total)
	out, err := encodeFrameSized(buf, groupKey, msg, payloadSize, limit)
	if err != nil {
		putFrameBuf(bp, idx)
		return outboundFrame{}, err
	}
	if bp != nil {
		if cap(out) <= maxPooledFrameBytes {
			*bp = out[:0]
			if newIdx, _, ok := framePoolBucket(cap(out)); ok {
				idx = newIdx
			} else {
				bp = nil
				idx = -1
			}
		} else {
			bp = nil
			idx = -1
		}
	}
	return outboundFrame{
		data:    out,
		pool:    bp,
		poolIdx: idx,
	}, nil
}

func encodeFrame(groupKey string, msg *raftpb.Message, maxFrameBytes int) ([]byte, error) {
	payloadSize, limit, err := validateFrameInputs(groupKey, msg, maxFrameBytes)
	if err != nil {
		return nil, err
	}
	return encodeFrameSized(nil, groupKey, msg, payloadSize, limit)
}

func readFrame(r io.Reader, maxFrameBytes int) (string, *raftpb.Message, error) {
	return readFrameWithScratch(r, maxFrameBytes, nil, nil)
}

func readFrameWithState(r io.Reader, maxFrameBytes int, st *frameReadState) (string, *raftpb.Message, error) {
	if st == nil {
		return readFrameWithScratch(r, maxFrameBytes, nil, nil)
	}
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultMaxFrameBytes
	}
	if _, err := io.ReadFull(r, st.hdr[:]); err != nil {
		return "", nil, err
	}
	if st.hdr[0] != wireMagic[0] || st.hdr[1] != wireMagic[1] || st.hdr[2] != wireMagic[2] || st.hdr[3] != wireMagic[3] {
		return "", nil, fmt.Errorf("%w: invalid magic %q", ErrCorruptFrame, st.hdr[0:4])
	}
	if st.hdr[4] != wireVersion {
		return "", nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptFrame, st.hdr[4])
	}
	groupKeyLen := int(binary.BigEndian.Uint16(st.hdr[5:7]))
	payloadLen := int(binary.BigEndian.Uint32(st.hdr[7:11]))
	if groupKeyLen > MaxGroupKeyBytes {
		return "", nil, fmt.Errorf("%w: groupKey length %d > %d", ErrFrameTooLarge, groupKeyLen, MaxGroupKeyBytes)
	}
	if payloadLen < 0 || payloadLen > maxFrameBytes {
		return "", nil, fmt.Errorf("%w: payload length %d > %d", ErrFrameTooLarge, payloadLen, maxFrameBytes)
	}

	hdrCRC := crc32.Checksum(st.hdr[:], castagnoliTable)
	need := groupKeyLen + payloadLen + wireChecksumBytes
	var (
		bodyAndCRC []byte
		largeBP    *[]byte
	)
	if need <= maxPooledFrameBytes {
		if cap(st.scratch) < need {
			newCap := cap(st.scratch) * 2
			if newCap < need {
				newCap = need
			}
			if newCap > maxPooledFrameBytes {
				newCap = maxPooledFrameBytes
			}
			st.scratch = make([]byte, need, newCap)
		} else {
			st.scratch = st.scratch[:need]
		}
		bodyAndCRC = st.scratch
	} else {
		bodyAndCRC, largeBP = getLargeDecodeBuf(need)
		defer putLargeDecodeBuf(largeBP)
	}
	if _, err := io.ReadFull(r, bodyAndCRC); err != nil {
		return "", nil, err
	}

	bodyLen := groupKeyLen + payloadLen
	wantCRC := binary.BigEndian.Uint32(bodyAndCRC[bodyLen:])
	gotCRC := crc32.Update(hdrCRC, castagnoliTable, bodyAndCRC[:bodyLen])
	if gotCRC != wantCRC {
		return "", nil, fmt.Errorf("%w: crc32c mismatch (got 0x%08x want 0x%08x)", ErrCorruptFrame, gotCRC, wantCRC)
	}

	groupKey := st.internGroupKey(bodyAndCRC[:groupKeyLen])
	msg, err := unmarshalRaftMessageFast(bodyAndCRC[groupKeyLen:bodyLen])
	if err != nil {
		return "", nil, fmt.Errorf("%w: unmarshal raft message: %v", ErrCorruptFrame, err)
	}
	return groupKey, msg, nil
}

func readFrameWithScratch(r io.Reader, maxFrameBytes int, scratch *[]byte, lastGroupKey *string) (string, *raftpb.Message, error) {
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultMaxFrameBytes
	}
	var hdrBuf []byte
	if scratch != nil {
		if cap(*scratch) < wireHeaderBytes {
			*scratch = make([]byte, wireHeaderBytes, smallFramePoolCap)
		} else {
			*scratch = (*scratch)[:wireHeaderBytes]
		}
		hdrBuf = *scratch
	} else {
		var hdr [wireHeaderBytes]byte
		hdrBuf = hdr[:]
	}
	if _, err := io.ReadFull(r, hdrBuf); err != nil {
		return "", nil, err
	}
	if hdrBuf[0] != wireMagic[0] || hdrBuf[1] != wireMagic[1] || hdrBuf[2] != wireMagic[2] || hdrBuf[3] != wireMagic[3] {
		return "", nil, fmt.Errorf("%w: invalid magic %q", ErrCorruptFrame, hdrBuf[0:4])
	}
	if hdrBuf[4] != wireVersion {
		return "", nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptFrame, hdrBuf[4])
	}
	groupKeyLen := int(binary.BigEndian.Uint16(hdrBuf[5:7]))
	payloadLen := int(binary.BigEndian.Uint32(hdrBuf[7:11]))
	if groupKeyLen > MaxGroupKeyBytes {
		return "", nil, fmt.Errorf("%w: groupKey length %d > %d", ErrFrameTooLarge, groupKeyLen, MaxGroupKeyBytes)
	}
	if payloadLen < 0 || payloadLen > maxFrameBytes {
		return "", nil, fmt.Errorf("%w: payload length %d > %d", ErrFrameTooLarge, payloadLen, maxFrameBytes)
	}

	hdrCRC := crc32.Checksum(hdrBuf, castagnoliTable)
	need := groupKeyLen + payloadLen + wireChecksumBytes
	var (
		bodyAndCRC []byte
		largeBP    *[]byte
	)
	if scratch != nil && need <= maxPooledFrameBytes {
		if cap(*scratch) < need {
			newCap := cap(*scratch) * 2
			if newCap < need {
				newCap = need
			}
			if newCap > maxPooledFrameBytes {
				newCap = maxPooledFrameBytes
			}
			*scratch = make([]byte, need, newCap)
		} else {
			*scratch = (*scratch)[:need]
		}
		bodyAndCRC = *scratch
	} else {
		bodyAndCRC, largeBP = getLargeDecodeBuf(need)
		defer putLargeDecodeBuf(largeBP)
	}
	if _, err := io.ReadFull(r, bodyAndCRC); err != nil {
		return "", nil, err
	}

	bodyLen := groupKeyLen + payloadLen
	wantCRC := binary.BigEndian.Uint32(bodyAndCRC[bodyLen:])
	gotCRC := crc32.Update(hdrCRC, castagnoliTable, bodyAndCRC[:bodyLen])
	if gotCRC != wantCRC {
		return "", nil, fmt.Errorf("%w: crc32c mismatch (got 0x%08x want 0x%08x)", ErrCorruptFrame, gotCRC, wantCRC)
	}

	keyBytes := bodyAndCRC[:groupKeyLen]
	var groupKey string
	if lastGroupKey != nil && len(keyBytes) == len(*lastGroupKey) && string(keyBytes) == *lastGroupKey {
		groupKey = *lastGroupKey
	} else {
		groupKey = string(keyBytes)
		if lastGroupKey != nil {
			*lastGroupKey = groupKey
		}
	}

	msg, err := unmarshalRaftMessageFast(bodyAndCRC[groupKeyLen:bodyLen])
	if err != nil {
		return "", nil, fmt.Errorf("%w: unmarshal raft message: %v", ErrCorruptFrame, err)
	}
	return groupKey, msg, nil
}
