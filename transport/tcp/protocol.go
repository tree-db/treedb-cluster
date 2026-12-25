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

	// maxPooledFrameBytes caps pooled frame/scratch buffers at 64 KiB so
	// large snapshot/entry frames (up to 16 MiB) are never retained in sync.Pool.
	maxPooledFrameBytes  = 64 << 10
	smallFramePoolCap    = 1 << 10
	mediumFramePoolCap   = 8 << 10
	largeFramePoolCap    = maxPooledFrameBytes
	framePoolBucketCount = 3
)

var (
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrCorruptFrame indicates an invalid magic, version, or CRC32C checksum.
	ErrCorruptFrame = errors.New("tcp transport: corrupt frame")
	// ErrFrameTooLarge indicates a groupKey or payload exceeds configured bounds.
	ErrFrameTooLarge = errors.New("tcp transport: frame exceeds maximum size")

	frameBufPools [framePoolBucketCount]sync.Pool
)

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

func readFrameWithScratch(r io.Reader, maxFrameBytes int, scratch *[]byte, lastGroupKey *string) (string, *raftpb.Message, error) {
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultMaxFrameBytes
	}
	var hdr [wireHeaderBytes]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return "", nil, err
	}
	if hdr[0] != wireMagic[0] || hdr[1] != wireMagic[1] || hdr[2] != wireMagic[2] || hdr[3] != wireMagic[3] {
		return "", nil, fmt.Errorf("%w: invalid magic %q", ErrCorruptFrame, hdr[0:4])
	}
	if hdr[4] != wireVersion {
		return "", nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptFrame, hdr[4])
	}
	groupKeyLen := int(binary.BigEndian.Uint16(hdr[5:7]))
	payloadLen := int(binary.BigEndian.Uint32(hdr[7:11]))
	if groupKeyLen > MaxGroupKeyBytes {
		return "", nil, fmt.Errorf("%w: groupKey length %d > %d", ErrFrameTooLarge, groupKeyLen, MaxGroupKeyBytes)
	}
	if payloadLen < 0 || payloadLen > maxFrameBytes {
		return "", nil, fmt.Errorf("%w: payload length %d > %d", ErrFrameTooLarge, payloadLen, maxFrameBytes)
	}

	need := groupKeyLen + payloadLen + wireChecksumBytes
	var bodyAndCRC []byte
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
		bodyAndCRC = make([]byte, need)
	}
	if _, err := io.ReadFull(r, bodyAndCRC); err != nil {
		return "", nil, err
	}

	bodyLen := groupKeyLen + payloadLen
	wantCRC := binary.BigEndian.Uint32(bodyAndCRC[bodyLen:])
	gotCRC := crc32.Update(crc32.Checksum(hdr[:], castagnoliTable), castagnoliTable, bodyAndCRC[:bodyLen])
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

	msg := &raftpb.Message{}
	if err := proto.Unmarshal(bodyAndCRC[groupKeyLen:bodyLen], msg); err != nil {
		return "", nil, fmt.Errorf("%w: unmarshal raft message: %v", ErrCorruptFrame, err)
	}
	return groupKey, msg, nil
}
