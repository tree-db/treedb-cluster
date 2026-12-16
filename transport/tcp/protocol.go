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
)

var (
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrCorruptFrame indicates an invalid magic, version, or CRC32C checksum.
	ErrCorruptFrame = errors.New("tcp transport: corrupt frame")
	// ErrFrameTooLarge indicates a groupKey or payload exceeds configured bounds.
	ErrFrameTooLarge = errors.New("tcp transport: frame exceeds maximum size")
)

func encodeFrame(groupKey string, msg *raftpb.Message, maxFrameBytes int) ([]byte, error) {
	if msg == nil {
		return nil, errors.New("tcp transport: nil raft message")
	}
	if len(groupKey) > MaxGroupKeyBytes {
		return nil, fmt.Errorf("%w: groupKey length %d > %d", ErrFrameTooLarge, len(groupKey), MaxGroupKeyBytes)
	}
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultMaxFrameBytes
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("tcp transport: marshal raft message: %w", err)
	}
	if len(payload) > maxFrameBytes {
		return nil, fmt.Errorf("%w: payload length %d > %d", ErrFrameTooLarge, len(payload), maxFrameBytes)
	}

	total := wireHeaderBytes + len(groupKey) + len(payload) + wireChecksumBytes
	buf := make([]byte, total)
	copy(buf[0:4], wireMagic)
	buf[4] = wireVersion
	binary.BigEndian.PutUint16(buf[5:7], uint16(len(groupKey)))
	binary.BigEndian.PutUint32(buf[7:11], uint32(len(payload)))
	off := wireHeaderBytes
	off += copy(buf[off:], groupKey)
	off += copy(buf[off:], payload)
	sum := crc32.Checksum(buf[:off], castagnoliTable)
	binary.BigEndian.PutUint32(buf[off:off+wireChecksumBytes], sum)
	return buf, nil
}

func readFrame(r io.Reader, maxFrameBytes int) (string, *raftpb.Message, error) {
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultMaxFrameBytes
	}
	var hdr [wireHeaderBytes]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return "", nil, err
	}
	if string(hdr[0:4]) != wireMagic {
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

	bodyAndCRC := make([]byte, groupKeyLen+payloadLen+wireChecksumBytes)
	if _, err := io.ReadFull(r, bodyAndCRC); err != nil {
		return "", nil, err
	}

	bodyLen := groupKeyLen + payloadLen
	wantCRC := binary.BigEndian.Uint32(bodyAndCRC[bodyLen:])
	h := crc32.New(castagnoliTable)
	_, _ = h.Write(hdr[:])
	_, _ = h.Write(bodyAndCRC[:bodyLen])
	if gotCRC := h.Sum32(); gotCRC != wantCRC {
		return "", nil, fmt.Errorf("%w: crc32c mismatch (got 0x%08x want 0x%08x)", ErrCorruptFrame, gotCRC, wantCRC)
	}

	groupKey := string(bodyAndCRC[:groupKeyLen])
	msg := &raftpb.Message{}
	if err := proto.Unmarshal(bodyAndCRC[groupKeyLen:bodyLen], msg); err != nil {
		return "", nil, fmt.Errorf("%w: unmarshal raft message: %v", ErrCorruptFrame, err)
	}
	return groupKey, msg, nil
}
