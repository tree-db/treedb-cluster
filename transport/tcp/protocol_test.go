package tcp

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestFrameEncodeDecodeCorruptionAndBounds(t *testing.T) {
	msg := &raftpb.Message{
		Type:  raftpb.MsgApp.Enum(),
		From:  proto.Uint64(1),
		To:    proto.Uint64(2),
		Term:  proto.Uint64(7),
		Index: proto.Uint64(42),
	}
	raw, err := encodeFrame("p1/e2", msg, DefaultMaxFrameBytes)
	if err != nil {
		t.Fatalf("encodeFrame: %v", err)
	}

	gotGroup, gotMsg, err := readFrame(bytes.NewReader(raw), DefaultMaxFrameBytes)
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if gotGroup != "p1/e2" || gotMsg.GetFrom() != 1 || gotMsg.GetTo() != 2 || gotMsg.GetTerm() != 7 || gotMsg.GetIndex() != 42 {
		t.Fatalf("decoded mismatch: group=%q msg=%+v", gotGroup, gotMsg)
	}

	// Corrupt payload byte -> ErrCorruptFrame.
	corrupt := append([]byte(nil), raw...)
	corrupt[wireHeaderBytes+1] ^= 0xff
	if _, _, err := readFrame(bytes.NewReader(corrupt), DefaultMaxFrameBytes); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("readFrame(corrupt) err=%v, want ErrCorruptFrame", err)
	}

	// Oversized payload limit -> ErrFrameTooLarge before allocating body.
	if _, _, err := readFrame(bytes.NewReader(raw), 4); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("readFrame(oversized) err=%v, want ErrFrameTooLarge", err)
	}

	// Oversized groupKey -> ErrFrameTooLarge.
	if _, err := encodeFrame(strings.Repeat("a", MaxGroupKeyBytes+1), msg, DefaultMaxFrameBytes); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("encodeFrame(oversized groupKey) err=%v, want ErrFrameTooLarge", err)
	}
}

func TestValidateP2PKeyRejectsTraversalAndControlChars(t *testing.T) {
	bad := []string{
		"",
		"/leading",
		"a/../b",
		"../etc/passwd",
		"a/./b",
		"a//b",
		"a\\b",
		"a\x00b",
		"a\nb",
	}
	for _, k := range bad {
		if _, err := validateP2PKey(k); err == nil {
			t.Fatalf("validateP2PKey(%q) unexpectedly succeeded", k)
		}
	}
	if got, err := validateP2PKey("nos3/p1/snapshots/cut-1/meta.tar.zst"); err != nil || got != "nos3/p1/snapshots/cut-1/meta.tar.zst" {
		t.Fatalf("validateP2PKey(valid) = %q, %v", got, err)
	}
}
