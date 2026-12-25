package tcp

import (
	"bytes"
	"errors"
	"fmt"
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

func TestEncodeFramePooledAndReadScratch_NoAliasingAndPoolCap(t *testing.T) {
	// 1. Pooled small/medium/large frames + oversized frame (> 64 KiB, must NOT be pooled).
	sizes := []struct {
		payload    int
		wantPooled bool
	}{
		{payload: 64, wantPooled: true},
		{payload: 4096, wantPooled: true},
		{payload: 32768, wantPooled: true},
		{payload: maxPooledFrameBytes + 4096, wantPooled: false},
	}
	var scratch []byte
	var lastKey string
	for i, tc := range sizes {
		msg := benchmarkSampleRaftMessage(tc.payload)
		msg.Context = bytes.Repeat([]byte{byte('A' + i)}, 32)
		frame, err := encodeFramePooled("p1/e2", msg, DefaultMaxFrameBytes)
		if err != nil {
			t.Fatalf("encodeFramePooled(%d): %v", tc.payload, err)
		}
		if gotPooled := frame.pool != nil; gotPooled != tc.wantPooled {
			frame.release()
			t.Fatalf("payload=%d pooled=%v, want %v", tc.payload, gotPooled, tc.wantPooled)
		}
		gotKey, gotMsg, err := readFrameWithScratch(bytes.NewReader(frame.data), DefaultMaxFrameBytes, &scratch, &lastKey)
		frame.release()
		if err != nil {
			t.Fatalf("readFrameWithScratch(%d): %v", tc.payload, err)
		}
		if gotKey != "p1/e2" || len(gotMsg.GetEntries()) != 1 || len(gotMsg.GetEntries()[0].GetData()) != tc.payload {
			t.Fatalf("decoded mismatch for payload=%d: key=%q entries=%d", tc.payload, gotKey, len(gotMsg.GetEntries()))
		}
		if tc.wantPooled && cap(scratch) > maxPooledFrameBytes {
			t.Fatalf("scratch cap %d exceeded maxPooledFrameBytes %d", cap(scratch), maxPooledFrameBytes)
		}
	}

	// 2. Verify readFrameWithScratch never aliases previously decoded raftpb.Message slices.
	msg1 := benchmarkSampleRaftMessage(256)
	msg1.Context = bytes.Repeat([]byte("1"), 64)
	msg1.Entries[0].Data = bytes.Repeat([]byte("a"), 256)
	msg2 := benchmarkSampleRaftMessage(256)
	msg2.Context = bytes.Repeat([]byte("2"), 64)
	msg2.Entries[0].Data = bytes.Repeat([]byte("b"), 256)

	raw1, err := encodeFrame("p1/e2", msg1, DefaultMaxFrameBytes)
	if err != nil {
		t.Fatalf("encodeFrame(msg1): %v", err)
	}
	raw2, err := encodeFrame("p1/e2", msg2, DefaultMaxFrameBytes)
	if err != nil {
		t.Fatalf("encodeFrame(msg2): %v", err)
	}

	var sharedScratch []byte
	var cachedKey string
	k1, dec1, err := readFrameWithScratch(bytes.NewReader(raw1), DefaultMaxFrameBytes, &sharedScratch, &cachedKey)
	if err != nil {
		t.Fatalf("readFrameWithScratch(1): %v", err)
	}
	k2, dec2, err := readFrameWithScratch(bytes.NewReader(raw2), DefaultMaxFrameBytes, &sharedScratch, &cachedKey)
	if err != nil {
		t.Fatalf("readFrameWithScratch(2): %v", err)
	}
	if k1 != "p1/e2" || k2 != "p1/e2" {
		t.Fatalf("unexpected keys %q %q", k1, k2)
	}
	if !bytes.Equal(dec1.GetContext(), bytes.Repeat([]byte("1"), 64)) || !bytes.Equal(dec1.GetEntries()[0].GetData(), bytes.Repeat([]byte("a"), 256)) {
		t.Fatalf("dec1 was corrupted by subsequent readFrameWithScratch!")
	}
	if !bytes.Equal(dec2.GetContext(), bytes.Repeat([]byte("2"), 64)) || !bytes.Equal(dec2.GetEntries()[0].GetData(), bytes.Repeat([]byte("b"), 256)) {
		t.Fatalf("dec2 mismatch")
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

func benchmarkSampleRaftMessage(payloadBytes int) *raftpb.Message {
	payload := bytes.Repeat([]byte("x"), payloadBytes)
	return &raftpb.Message{
		Type:    raftpb.MsgApp.Enum(),
		From:    proto.Uint64(1),
		To:      proto.Uint64(2),
		Term:    proto.Uint64(7),
		Index:   proto.Uint64(42),
		LogTerm: proto.Uint64(7),
		Commit:  proto.Uint64(41),
		Entries: []*raftpb.Entry{
			{
				Term:  proto.Uint64(7),
				Index: proto.Uint64(43),
				Type:  raftpb.EntryNormal.Enum(),
				Data:  payload,
			},
		},
	}
}

func BenchmarkEncodeFrame(b *testing.B) {
	for _, payloadBytes := range []int{64, 1024, 16384} {
		msg := benchmarkSampleRaftMessage(payloadBytes)
		b.Run(fmt.Sprintf("payload=%d", payloadBytes), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(payloadBytes))
			for i := 0; i < b.N; i++ {
				buf, err := encodeFrame("p1/e2", msg, DefaultMaxFrameBytes)
				if err != nil {
					b.Fatalf("encodeFrame: %v", err)
				}
				if len(buf) == 0 {
					b.Fatal("empty frame")
				}
			}
		})
	}
}

func BenchmarkReadFrame(b *testing.B) {
	for _, payloadBytes := range []int{64, 1024, 16384} {
		msg := benchmarkSampleRaftMessage(payloadBytes)
		raw, err := encodeFrame("p1/e2", msg, DefaultMaxFrameBytes)
		if err != nil {
			b.Fatalf("encodeFrame: %v", err)
		}
		b.Run(fmt.Sprintf("payload=%d", payloadBytes), func(b *testing.B) {
			var rd bytes.Reader
			b.ReportAllocs()
			b.SetBytes(int64(payloadBytes))
			for i := 0; i < b.N; i++ {
				rd.Reset(raw)
				_, got, err := readFrame(&rd, DefaultMaxFrameBytes)
				if err != nil {
					b.Fatalf("readFrame: %v", err)
				}
				if got.GetIndex() != 42 {
					b.Fatalf("unexpected index %d", got.GetIndex())
				}
			}
		})
	}
}

func BenchmarkEncodeFramePooled(b *testing.B) {
	for _, payloadBytes := range []int{64, 1024, 16384} {
		msg := benchmarkSampleRaftMessage(payloadBytes)
		b.Run(fmt.Sprintf("payload=%d", payloadBytes), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(payloadBytes))
			for i := 0; i < b.N; i++ {
				f, err := encodeFramePooled("p1/e2", msg, DefaultMaxFrameBytes)
				if err != nil {
					b.Fatalf("encodeFramePooled: %v", err)
				}
				if len(f.data) == 0 {
					b.Fatal("empty frame")
				}
				f.release()
			}
		})
	}
}

func BenchmarkReadFrameScratch(b *testing.B) {
	for _, payloadBytes := range []int{64, 1024, 16384} {
		msg := benchmarkSampleRaftMessage(payloadBytes)
		raw, err := encodeFrame("p1/e2", msg, DefaultMaxFrameBytes)
		if err != nil {
			b.Fatalf("encodeFrame: %v", err)
		}
		b.Run(fmt.Sprintf("payload=%d", payloadBytes), func(b *testing.B) {
			var (
				rd      bytes.Reader
				scratch []byte
				lastKey string
			)
			b.ReportAllocs()
			b.SetBytes(int64(payloadBytes))
			for i := 0; i < b.N; i++ {
				rd.Reset(raw)
				_, got, err := readFrameWithScratch(&rd, DefaultMaxFrameBytes, &scratch, &lastKey)
				if err != nil {
					b.Fatalf("readFrameWithScratch: %v", err)
				}
				if got.GetIndex() != 42 {
					b.Fatalf("unexpected index %d", got.GetIndex())
				}
			}
		})
	}
}
