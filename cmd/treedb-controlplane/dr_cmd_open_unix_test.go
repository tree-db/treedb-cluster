//go:build unix

package main

import (
	"bytes"
	"errors"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/tree-db/treedb-distributed/dr"
)

func TestDRRecover_NamedPipeConfigFailsClosedWithoutBlocking(t *testing.T) {
	fifoPath := filepath.Join(t.TempDir(), "dr.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}
	var out, errOut bytes.Buffer
	err := runDRRecoverWithIO([]string{"-config", fifoPath}, &out, &errOut)
	if !errors.Is(err, dr.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for FIFO -config, got %v", err)
	}
}
