package rexconn

import (
	"os"
	"testing"
	"time"
)

// TestSnapshotDecodeFile decodes a saved GHOSTSNP stream offline.
func TestSnapshotDecodeFile(t *testing.T) {
	path := os.Getenv("SNAP_FILE")
	if path == "" {
		t.Skip("SNAP_FILE unset")
	}
	lib := os.Getenv("GHOSTTY_LIB")
	if lib == "" {
		t.Skip("GHOSTTY_LIB unset")
	}
	if err := ghosttyLoad(lib); err != nil {
		t.Fatalf("load: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	off := 0
	done := make(chan struct{})
	var vt, rest []byte
	var used int
	var derr error
	go func() {
		defer close(done)
		vt, rest, used, derr = snapshotVT(func(p []byte) int {
			if off >= len(data) {
				return 0
			}
			n := copy(p, data[off:])
			off += n
			return n
		})
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("decode hung after %d bytes pulled", off)
	}
	if derr != nil {
		t.Fatalf("decode: %v", derr)
	}
	t.Logf("used=%d rest=%d vt=%d", used, len(rest), len(vt))
	if len(vt) == 0 {
		t.Fatal("empty vt")
	}
	t.Logf("vt head: %q", vt[:min(200, len(vt))])
	t.Logf("rest head: %q", rest[:min(120, len(rest))])
}
