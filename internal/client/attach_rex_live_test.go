package client

import (
	"os"
	"strings"
	"testing"
	"time"
)

// TestRexAttachLive exercises the full interactive attach path against a
// running kerod whose panes live on a rex server: Attach opens the block's
// data stream (snapshot as VT), Write types into it, ResizePixels resizes,
// and the command's output streams back. It needs KERO_SOCKET and
// REX_SERVER pointing at live daemons and a pane id in KERO_ATTACH_PANE.
//
//	KERO_SOCKET=/tmp/kero-e2e-home/kerod.sock \
//	REX_SERVER=unix:///run/user/1000/rex/server.sock \
//	KERO_ATTACH_PANE=block:... go test -run TestRexAttachLive ./internal/client/
func TestRexAttachLive(t *testing.T) {
	pane := os.Getenv("KERO_ATTACH_PANE")
	if pane == "" {
		t.Skip("KERO_ATTACH_PANE not set")
	}

	st, err := Attach(pane)
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer st.Close()

	if st.Welcome.Error != "" {
		t.Fatalf("welcome error: %s", st.Welcome.Error)
	}
	if st.Welcome.Cols <= 0 || st.Welcome.Rows <= 0 {
		t.Fatalf("welcome size %dx%d", st.Welcome.Cols, st.Welcome.Rows)
	}
	t.Logf("attached %s at %dx%d", pane, st.Welcome.Cols, st.Welcome.Rows)

	// The first output is the GHOSTSNP snapshot decoded to VT: restoring
	// escape sequences, never the raw snapshot or APC control bytes.
	buf := make([]byte, 32<<10)
	var snap []byte
	deadline := time.Now().Add(15 * time.Second)
	for !strings.Contains(string(snap), "\x1b[") && time.Now().Before(deadline) {
		n, err := st.Read(buf)
		if n > 0 {
			snap = append(snap, buf[:n]...)
		}
		if err != nil {
			t.Fatalf("read snapshot: %v", err)
		}
	}
	if len(snap) == 0 {
		t.Fatal("no snapshot output")
	}
	if strings.Contains(string(snap), "GHOSTSNP") || strings.Contains(string(snap), "rex1;") {
		t.Fatalf("snapshot leaked raw bytes: %q", snap[:min(120, len(snap))])
	}
	t.Logf("snapshot: %d bytes of VT", len(snap))

	// Resize exercises FrameResize -> terminal.resize block method.
	if err := st.ResizePixels(100, 30, 0, 0); err != nil {
		t.Fatalf("ResizePixels: %v", err)
	}

	// Type a command; the echo and its output stream back as live output.
	marker := "ATTACH-E2E-" + time.Now().Format("150405")
	if _, err := st.Write([]byte("echo " + marker + "-$((7*8))\r")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	var out []byte
	deadline = time.Now().Add(15 * time.Second)
	for !strings.Contains(string(out), marker+"-56") && time.Now().Before(deadline) {
		n, err := st.Read(buf)
		if n > 0 {
			out = append(out, buf[:n]...)
		}
		if err != nil {
			t.Fatalf("read output: %v", err)
		}
	}
	if !strings.Contains(string(out), marker+"-56") {
		t.Fatalf("command output missing; got %d bytes: %q", len(out), out[:min(400, len(out))])
	}
	if strings.Contains(string(out), "rex1;") {
		t.Fatal("APC control leaked into output")
	}
	t.Logf("roundtrip ok: %s", marker+"-56")
}
