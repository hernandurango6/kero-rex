//go:build linux || darwin

package daemon

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"kero/internal/proto"
	"kero/internal/rexconn"
)

// TestRexLiveEndToEnd exercises the real rex server: it creates a session
// the way the backend does (session.create then session.new_window with an
// env-exporting command), reads the block back, and checks the pane's
// environment and methods. It only runs when REX_LIVE=1 and a rex server is
// reachable; CI and ordinary `go test` skip it.
func TestRexLiveEndToEnd(t *testing.T) {
	if os.Getenv("REX_LIVE") != "1" {
		t.Skip("set REX_LIVE=1 to run against a live rex server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := rexconn.DialContext(ctx, rexconn.ResolveEndpoint(), rexconn.Options{Name: "kerod-test", Kind: "cli"})
	if err != nil {
		t.Skipf("no rex server: %v", err)
	}
	defer client.Close()

	// attach_all puts the connection in scope to call session and block
	// methods on every session and to receive every event — what the
	// backend's single control stream relies on.
	var attached struct {
		Sessions []rexSessionSummary `json:"sessions"`
	}
	if err := client.Call(ctx, rexMethodSessionAttachAll, map[string]any{"event_scope": "all"}, &attached); err != nil {
		t.Fatalf("session.attach_all: %v", err)
	}

	// Phase 1: create the session empty, get its id.
	var created struct {
		SessionID string `json:"session_id"`
	}
	if err := client.Call(ctx, rexMethodSessionCreate, map[string]any{"label": "kero-live-test"}, &created); err != nil {
		t.Fatalf("session.create: %v", err)
	}
	sid := created.SessionID
	defer client.Call(context.Background(), rexMethodSessionDestroy, map[string]any{"session_id": sid}, nil)
	if sid == "" {
		t.Fatal("no session_id")
	}

	// Phase 2: new_window with a terminal block running the env wrapper.
	d := &Daemon{dir: t.TempDir()}
	p := proto.CreateParams{Cols: 100, Rows: 30}
	layout := map[string]any{
		"block": map[string]any{
			"flavor":  rexTerminalFlavor,
			"options": rexTerminalOptions(d, p, t.TempDir(), sid),
		},
	}
	var win struct {
		BlockIDs []string `json:"block_ids"`
	}
	if err := client.Call(ctx, rexMethodSessionNewWindow, map[string]any{
		"session_id": sid, "layout": layout, "focus": true,
	}, &win); err != nil {
		t.Fatalf("session.new_window: %v", err)
	}
	if len(win.BlockIDs) == 0 {
		t.Fatal("no block created")
	}
	bid := win.BlockIDs[0]

	// block.method format/pwd/process/size should all answer. A method
	// with no arguments still wants args as an object, not null: omit the
	// key, which the server reads as {}.
	call := func(method string, args any, out any) {
		t.Helper()
		m := map[string]any{"session_id": sid, "block_id": bid, "method": method}
		if args != nil {
			m["args"] = args
		}
		if err := client.Call(ctx, rexMethodBlockMethod, m, out); err != nil {
			t.Fatalf("block.method %s: %v", method, err)
		}
	}
	var size struct {
		Columns int `json:"columns"`
		Rows    int `json:"rows"`
	}
	call("size", nil, &size)
	if size.Columns <= 0 || size.Rows <= 0 {
		t.Fatalf("size = %+v", size)
	}
	// The env wrapper exported KERO_SESSION=<sid>; ask the shell for it via
	// a command write is complex, so instead verify the block runs and the
	// session view lists it.
	var view rexView
	if err := client.Call(ctx, rexMethodSessionView, map[string]any{"session_id": sid}, &view); err != nil {
		t.Fatalf("session.view: %v", err)
	}
	found := false
	for _, w := range view.Windows {
		for _, l := range w.Layers {
			for _, bi := range l.Blocks {
				if bi.BlockID == bid && bi.CreatorName == rexTerminalCreator {
					found = true
				}
			}
		}
	}
	if !found {
		t.Fatalf("block %s not a terminal block in view: %+v", bid, view.Windows)
	}
	// write + format round-trip: type markers and read the screen. Both
	// KERO_SESSION (the rex session id) and KERO_PANE (the block's own
	// $REX_BLOCK, which rex sets in the block's environment) must expand.
	if err := client.Call(ctx, rexMethodBlockMethod, map[string]any{
		"session_id": sid, "block_id": bid,
		"method": "write", "args": map[string]any{"data": "echo KERO_LIVE_$KERO_SESSION,$KERO_PANE\n"},
	}, nil); err != nil {
		t.Fatalf("write: %v", err)
	}
	time.Sleep(500 * time.Millisecond)
	var fmtRes struct {
		Content string `json:"content"`
	}
	call("format", map[string]any{"format": "text", "trim": true}, &fmtRes)
	if !strings.Contains(fmtRes.Content, "KERO_LIVE_"+sid+","+bid) {
		t.Fatalf("screen does not show KERO_SESSION=%s,KERO_PANE=%s:\n%s", sid, bid, fmtRes.Content)
	}
}
