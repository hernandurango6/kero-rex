package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/plugins/terminal"

	"kero/internal/proto"
	"kero/internal/rexconn"
)

// TestServeRexAttach exercises the rex attach path end to end: a real
// TerminalStream served over the kero attach protocol on a net.Pipe,
// driven by a client that speaks Hello/Welcome/frames.
func TestServeRexAttach(t *testing.T) {
	ep := rexconn.ResolveEndpoint()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	libPath, err := terminal.LibraryPath()
	if err != nil {
		t.Skipf("libghostty-vt not resolvable: %v", err)
	}
	rexconn.GhosttyLibraryPath = func() (string, error) { return libPath, nil }

	// Reachability probe.
	probe, err := rexconn.DialContext(ctx, ep, rexconn.Options{Name: "kero-attach-test"})
	if err != nil {
		t.Skipf("rex server not reachable: %v", err)
	}
	defer probe.Close()

	created, err := probe.SessionCreate(ctx, "w3-attach-test", []rexconn.CreateWindow{{
		Layout: json.RawMessage(`{"block":{"flavor":"com.superlogical.terminal.shell"}}`),
	}})
	if err != nil {
		t.Fatalf("session.create: %v", err)
	}
	sid, bid := created.SessionID, created.InitialWindows[0].BlockIDs[0]
	defer func() {
		cctx, cc := context.WithTimeout(context.Background(), 10*time.Second)
		defer cc()
		_ = probe.SessionDestroy(cctx, sid)
	}()

	st, err := rexStreamOpen(ctx, ep, sid, bid)
	if err != nil {
		t.Fatalf("rexStreamOpen: %v", err)
	}

	d := &Daemon{log: log.New(io.Discard, "", 0)}
	srv, cli := net.Pipe()
	defer cli.Close()
	// serveHello reads the Hello line before dispatching; do the same.
	go func() {
		br := bufio.NewReader(srv)
		var hello proto.Hello
		if err := json.NewDecoder(br).Decode(&hello); err != nil {
			return
		}
		d.serveRexAttach(srv, br, hello, proto.Welcome{}, st, proto.Pane{ID: sid})
	}()

	// Client: Hello → Welcome.
	cli.SetDeadline(time.Now().Add(10 * time.Second))
	if err := json.NewEncoder(cli).Encode(proto.Hello{Kind: "attach", Version: proto.Version, Session: sid}); err != nil {
		t.Fatalf("hello: %v", err)
	}
	br := bufio.NewReader(cli)
	var welcome proto.Welcome
	if err := json.NewDecoder(br).Decode(&welcome); err != nil {
		t.Fatalf("welcome: %v", err)
	}
	if welcome.Error != "" {
		t.Fatalf("welcome error: %s", welcome.Error)
	}
	if welcome.Cols <= 0 || welcome.Rows <= 0 {
		t.Fatalf("welcome size %dx%d", welcome.Cols, welcome.Rows)
	}

	// Frames until the snapshot's VT arrives.
	var snapshot []byte
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(string(snapshot), "\x1b[") && time.Now().Before(deadline) {
		kind, payload, err := proto.ReadFrame(br)
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		if kind == proto.FrameOutput {
			snapshot = append(snapshot, payload...)
		}
	}
	if len(snapshot) == 0 {
		t.Fatal("no FrameOutput snapshot")
	}
	if strings.Contains(string(snapshot), "GHOSTSNP") || strings.Contains(string(snapshot), "rex1;") {
		t.Fatal("snapshot leaked raw stream bytes")
	}

	// Type a command and read its output back.
	marker := "W3-ATTACH-" + time.Now().Format("150405")
	if err := proto.WriteFrame(cli, proto.FrameInput, []byte("echo " + marker + "-$((9*9))\r")); err != nil {
		t.Fatalf("write frame: %v", err)
	}
	var out []byte
	deadline = time.Now().Add(10 * time.Second)
	for !strings.Contains(string(out), marker+"-81") && time.Now().Before(deadline) {
		kind, payload, err := proto.ReadFrame(br)
		if err != nil {
			t.Fatalf("read frame 2: %v", err)
		}
		if kind == proto.FrameOutput {
			out = append(out, payload...)
		}
	}
	if !strings.Contains(string(out), marker+"-81") {
		t.Fatalf("command output missing; got %d bytes: %q", len(out), out[:min(300, len(out))])
	}
	if strings.Contains(string(out), "rex1;") {
		t.Fatal("APC leaked into FrameOutput")
	}
}
