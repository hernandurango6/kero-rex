package rexconn

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/plugins/terminal"
)

// streamFixture creates a session with one shell block and opens a
// TerminalStream on it.
type streamFixture struct {
	client    *Client
	sessionID string
	blockID   string
	stream    *TerminalStream
}

func newStreamFixture(t *testing.T) *streamFixture {
	t.Helper()
	ep := testEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// The snapshot decoder needs libghostty-vt; skip when absent.
	libPath, err := terminal.LibraryPath()
	if err != nil {
		t.Skipf("libghostty-vt not resolvable: %v", err)
	}
	GhosttyLibraryPath = func() (string, error) { return libPath, nil }

	c, err := DialContext(ctx, ep, Options{Name: "kero-data-test", Version: "test", Kind: "cli"})
	if err != nil {
		t.Skipf("rex server not reachable at %s: %v", ep, err)
	}
	created, err := c.SessionCreate(ctx, "w3-data-test", []CreateWindow{{
		Layout: json.RawMessage(`{"block":{"flavor":"com.superlogical.terminal.shell"}}`),
	}})
	if err != nil {
		c.Close()
		t.Fatalf("session.create: %v", err)
	}
	if len(created.InitialWindows) == 0 || len(created.InitialWindows[0].BlockIDs) == 0 {
		c.Close()
		t.Fatalf("session.create: no blocks in %+v", created)
	}
	f := &streamFixture{
		client:    c,
		sessionID: created.SessionID,
		blockID:   created.InitialWindows[0].BlockIDs[0],
	}
	t.Cleanup(func() {
		if f.stream != nil {
			f.stream.Close()
		}
		cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ccancel()
		_ = c.SessionDestroy(cctx, f.sessionID)
		c.Close()
	})

	st, err := OpenTerminalStream(ctx, ep, f.sessionID, f.blockID, nil)
	if err != nil {
		t.Fatalf("OpenTerminalStream: %v", err)
	}
	f.stream = st
	return f
}

// streamReader pumps st.Read into a channel so tests can select with
// timeouts; Read itself blocks.
type streamReader struct {
	ch chan []byte
}

func newStreamReader(st *TerminalStream) *streamReader {
	r := &streamReader{ch: make(chan []byte, 256)}
	go func() {
		buf := make([]byte, 32<<10)
		for {
			n, err := st.Read(buf)
			if n > 0 {
				r.ch <- append([]byte(nil), buf[:n]...)
			}
			if err != nil {
				close(r.ch)
				return
			}
		}
	}()
	return r
}

// collect reads for d or until until appears in the accumulated bytes.
func (r *streamReader) collect(d time.Duration, until string) []byte {
	var all []byte
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if until != "" && strings.Contains(string(all), until) {
			return all
		}
		select {
		case b, ok := <-r.ch:
			if !ok {
				return all
			}
			all = append(all, b...)
		case <-time.After(200 * time.Millisecond):
		}
	}
	return all
}

func TestTerminalStreamLive(t *testing.T) {
	f := newStreamFixture(t)
	st := f.stream
	r := newStreamReader(st)

	// The snapshot arrives as restoring escape sequences, not GHOSTSNP.
	first := r.collect(10*time.Second, "")
	if len(first) == 0 {
		t.Fatal("no snapshot output")
	}
	if strings.Contains(string(first), "GHOSTSNP") || strings.Contains(string(first), "rex1;") {
		t.Fatalf("snapshot leaked raw bytes: %q", first[:min(80, len(first))])
	}
	if !strings.Contains(string(first), "\x1b[") {
		t.Fatalf("snapshot is not VT sequences: %q", first[:min(80, len(first))])
	}

	// Write and read the echo back as live output.
	marker := "W3-ECHO-" + time.Now().Format("150405")
	if _, err := st.Write([]byte("echo " + marker + "-$((6*7))\n")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	live := r.collect(10*time.Second, marker+"-42")
	if !strings.Contains(string(live), marker+"-42") {
		t.Fatalf("echo output missing; got %d bytes: %q", len(live), live[:min(200, len(live))])
	}
	if strings.Contains(string(live), "rex1;") {
		t.Fatalf("APC leaked into output: %q", live[:min(200, len(live))])
	}

	// Resize applies through the block method.
	if err := st.Resize(101, 31, 8, 16); err != nil {
		t.Fatalf("Resize: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		cols, rows, _, _, _, err := st.Size()
		if err == nil && cols == 101 && rows == 31 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("size did not become 101x31: %d x %d (%v)", cols, rows, err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Format returns scrollback text including our echo.
	txt, err := st.Format("text", true, false, 0)
	if err != nil {
		t.Fatalf("Format: %v", err)
	}
	if !strings.Contains(txt, marker) {
		t.Fatalf("format text missing marker:\n%s", txt[:min(400, len(txt))])
	}

	// Events saw the resize (earlier connect-time events may come first).
	found := false
	deadline = time.Now().Add(5 * time.Second)
	for !found && time.Now().Before(deadline) {
		select {
		case ev := <-st.Events():
			found = ev.Type == "resize" && ev.Cols == 101 && ev.Rows == 31
		case <-time.After(200 * time.Millisecond):
		}
	}
	if !found {
		t.Fatal("no resize event for 101x31")
	}

	// Close ends Read with EOF once drained.
	st.Close()
	deadline = time.Now().Add(3 * time.Second)
	for {
		select {
		case _, ok := <-r.ch:
			if !ok {
				return // reader saw EOF
			}
		case <-time.After(100 * time.Millisecond):
			if time.Now().After(deadline) {
				t.Fatal("Read did not end after Close")
			}
		}
	}
}

func TestTerminalStreamResume(t *testing.T) {
	f := newStreamFixture(t)
	st := f.stream
	r := newStreamReader(st)

	first := r.collect(10*time.Second, "")
	if len(first) == 0 {
		t.Fatal("no snapshot output")
	}

	// Kill the data connection abruptly; the pump should RESUME within
	// the grace window and continue the same stream — no new snapshot.
	st.mu.Lock()
	ws := st.ws
	st.mu.Unlock()
	if ws == nil {
		t.Fatal("no data connection yet")
	}
	if err := ws.CloseNow(); err != nil {
		t.Fatalf("kill data conn: %v", err)
	}

	// Output produced while the conn is down is buffered server-side
	// and delivered after the resume.
	marker := "W3-RESUME-" + time.Now().Format("150405")
	time.Sleep(500 * time.Millisecond)
	if _, err := st.Write([]byte("echo " + marker + "\n")); err != nil {
		t.Fatalf("Write after resume: %v", err)
	}
	live := r.collect(10*time.Second, marker)
	if !strings.Contains(string(live), marker) {
		t.Fatalf("no output after resume; got %d bytes: %q", len(live), live[:min(300, len(live))])
	}
	// A resumed stream continues mid-live-output: it must not replay the
	// snapshot's full restore dump.
	if len(live) > 4096 {
		t.Fatalf("suspicious large post-resume output (%d bytes), possible snapshot replay", len(live))
	}
}

func TestStreamParser(t *testing.T) {
	p := &streamParser{nonce: 42}

	// Plain bytes pass through.
	vt, ev := p.feed([]byte("hello "))
	if string(vt) != "hello " || len(ev) != 0 {
		t.Fatalf("plain feed: vt=%q ev=%v", vt, ev)
	}

	// A complete rex1 APC is lifted, its JSON becomes an event.
	apc := "\x1b_rex1;42;{\"type\":\"resize\",\"cols\":80,\"rows\":24}\x1b\\"
	vt, ev = p.feed([]byte("a" + apc + "b"))
	if string(vt) != "ab" {
		t.Fatalf("apc feed vt=%q", vt)
	}
	if len(ev) != 1 || ev[0].Type != "resize" || ev[0].Cols != 80 || ev[0].Rows != 24 {
		t.Fatalf("apc feed ev=%+v", ev)
	}

	// Wrong nonce passes through as ordinary bytes.
	vt, ev = p.feed([]byte("\x1b_rex1;7;{\"type\":\"resize\",\"cols\":1,\"rows\":1}\x1b\\"))
	if len(ev) != 0 || !strings.Contains(string(vt), "rex1;") {
		t.Fatalf("foreign apc: vt=%q ev=%v", vt, ev)
	}

	// An APC split across feeds is held, then completed.
	vt, ev = p.feed([]byte("x\x1b_rex1;42;{\"type\":\"child_exited\",\"exit_code\":3"))
	if string(vt) != "x" || len(ev) != 0 {
		t.Fatalf("partial apc: vt=%q ev=%v", vt, ev)
	}
	vt, ev = p.feed([]byte("}\x1b\\y"))
	if string(vt) != "y" || len(ev) != 1 || ev[0].ExitCode != 3 {
		t.Fatalf("completed apc: vt=%q ev=%+v", vt, ev)
	}

	// pos counts consumed bytes: everything fed minus held partials.
	p2 := &streamParser{nonce: 1}
	p2.feed([]byte("12345"))
	if p2.pos != 5 {
		t.Fatalf("pos=%d want 5", p2.pos)
	}
	p2.feed([]byte("\x1b_rex1;1;{}\x1b\\tail"))
	// 17 bytes fed, all processed (the unknown-type APC passes through).
	if p2.pos != 22 {
		t.Fatalf("pos=%d want 22", p2.pos)
	}
	// Held partial: feed a split prefix.
	p3 := &streamParser{nonce: 1}
	p3.feed([]byte("abc\x1b_rex"))
	if p3.pos != 3 {
		t.Fatalf("pos with partial=%d want 3", p3.pos)
	}
}
