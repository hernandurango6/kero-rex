package rexconn

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

// testEndpoint returns the endpoint to test against: REX_SERVER if set,
// else the local default. Tests skip when the server isn't reachable.
func testEndpoint(t *testing.T) string {
	t.Helper()
	ep := os.Getenv("REX_SERVER")
	if ep == "" {
		ep = DefaultEndpoint
	}
	return ep
}

func dialTest(t *testing.T) *Client {
	t.Helper()
	ep := testEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := DialContext(ctx, ep, Options{
		Name:    "kero-test",
		Version: "test",
		Kind:    "cli",
	})
	if err != nil {
		t.Skipf("rex server not reachable at %s: %v", ep, err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestParseEndpoint(t *testing.T) {
	cases := []struct {
		in   string
		want Endpoint
		err  bool
	}{
		{"unix:///run/user/1000/rex/server.sock", Endpoint{Scheme: "unix", Path: "/run/user/1000/rex/server.sock"}, false},
		{"/run/user/1000/rex/server.sock", Endpoint{Scheme: "unix", Path: "/run/user/1000/rex/server.sock"}, false},
		{"tcp://localhost:7777", Endpoint{Scheme: "tcp", Host: "localhost", Port: "7777"}, false},
		{"ws://example.com:9000/api", Endpoint{Scheme: "ws", Host: "example.com", Port: "9000", Path: "/api"}, false},
		{"wss://example.com", Endpoint{Scheme: "wss", Host: "example.com", Port: "443"}, false},
		{"", Endpoint{}, true},
		{"http://x", Endpoint{}, true},
		{"unix://", Endpoint{}, true},
	}
	for _, tc := range cases {
		got, err := ParseEndpoint(tc.in)
		if tc.err {
			if err == nil {
				t.Errorf("ParseEndpoint(%q) = %+v, want error", tc.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseEndpoint(%q): %v", tc.in, err)
			continue
		}
		if *got != tc.want {
			t.Errorf("ParseEndpoint(%q) = %+v, want %+v", tc.in, *got, tc.want)
		}
	}
}

func TestDialAndVersion(t *testing.T) {
	c := dialTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	w := c.Welcome()
	if w == nil {
		t.Fatal("no welcome")
	}
	if w.Protocol != ControlProtocol {
		t.Errorf("protocol = %q, want %q", w.Protocol, ControlProtocol)
	}
	if w.ClientID == "" {
		t.Error("welcome has no client id")
	}
	if w.ReconnectToken == "" {
		t.Error("welcome has no reconnect token")
	}

	v, err := c.ServerVersion(ctx)
	if err != nil {
		t.Fatalf("server.version: %v", err)
	}
	if v["rex_version"] == nil {
		t.Errorf("server.version result missing rex_version: %v", v)
	}
}

func TestCallError(t *testing.T) {
	c := dialTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Unknown method must produce a typed API error.
	err := c.Call(ctx, "no.such.method", nil, nil)
	if err == nil {
		t.Fatal("expected error for unknown method")
	}
	e, ok := APIError(err)
	if !ok {
		t.Fatalf("error is not an APIError: %T %v", err, err)
	}
	if e.Code != "method_not_found" && e.Code != "not_found" {
		t.Errorf("code = %q, want method_not_found/not_found", e.Code)
	}
}

func TestSessionLifecycle(t *testing.T) {
	c := dialTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Create a session with one shell block.
	layout := json.RawMessage(`{"block":{"flavor":"com.superlogical.terminal.shell"}}`)
	created, err := c.SessionCreate(ctx, "krxtest-lifecycle", []CreateWindow{{Layout: layout}})
	if err != nil {
		t.Fatalf("session.create: %v", err)
	}
	if created.SessionID == "" {
		t.Fatal("session.create returned no session_id")
	}
	if len(created.InitialWindows) == 0 || len(created.InitialWindows[0].BlockIDs) == 0 {
		t.Fatalf("session.create returned no block ids: %+v", created)
	}
	sid := created.SessionID
	bid := created.InitialWindows[0].BlockIDs[0]
	defer c.SessionDestroy(context.Background(), sid)

	// Attach and write.
	if err := c.Attach(ctx, sid); err != nil {
		t.Fatalf("session.attach: %v", err)
	}
	if err := c.TerminalWrite(ctx, sid, bid, "echo KRX_$((20+22))\n"); err != nil {
		t.Fatalf("terminal.write: %v", err)
	}

	// Read the screen via the block format method.
	var screen struct {
		Content string `json:"content"`
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if err := c.BlockMethod(ctx, sid, bid, "format", map[string]any{"trim": true}, &screen); err != nil {
			t.Fatalf("format: %v", err)
		}
		if strings.Contains(screen.Content, "KRX_42") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("screen never showed KRX_42; last content:\n%s", screen.Content)
		}
		time.Sleep(200 * time.Millisecond)
	}

	// Events: attach_all (synchronous) then watch for session_destroyed.
	evts := c.Events()
	if err := c.AttachAll(ctx, "all"); err != nil {
		t.Fatalf("session.attach_all: %v", err)
	}

	// Destroy and expect session_destroyed event.
	if err := c.SessionDestroy(ctx, sid); err != nil {
		t.Fatalf("session.destroy: %v", err)
	}
	// Drain events looking for our session's destroyed event.
	found := false
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && !found {
		select {
		case ev, ok := <-evts:
			if !ok {
				t.Fatal("events channel closed early")
			}
			t.Logf("event: seq=%d type=%s session=%s raw=%s", ev.Seq, ev.Type, ev.SessionID, string(ev.Raw))
			if ev.SessionID == sid && strings.Contains(string(ev.Raw), "session_destroyed") {
				found = true
			}
		case <-time.After(500 * time.Millisecond):
		}
	}
	if !found {
		t.Error("did not see session_destroyed event for our session")
	}
}

func TestBootstrap(t *testing.T) {
	c := dialTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	b, err := c.Bootstrap(ctx, "session", nil)
	if err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	if b.ClientID == "" {
		t.Error("bootstrap returned no client_id")
	}
	if b.ServerStatus == nil {
		t.Error("bootstrap returned no server_status")
	}
	// selected_session is null or an object with session+view.
	if len(b.SelectedSession) > 0 && string(b.SelectedSession) != "null" {
		var sel struct {
			Session struct {
				SessionID string `json:"session_id"`
			} `json:"session"`
			View struct {
				Revision int64 `json:"revision"`
			} `json:"view"`
		}
		if err := json.Unmarshal(b.SelectedSession, &sel); err != nil {
			t.Errorf("selected_session doesn't parse: %v", err)
		} else if sel.Session.SessionID == "" {
			t.Error("selected_session has no session_id")
		}
	}
}

func TestSessionList(t *testing.T) {
	c := dialTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sessions, err := c.SessionList(ctx)
	if err != nil {
		t.Fatalf("session.list: %v", err)
	}
	for _, s := range sessions {
		if s.SessionID == "" {
			t.Error("session with empty id")
		}
	}
}

func TestDataConnectTicket(t *testing.T) {
	c := dialTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	layout := json.RawMessage(`{"block":{"flavor":"com.superlogical.terminal.shell"}}`)
	created, err := c.SessionCreate(ctx, "krxtest-dataconnect", []CreateWindow{{Layout: layout}})
	if err != nil {
		t.Fatalf("session.create: %v", err)
	}
	sid := created.SessionID
	bid := created.InitialWindows[0].BlockIDs[0]
	defer c.SessionDestroy(context.Background(), sid)

	if err := c.Attach(ctx, sid); err != nil {
		t.Fatalf("attach: %v", err)
	}

	ticket, err := c.DataConnect(ctx, sid, bid, "terminal", TerminalDataProtocol)
	if err != nil {
		t.Fatalf("data.connect: %v", err)
	}
	if ticket.Ticket == "" {
		t.Fatal("empty ticket")
	}
	if ticket.ExpiresInMillis <= 0 {
		t.Errorf("expires_in_ms = %d", ticket.ExpiresInMillis)
	}
}

func TestReconnectTokenResumes(t *testing.T) {
	// A client resumes only after an unclean disconnect (no close frame)
	// and only if the server kept it — i.e. it had an attachment or a
	// script. Give it attach_all first, then drop the socket.
	ep := testEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	c1, err := DialContext(ctx, ep, Options{
		Name: "kero-test", Kind: "cli",
		NoReconnect: true, PingInterval: -1,
	})
	if err != nil {
		t.Skipf("rex server not reachable: %v", err)
	}
	if err := c1.AttachAll(ctx, "session"); err != nil {
		t.Fatalf("attach_all: %v", err)
	}
	tok := c1.ReconnectToken()
	if tok == "" {
		t.Fatal("no reconnect token in welcome")
	}
	// Simulate a network drop: kill the underlying conn without a close
	// frame. CloseNow on the websocket does exactly that.
	if conn := c1.Conn(); conn != nil {
		conn.CloseNow()
	}
	// Wait for the client to notice and mark itself disconnected.
	time.Sleep(300 * time.Millisecond)
	c1.Close()

	c2, err := DialContext(ctx, ep, Options{
		Name: "kero-test", Kind: "cli",
		ReconnectToken: tok, NoReconnect: true,
	})
	if err != nil {
		t.Fatalf("redial: %v", err)
	}
	defer c2.Close()
	w := c2.Welcome()
	if w == nil {
		t.Fatal("no welcome on reconnect")
	}
	if !w.Resumed {
		t.Errorf("expected resumed=true, got %+v", w)
	}
	if w.ClientID != c1.Welcome().ClientID {
		t.Errorf("client id changed: %q -> %q", c1.Welcome().ClientID, w.ClientID)
	}
}
