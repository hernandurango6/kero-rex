package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"kero/internal/proto"
	"kero/internal/rexconn"
)

// mockRex is a fake rex server implementing rexAPI for tests: it keeps
// sessions and terminal blocks, answers the methods the backend calls,
// and emits the events a real server would. It stands in for
// internal/rexconn until W1 lands.
type mockRex struct {
	mu       sync.Mutex
	sessions map[string]*mockSession
	blocks   map[string]*mockBlock // by block id
	order    []string
	nextSess int
	nextBlk  int
	nextWin  int
	events   chan rexconn.Event
	attached bool
	// commands records the shell argv each new block was created with, by
	// block id, so tests can check the kero environment it exports.
	commands map[string][]string
}

type mockSession struct {
	id    string
	label string
	view  *rexView
}

type mockBlock struct {
	sessionID string
	windowID  string
	creator   string
	label     string
	// terminal state the tests drive
	title      string
	pwd        string
	process    string
	cols, rows int
	status     proto.Status
	exited     bool
}

func newMockRex() *mockRex {
	return &mockRex{
		sessions: map[string]*mockSession{},
		blocks:   map[string]*mockBlock{},
		events:   make(chan rexconn.Event, 64),
		commands: map[string][]string{},
	}
}

func (m *mockRex) Events() <-chan rexconn.Event { return m.events }
func (m *mockRex) Close() error                 { return nil }

// emit sends a server-level event.
func (m *mockRex) emit(ev rexconn.Event) {
	m.events <- ev
}

// emitTerminal sends a terminal block event in the unwrapped form
// rexconn.Event carries: Type "block_event" with Name/CreatorName/IDs set.
func (m *mockRex) emitTerminal(sessionID, blockID, name string, payload any) {
	p, _ := json.Marshal(payload)
	m.emit(rexconn.Event{
		Type: "block_event", SessionID: sessionID, BlockID: blockID,
		CreatorName: rexTerminalCreator, Name: name, Payload: p,
	})
}

func (m *mockRex) emitViewChanged(sessionID string) {
	m.emit(rexconn.Event{Type: "session_view_changed", SessionID: sessionID})
}

func (m *mockRex) Call(_ context.Context, method string, args any, out any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	// The real client leaves out==nil results undecoded; mirror that so a
	// method called for effect alone (attach_all) doesn't fail to unmarshal.
	if out == nil {
		out = new(json.RawMessage)
	}
	get := func(key string) string {
		if args == nil {
			return ""
		}
		b, _ := json.Marshal(args)
		var m2 map[string]any
		json.Unmarshal(b, &m2)
		if v, ok := m2[key].(string); ok {
			return v
		}
		return ""
	}
	switch method {
	case rexMethodSessionList:
		res := rexSessionListResult{}
		for _, id := range m.order {
			res.Sessions = append(res.Sessions, rexSessionSummary{SessionID: id, Label: m.sessions[id].label})
		}
		return json.Unmarshal(mustJSON(res), out)
	case rexMethodSessionView:
		sid := get("session_id")
		s, ok := m.sessions[sid]
		if !ok {
			return fmt.Errorf("no session %s", sid)
		}
		return json.Unmarshal(mustJSON(s.view), out)
	case rexMethodSessionCreate:
		m.nextSess++
		sid := fmt.Sprintf("session:mock-%d", m.nextSess)
		label := ""
		if args != nil {
			b, _ := json.Marshal(args)
			var a map[string]any
			json.Unmarshal(b, &a)
			label, _ = a["label"].(string)
		}
		// kero creates the session empty, then adds its window: the
		// session id is what the pane's KERO_SESSION needs.
		s := &mockSession{id: sid, label: label, view: &rexView{Revision: 1, SessionID: sid, Label: label}}
		m.sessions[sid] = s
		m.order = append(m.order, sid)
		return json.Unmarshal(mustJSON(map[string]any{"session_id": sid}), out)
	case rexMethodSessionNewWindow:
		sid := get("session_id")
		s, ok := m.sessions[sid]
		if !ok {
			return fmt.Errorf("no session %s", sid)
		}
		m.nextBlk++
		m.nextWin++
		bid := fmt.Sprintf("block:mock-%d", m.nextBlk)
		wid := fmt.Sprintf("window:mock-%d", m.nextWin)
		m.blocks[bid] = &mockBlock{sessionID: sid, windowID: wid, creator: rexTerminalCreator, status: proto.Idle}
		if cmd := blockCommand(args); cmd != nil {
			m.commands[bid] = cmd
		}
		s.view = m.buildView(sid, wid, bid)
		return json.Unmarshal(mustJSON(map[string]any{
			"window_id": wid, "block_ids": []string{bid}, "revision": 2,
		}), out)
	case rexMethodSessionNewSplit:
		sid := get("session_id")
		s, ok := m.sessions[sid]
		if !ok {
			return fmt.Errorf("no session %s", sid)
		}
		anchor := get("anchor_id")
		_ = anchor
		m.nextBlk++
		bid := fmt.Sprintf("block:mock-%d", m.nextBlk)
		// find the anchor's window
		var wid string
		for _, b := range m.blocks {
			if b.sessionID == sid {
				wid = b.windowID
				break
			}
		}
		m.blocks[bid] = &mockBlock{sessionID: sid, windowID: wid, creator: rexTerminalCreator, status: proto.Idle}
		if cmd := blockCommand(args); cmd != nil {
			m.commands[bid] = cmd
		}
		// rebuild view with both blocks
		var bids []string
		for id, b := range m.blocks {
			if b.sessionID == sid {
				bids = append(bids, id)
			}
		}
		s.view = m.buildViewMulti(sid, wid, bids)
		outJSON := map[string]any{"anchor_id": anchor, "block_ids": []string{bid}, "split_ids": []string{"split:1"}, "revision": 2}
		return json.Unmarshal(mustJSON(outJSON), out)
	case rexMethodBlockClose:
		bid := get("block_id")
		delete(m.blocks, bid)
		// rebuild owning session's view
		for _, s := range m.sessions {
			var bids []string
			var wid string
			for id, b := range m.blocks {
				if b.sessionID == s.id {
					bids = append(bids, id)
					wid = b.windowID
				}
			}
			if len(bids) > 0 {
				s.view = m.buildViewMulti(s.id, wid, bids)
			}
		}
		return nil
	case rexMethodSessionDestroy:
		sid := get("session_id")
		delete(m.sessions, sid)
		for i, id := range m.order {
			if id == sid {
				m.order = append(m.order[:i], m.order[i+1:]...)
				break
			}
		}
		for bid, b := range m.blocks {
			if b.sessionID == sid {
				delete(m.blocks, bid)
			}
		}
		return nil
	case rexMethodSessionFocusBlock:
		sid, bid := get("session_id"), get("block_id")
		if s, ok := m.sessions[sid]; ok && s.view != nil {
			for i := range s.view.Windows {
				s.view.Windows[i].FocusedBlockID = bid
			}
		}
		return nil
	case rexMethodSessionZoomBlock:
		sid, bid := get("session_id"), get("block_id")
		zoom := true
		if args != nil {
			b, _ := json.Marshal(args)
			var a map[string]any
			json.Unmarshal(b, &a)
			if z, ok := a["zoom"].(bool); ok {
				zoom = z
			}
		}
		if s, ok := m.sessions[sid]; ok && s.view != nil {
			for i := range s.view.Windows {
				if zoom {
					s.view.Windows[i].ZoomedBlockID = bid
				} else {
					s.view.Windows[i].ZoomedBlockID = ""
				}
			}
		}
		return nil
	case rexMethodSessionMove:
		return nil
	case rexMethodBlockMethod:
		sid, bid := get("session_id"), get("block_id")
		method := get("method")
		// args is nested under "args"
		var margs map[string]any
		if args != nil {
			b, _ := json.Marshal(args)
			var a map[string]any
			json.Unmarshal(b, &a)
			if v, ok := a["args"].(map[string]any); ok {
				margs = v
			}
		}
		blk, ok := m.blocks[bid]
		if !ok {
			return fmt.Errorf("no block %s", bid)
		}
		_ = sid
		switch {
		case strings.HasSuffix(method, ".write") || method == "write":
			data, _ := margs["data"].(string)
			_ = data
			return json.Unmarshal(mustJSON(map[string]any{"bytes_written": len(data)}), out)
		case strings.HasSuffix(method, ".format") || method == "format":
			content := fmt.Sprintf("mock screen for %s\n", blk.label)
			return json.Unmarshal(mustJSON(map[string]any{"content": content}), out)
		case strings.HasSuffix(method, ".pwd") || method == "pwd":
			return json.Unmarshal(mustJSON(map[string]any{"pwd": blk.pwd}), out)
		case strings.HasSuffix(method, ".title") || method == "title":
			return json.Unmarshal(mustJSON(map[string]any{"title": blk.title}), out)
		case strings.HasSuffix(method, ".size") || method == "size":
			cols, rows := blk.cols, blk.rows
			if cols == 0 {
				cols = 120
			}
			if rows == 0 {
				rows = 36
			}
			return json.Unmarshal(mustJSON(map[string]any{
				"columns": cols, "rows": rows,
				"cell_width_px": 8, "cell_height_px": 16, "owner": nil, "desired": []any{},
			}), out)
		case strings.HasSuffix(method, ".process") || method == "process":
			var fg any
			if blk.process != "" {
				fg = map[string]any{"name": blk.process, "cwd": blk.pwd, "pid": 1}
			}
			return json.Unmarshal(mustJSON(map[string]any{
				"last_exit": nil, "child": nil, "foreground": fg, "ancestors": nil,
			}), out)
		}
		return json.Unmarshal(mustJSON(map[string]any{}), out)
	case rexMethodSessionAttachAll:
		m.attached = true
		res := rexSessionListResult{}
		for _, id := range m.order {
			res.Sessions = append(res.Sessions, rexSessionSummary{SessionID: id, Label: m.sessions[id].label})
		}
		return json.Unmarshal(mustJSON(map[string]any{"sessions": res.Sessions}), out)
	}
	return fmt.Errorf("mock rex: unhandled method %s", method)
}

// blockCommand pulls the argv a layout's block options carry, the command
// rex would run for it. It reads args["layout"]["block"]["options"]
// ["command"], which is how kero passes the env-exporting wrapper.
func blockCommand(args any) []string {
	if args == nil {
		return nil
	}
	b, _ := json.Marshal(args)
	var a struct {
		Layout struct {
			Block struct {
				Options struct {
					Command []string `json:"command"`
				} `json:"options"`
			} `json:"block"`
		} `json:"layout"`
	}
	if json.Unmarshal(b, &a) != nil {
		return nil
	}
	return a.Layout.Block.Options.Command
}

// buildView builds a single-window view with the given blocks side by side.
func (m *mockRex) buildView(sid, wid string, bid string) *rexView {
	return m.buildViewMulti(sid, wid, []string{bid})
}

func (m *mockRex) buildViewMulti(sid, wid string, bids []string) *rexView {
	blocks := []rexBlockInfo{}
	var layout *rexLayoutNode
	if len(bids) == 1 {
		layout = &rexLayoutNode{Rect: []float64{0, 0, 1, 1}, Block: bids[0]}
	} else {
		// split horizontally
		layout = &rexLayoutNode{
			Rect: []float64{0, 0, 1, 1},
			Split: &rexSplit{
				SplitID: "split:" + sid, Direction: "horizontal", Ratio: 0.5,
				Before: &rexLayoutNode{Rect: []float64{0, 0, 0.5, 1}, Block: bids[0]},
				After:  &rexLayoutNode{Rect: []float64{0.5, 0, 0.5, 1}, Block: bids[1]},
			},
		}
	}
	for _, bid := range bids {
		if b, ok := m.blocks[bid]; ok {
			blocks = append(blocks, rexBlockInfo{BlockID: bid, CreatorName: b.creator, WindowID: wid})
		}
	}
	focus := ""
	if len(bids) > 0 {
		focus = bids[0]
	}
	return &rexView{
		Revision: 1, SessionID: sid, Label: m.sessions[sid].label,
		ActiveWindowID: wid,
		Windows: []rexWindow{{
			WindowID: wid, FocusedBlockID: focus,
			Layers: []rexLayer{{LayerID: "layer:1", Kind: "tiled", Layout: layout, Blocks: blocks}},
		}},
	}
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

// newTestDaemonWithRex builds a Daemon wired to a mock rex backend.
func newTestDaemonWithRex(t *testing.T) (*Daemon, *mockRex) {
	t.Helper()
	dir := t.TempDir()
	d := &Daemon{
		dir: dir, started: time.Now(), log: log.New(io.Discard, "", 0),
		subs:     map[*controlConn]struct{}{},
		watchers: map[*controlConn]struct{}{},
		clients:  map[*proto.ClientInfo]struct{}{},
		panes:    map[string]*pane{},
		changeCh: make(chan struct{}, 1),
		saveCh:   make(chan struct{}, 1),
		quit:     make(chan struct{}),
		idleAt:   time.Now(),
	}
	empty := ""
	d.viewed.Store(&empty)
	mr := newMockRex()
	b, err := newRexBackend(d, mr)
	if err != nil {
		t.Fatalf("newRexBackend: %v", err)
	}
	d.rex = b
	return d, mr
}

func TestRexCreateSessionAppearsInState(t *testing.T) {
	d, mr := newTestDaemonWithRex(t)
	sess, err := d.create(proto.CreateParams{Name: "work", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if sess.ID == "" {
		t.Fatal("no session id")
	}
	if !strings.HasPrefix(sess.ID, "session:") {
		t.Fatalf("session id %q is not a rex id", sess.ID)
	}
	if len(sess.Panes) != 1 {
		t.Fatalf("want 1 pane, got %d", len(sess.Panes))
	}
	if !strings.HasPrefix(sess.Panes[0].ID, "block:") {
		t.Fatalf("pane id %q is not a rex block id", sess.Panes[0].ID)
	}
	// state() should list it.
	st := d.state()
	if len(st.Sessions) != 1 || st.Sessions[0].ID != sess.ID {
		t.Fatalf("state sessions = %+v", st.Sessions)
	}
	_ = mr
}

func TestRexSplitAddsPane(t *testing.T) {
	d, _ := newTestDaemonWithRex(t)
	sess, err := d.create(proto.CreateParams{Name: "work", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	paneID := sess.Panes[0].ID
	sess2, err := d.create(proto.CreateParams{Split: paneID, Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if len(sess2.Panes) != 2 {
		t.Fatalf("want 2 panes after split, got %d", len(sess2.Panes))
	}
}

func TestRexTerminalEventsUpdatePane(t *testing.T) {
	d, mr := newTestDaemonWithRex(t)
	sess, err := d.create(proto.CreateParams{Name: "work", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	sid, bid := sess.ID, sess.Panes[0].ID
	// Simulate events the way the server sends them.
	mr.emitTerminal(sid, bid, "title_changed", map[string]any{"title": "build"})
	mr.emitTerminal(sid, bid, "pwd_changed", map[string]any{"pwd": "file:///home/u/proj"})
	mr.emitTerminal(sid, bid, "process_changed", map[string]any{"foreground": map[string]any{"name": "claude", "cwd": "/home/u/proj", "pid": 1}})
	mr.emitTerminal(sid, bid, "program_status_changed", map[string]any{
		"id": "", "reason": "report",
		"record": map[string]any{"state": "working", "app": "claude", "msg": "editing"},
	})
	// Let the event loop... there is none in test; call handleEvent directly.
	for i := 0; i < 4; i++ {
		ev := <-mr.events
		d.rex.handleEvent(ev)
	}
	pn, ok := d.panes[bid]
	if !ok {
		t.Fatal("pane not in d.panes")
	}
	pn.mu.Lock()
	got := pn.info
	pn.mu.Unlock()
	if got.Title != "build" {
		t.Fatalf("title = %q", got.Title)
	}
	if got.Dir != "/home/u/proj" {
		t.Fatalf("dir = %q", got.Dir)
	}
	if got.Process != "claude" {
		t.Fatalf("process = %q", got.Process)
	}
	if got.Agent != "claude" {
		t.Fatalf("agent = %q", got.Agent)
	}
	if got.Status != proto.Working {
		t.Fatalf("status = %q, want working", got.Status)
	}
}

func TestRexCloseSession(t *testing.T) {
	d, _ := newTestDaemonWithRex(t)
	sess, err := d.create(proto.CreateParams{Name: "work", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := d.removeSession(sess.ID); err != nil {
		t.Fatalf("removeSession: %v", err)
	}
	if len(d.state().Sessions) != 0 {
		t.Fatalf("sessions after close = %+v", d.state().Sessions)
	}
}

// TestRexPaneEnvInjection checks that the command rex runs for a kero pane
// exports the kero environment: KERO_SESSION is the rex session's id,
// KERO_PANE is the block's own $REX_BLOCK (expanded inside its shell, not a
// literal), and KERO_SOCKET points at kerod. It is the contract programs
// and `kero` itself rely on inside the pane.
func TestRexPaneEnvInjection(t *testing.T) {
	d, mr := newTestDaemonWithRex(t)
	sess, err := d.create(proto.CreateParams{Name: "work", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	bid := sess.Panes[0].ID
	cmd, ok := mr.commands[bid]
	if !ok || len(cmd) == 0 {
		t.Fatalf("no command recorded for block %s", bid)
	}
	// The wrapper is [shell, "-c", script]; the script holds the exports.
	if len(cmd) != 3 || cmd[1] != "-c" {
		t.Fatalf("command argv = %v, want [shell -c script]", cmd)
	}
	script := cmd[2]
	for _, want := range []string{
		"export KERO_SESSION=" + sess.ID,
		"KERO_PANE=",
		"KERO_SOCKET=",
		"TERM_PROGRAM=ghostty",
		"LC_TERMINAL=kero",
		"exec ",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("script missing %q:\n%s", want, script)
		}
	}
	// KERO_PANE must expand the block's own id, not be a fixed literal.
	if !strings.Contains(script, `KERO_PANE="$REX_BLOCK"`) {
		t.Errorf("KERO_PANE is not $REX_BLOCK:\n%s", script)
	}
}
