package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"kero/internal/build"
	"kero/internal/proto"
	"kero/internal/rexconn"

	"github.com/egoist/mygo/plugins/terminal"
)

// This file is the rex-backed core of kerod: it drives rex server through
// its control API and keeps the daemon's session/pane model — the same
// *session and *pane the rest of kerod already reads — filled from what
// rex reports. A kero session is one rex session with a single working
// window; a kero pane is one rex terminal block in it, and the kero ids
// are the rex ids (session:<uuid>, block:<uuid>).
//
// The wire contract is internal/rexconn's: a WebSocket client whose Call
// runs a server method and whose Events stream carries the server's
// events, already unwrapped (block_event carries Name, CreatorName,
// BlockID, SessionID). rexBackend holds a *rexconn.Client.

// rexAPI is the slice of rexconn.Client the backend uses, so a fake can
// stand in for tests. *rexconn.Client satisfies it.
type rexAPI interface {
	Call(ctx context.Context, method string, args, out any) error
	Events() <-chan rexconn.Event
	Close() error
}

// rex method names, as the server's API lists them.
const (
	rexMethodSessionList       = "session.list"
	rexMethodSessionView       = "session.view"
	rexMethodSessionCreate     = "session.create"
	rexMethodSessionDestroy    = "session.destroy"
	rexMethodSessionSetLabel   = "session.set_label"
	rexMethodSessionMove       = "session.move"
	rexMethodSessionNewSplit   = "session.new_split"
	rexMethodSessionNewWindow  = "session.new_window"
	rexMethodSessionAttachAll  = "session.attach_all"
	rexMethodSessionZoomBlock  = "session.zoom_block"
	rexMethodSessionFocusBlock = "session.focus_block"
	rexMethodSessionMoveBlock  = "session.move_block"
	rexMethodBlockClose        = "block.close"
	rexMethodBlockMethod       = "block.method"
	rexMethodBlockEvent        = "block.event"

	rexTerminalCreator = "com.superlogical.terminal"
	rexTerminalFlavor  = "com.superlogical.terminal.shell"
)

// rexBlock is a kero pane's handle on its rex terminal block: the block
// id and the engine that calls its methods. enriched marks that the
// one-time read of the block's pwd/size/title/process has run, so a pane
// reconcile doesn't ask again; it is guarded by the pane's mu.
type rexBlock struct {
	id       string // block:<uuid>
	enriched bool
}

// rexBackend multiplexes kero sessions and panes over a rex server. The
// daemon holds one; it is safe for the daemon's goroutines.
type rexBackend struct {
	d   *Daemon
	api rexAPI
	ctx context.Context

	// mu guards the caches below; d.mu guards sessions/panes themselves.
	mu     sync.Mutex
	views  map[string]*rexView // by session id, last session.view
	flavor string              // terminal flavor, cached from block_creator.list
}

// rex view types, mirroring session.view's result.
type rexLayoutNode struct {
	Rect  []float64 `json:"rect"`
	Block string    `json:"block_id"`
	Split *rexSplit `json:"split"`
}

type rexSplit struct {
	SplitID   string         `json:"split_id"`
	Direction string         `json:"direction"` // horizontal | vertical
	Ratio     float64        `json:"ratio"`
	Before    *rexLayoutNode `json:"before"`
	After     *rexLayoutNode `json:"after"`
}

type rexBlockInfo struct {
	BlockID     string `json:"block_id"`
	Label       string `json:"label"`
	CreatorName string `json:"creator_name"`
	Flavor      string `json:"flavor"`
	WindowID    string `json:"window_id"`
	Owner       string `json:"owner"`
}

type rexLayer struct {
	LayerID string         `json:"layer_id"`
	Kind    string         `json:"kind"` // tiled | floating
	Layout  *rexLayoutNode `json:"layout"`
	Blocks  []rexBlockInfo `json:"blocks"`
}

type rexWindow struct {
	WindowID         string     `json:"window_id"`
	Label            string     `json:"label"`
	FocusedBlockID   string     `json:"focused_block_id"`
	ZoomedBlockID    string     `json:"zoomed_block_id"`
	TiledZoomedBlock string     `json:"tiled_zoomed_block_id"`
	Layers           []rexLayer `json:"layers"`
}

type rexView struct {
	Revision       int64       `json:"revision"`
	SessionID      string      `json:"session_id"`
	Label          string      `json:"label"`
	ActiveWindowID string      `json:"active_window_id"`
	Windows        []rexWindow `json:"windows"`
}

type rexSessionSummary struct {
	SessionID string `json:"session_id"`
	Label     string `json:"label"`
}

type rexSessionListResult struct {
	Sessions []rexSessionSummary `json:"sessions"`
}

// newRexBackend wraps a connected rexAPI and puts the connection in
// attach_all scope: that is what lets one control stream call session and
// block methods on every session kerod multiplexes, and it is what streams
// every session's and block's events. It does not adopt the server's
// sessions yet — adoption reads the metadata kerod's restore() stashed, so
// it runs after restore; see adoptAll. The only things attach_all does not
// reach are data.connect and block ownership, which are the data plane's.
func newRexBackend(d *Daemon, api rexAPI) (*rexBackend, error) {
	b := &rexBackend{d: d, api: api, ctx: context.Background(), views: map[string]*rexView{}}
	if err := b.attachAll(); err != nil {
		return nil, err
	}
	return b, nil
}

// attachAll subscribes this connection to every session's events, with
// block events included: the scope "all" is the only one that carries
// block_event, which the pane's status, title and directory come from.
// rexconn reattaches on every reconnect through Options.OnConnect, since
// a new connection is subscribed to nothing until it asks again. It is
// idempotent, so newRexBackend calls it for the first connect and
// OnConnect again on each reconnect; the only things attach_all does not
// reach are data.connect and block ownership, the data plane's.
func (b *rexBackend) attachAll() error {
	return b.api.Call(b.ctx, rexMethodSessionAttachAll, map[string]any{"event_scope": "all"}, nil)
}

// adoptAll lists the sessions on the server and adopts each, so a kerod
// that just started sees what rex restored. It runs once, after restore()
// has stashed each session's saved metadata into d.rexMeta for adopt to
// apply.
func (b *rexBackend) adoptAll() {
	var list rexSessionListResult
	if err := b.api.Call(b.ctx, rexMethodSessionList, nil, &list); err != nil {
		b.d.log.Printf("rex session.list: %v", err)
		return
	}
	for _, s := range list.Sessions {
		b.adopt(s.SessionID)
	}
}

// adopt registers a rex session the backend didn't create and fetches
// its view, marking it restored (rex brought it back).
func (b *rexBackend) adopt(id string) {
	b.d.mu.Lock()
	if b.d.findSessionLocked(id) != nil {
		b.d.mu.Unlock()
		return
	}
	s := &session{id: id, restored: true, panes: []*pane{}, created: time.Now().UnixMilli()}
	s.rex = id
	// Apply the metadata the last kerod saved for this session, if any:
	// rex restored the blocks; kerod alone kept the name, project,
	// worktree and each pane's agent session and turn.
	if ss, ok := b.d.rexMeta[id]; ok {
		s.name, s.agentNamed = ss.Name, ss.AgentNamed
		s.project, s.created = ss.Project, ss.Created
		s.worktree = ss.Worktree
	}
	b.d.sessions = append(b.d.sessions, s)
	b.d.mu.Unlock()
	b.refreshView(id)
}

// refreshView pulls session.view and reconciles the session's panes and
// layout with what rex reports.
func (b *rexBackend) refreshView(id string) {
	var v rexView
	if err := b.api.Call(b.ctx, rexMethodSessionView, map[string]any{"session_id": id}, &v); err != nil {
		return
	}
	b.mu.Lock()
	b.views[id] = &v
	b.mu.Unlock()
	b.applyView(id, &v)
}

// applyView reconciles a session's panes and layout with a fresh view.
func (b *rexBackend) applyView(id string, v *rexView) {
	// Collect the terminal blocks in layout order and the focus/zoom.
	type blk struct {
		id    string
		wndID string
	}
	var order []blk
	focus, zoom := "", ""
	var layout *proto.Layout
	for _, w := range v.Windows {
		for _, l := range w.Layers {
			if l.Kind == "tiled" {
				if lay := rexNodeToLayout(l.Layout); lay != nil {
					layout = lay
				}
			}
			for _, bi := range l.Blocks {
				if bi.CreatorName != rexTerminalCreator {
					continue
				}
				order = append(order, blk{id: bi.BlockID, wndID: w.WindowID})
			}
		}
		if w.WindowID == v.ActiveWindowID || v.ActiveWindowID == "" {
			focus = w.FocusedBlockID
			if w.ZoomedBlockID != "" {
				zoom = w.ZoomedBlockID
			} else {
				zoom = w.TiledZoomedBlock
			}
		}
	}

	b.d.mu.Lock()
	s := b.d.findSessionLocked(id)
	if s == nil {
		b.d.mu.Unlock()
		return
	}
	s.focus, s.zoomed = focus, zoom
	if layout != nil {
		s.layout = layout
	}
	// Reconcile panes: keep existing, add new, drop gone.
	seen := map[string]bool{}
	for _, bl := range order {
		seen[bl.id] = true
		var pn *pane
		for _, p := range s.panes {
			if p.info.ID == bl.id {
				pn = p
				break
			}
		}
		if pn == nil {
			pn = b.newPaneLocked(s, bl.id, bl.wndID)
			s.panes = append(s.panes, pn)
			b.d.panes[bl.id] = pn
		}
	}
	kept := s.panes[:0]
	var gone []*pane
	for _, p := range s.panes {
		if seen[p.info.ID] {
			kept = append(kept, p)
		} else {
			delete(b.d.panes, p.info.ID)
			gone = append(gone, p)
		}
	}
	s.panes = kept
	b.d.mu.Unlock()
	// Close the panes rex dropped, outside the lock: it wakes those
	// waiting on them and frees what a client held.
	for _, p := range gone {
		p.close()
	}
	b.d.changed()
}

// newPaneLocked makes a pane for a rex block. d.mu is held.
func (b *rexBackend) newPaneLocked(s *session, blockID, windowID string) *pane {
	now := time.Now().UnixMilli()
	pn := &pane{
		d: b.d, sid: s.id,
		info: proto.Pane{
			ID: blockID, Status: proto.Idle, Progress: -1,
			Since: now, Created: now, Cols: 120, Rows: 36,
		},
		rex:     &rexBlock{id: blockID},
		records: map[string]proto.Record{},
		clients: map[*attachment]struct{}{},
		changed: make(chan struct{}),
	}
	// Restore what kerod alone kept of this pane: its agent's session to
	// resume conversations, and where its last turn started. The block
	// itself rex already runs.
	if ss, ok := b.d.rexMeta[s.id]; ok {
		for _, sp := range ss.Panes {
			if sp.ID == blockID {
				pn.info.AgentSession = sp.Agent
				pn.info.Turn = sp.Turn
				if sp.Created != 0 {
					pn.info.Created = sp.Created
				}
			}
		}
	}
	// session.view carries structure, not content: the pane's directory,
	// size, title and foreground program come from the block's own
	// methods and its terminal.* events. Read them once, off the lock.
	go b.enrichPane(pn)
	return pn
}

// enrichPane reads a new pane's block once — its reported directory, size,
// title and foreground process — into info, the fields session.view
// doesn't carry. terminal.* events keep them current after this; the read
// just covers the window before the first event lands. It is best-effort
// and runs once per pane.
func (b *rexBackend) enrichPane(pn *pane) {
	pn.mu.Lock()
	if pn.closed || pn.rex == nil || pn.rex.enriched {
		pn.mu.Unlock()
		return
	}
	pn.rex.enriched = true
	pn.mu.Unlock()

	// Each is independent; a block that doesn't answer one still answers
	// the rest. blockCall already names the session from the pane.
	var wg sync.WaitGroup
	fetch := func(method string, apply func(json.RawMessage)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := b.blockCall(pn.sid, pn.rex.id, method, nil)
			if err != nil {
				return
			}
			pn.mu.Lock()
			if !pn.closed {
				apply(out)
			}
			pn.mu.Unlock()
			b.d.changed()
		}()
	}
	// A field an event already filled is newer than this one-time read, so
	// each applies only while its field is still empty; size is the
	// exception, no event reports it.
	fetch("pwd", func(out json.RawMessage) {
		var r struct {
			Pwd string `json:"pwd"`
		}
		if json.Unmarshal(out, &r) == nil && pn.info.Dir == "" {
			pn.info.Dir = rexPwdToPath(r.Pwd)
		}
	})
	fetch("size", func(out json.RawMessage) {
		var r struct {
			Columns int `json:"columns"`
			Rows    int `json:"rows"`
		}
		if json.Unmarshal(out, &r) == nil && r.Columns > 0 && r.Rows > 0 {
			pn.info.Cols, pn.info.Rows = r.Columns, r.Rows
		}
	})
	fetch("title", func(out json.RawMessage) {
		var r struct {
			Title string `json:"title"`
		}
		if json.Unmarshal(out, &r) == nil && pn.info.Title == "" {
			pn.info.Title = r.Title
		}
	})
	fetch("process", func(out json.RawMessage) {
		var r struct {
			Foreground json.RawMessage `json:"foreground"`
		}
		if json.Unmarshal(out, &r) != nil {
			return
		}
		proc, agent, pdir := rexForeground(r.Foreground)
		if pn.info.Process == "" {
			pn.info.Process, pn.info.Agent = proc, agent
		}
		if pdir != "" && pn.info.ProcessDir == "" {
			pn.info.ProcessDir = pdir
		}
	})
	wg.Wait()
}

// --- lifecycle: the daemon's create/split/close route here ---

// create makes a kero session: one rex session, one window, one pane.
func (b *rexBackend) create(p proto.CreateParams) (proto.Session, error) {
	if p.Split != "" {
		return b.split(p)
	}
	dir, err := cleanPaneDir(p.Dir)
	if err != nil {
		return proto.Session{}, err
	}
	// Project resolution is the daemon's; it picks dir's project and
	// may set dir from it. Mirror create's project logic.
	b.d.mu.Lock()
	project := b.d.projectFor(p.Project, dir)
	if dir == "" {
		for _, pr := range b.d.projects {
			if pr.ID == project {
				dir = pr.Dir
			}
		}
	}
	b.d.mu.Unlock()
	var wt *proto.Worktree
	if p.Worktree != "" {
		if wt, err = b.d.addWorktree(dir, p.Worktree, p.Base); err != nil {
			return proto.Session{}, err
		}
		dir = wt.Path
	}

	// Two phases: session.create names the session and gives its id —
	// which the pane's KERO_SESSION needs — then session.new_window adds
	// the first block, its command exporting KERO_SESSION=<id> and
	// KERO_PANE=$REX_BLOCK.
	cargs := map[string]any{}
	if name := strings.TrimSpace(p.Name); name != "" {
		cargs["label"] = name
	}
	var created struct {
		SessionID string `json:"session_id"`
	}
	if err := b.api.Call(b.ctx, rexMethodSessionCreate, cargs, &created); err != nil {
		b.d.removeWorktree(wt)
		return proto.Session{}, fmt.Errorf("rex session.create: %w", err)
	}
	id := created.SessionID
	paneID, err := b.addFirstPane(id, p, dir)
	if err != nil {
		b.api.Call(b.ctx, rexMethodSessionDestroy, map[string]any{"session_id": id}, nil)
		b.d.removeWorktree(wt)
		return proto.Session{}, err
	}
	// Insert the session in the daemon's order, after p.After if given.
	b.d.mu.Lock()
	s := &session{
		id: id, project: project, name: strings.TrimSpace(p.Name),
		created: time.Now().UnixMilli(), worktree: wt, rex: id,
	}
	i := len(b.d.sessions)
	if p.After != "" {
		if after := b.d.findSessionLocked(p.After); after != nil {
			i = indexOfSession(b.d.sessions, after) + 1
		}
	}
	b.d.sessions = insertSession(b.d.sessions, i, s)
	// Make the pane for the first block.
	if paneID != "" {
		pn := b.newPaneLocked(s, paneID, "")
		s.panes = []*pane{pn}
		s.focus = paneID
		b.d.panes[paneID] = pn
	}
	info := b.d.sessionInfo(s)
	b.d.mu.Unlock()
	b.d.changed()
	b.refreshView(id)
	b.d.log.Printf("session %s created in %s (rex)", id, dir)
	return info, nil
}

// split adds a pane beside an existing one in the same rex session.
func (b *rexBackend) split(p proto.CreateParams) (proto.Session, error) {
	dir, err := cleanPaneDir(p.Dir)
	if err != nil {
		return proto.Session{}, err
	}
	anchorBlock, sessionID, err := b.resolveAnchor(p.Split)
	if err != nil {
		return proto.Session{}, err
	}
	direction := "horizontal"
	side := "after"
	switch p.Direction {
	case "down", "up":
		direction = "vertical"
	}
	if p.Direction == "left" || p.Direction == "up" {
		side = "before"
	}
	ratio := p.Ratio
	if ratio <= 0 || ratio >= 1 {
		ratio = 0.5
	}
	layout := map[string]any{
		"block": map[string]any{
			"flavor":  rexTerminalFlavor,
			"options": rexTerminalOptions(b.d, p, dir, sessionID),
		},
	}
	args := map[string]any{
		"session_id": sessionID, "anchor_id": anchorBlock,
		"direction": direction, "side": side, "ratio": ratio,
		"layout": layout, "focus": !p.KeepFocus,
	}
	var out struct {
		BlockIDs []string `json:"block_ids"`
	}
	if err := b.api.Call(b.ctx, rexMethodSessionNewSplit, args, &out); err != nil {
		return proto.Session{}, fmt.Errorf("rex session.new_split: %w", err)
	}
	b.refreshView(sessionID)
	info, err := b.d.sessionByID(sessionID)
	if err != nil {
		return proto.Session{}, err
	}
	if len(out.BlockIDs) > 0 {
		info.CreatedPane = out.BlockIDs[0]
	}
	return info, nil
}

// addFirstPane adds the session's first window and block and returns the
// new block's id. It is the second phase of create: the session id is
// already known, so the block's command can export KERO_SESSION=<id>.
func (b *rexBackend) addFirstPane(sessionID string, p proto.CreateParams, dir string) (string, error) {
	layout := map[string]any{
		"block": map[string]any{
			"flavor":  rexTerminalFlavor,
			"options": rexTerminalOptions(b.d, p, dir, sessionID),
		},
	}
	args := map[string]any{"session_id": sessionID, "layout": layout, "focus": true}
	var out struct {
		BlockIDs []string `json:"block_ids"`
	}
	if err := b.api.Call(b.ctx, rexMethodSessionNewWindow, args, &out); err != nil {
		return "", fmt.Errorf("rex session.new_window: %w", err)
	}
	if len(out.BlockIDs) == 0 {
		return "", errors.New("rex session.new_window: no block created")
	}
	return out.BlockIDs[0], nil
}

// resolveAnchor finds the block and session a split anchors to: a pane
// id, a session id (its focused block), or a session's name.
func (b *rexBackend) resolveAnchor(ref string) (blockID, sessionID string, err error) {
	b.d.mu.Lock()
	defer b.d.mu.Unlock()
	// A pane id.
	if pn := b.d.panes[ref]; pn != nil {
		return ref, pn.sid, nil
	}
	// A unique pane-id prefix.
	var found *pane
	for id, pn := range b.d.panes {
		if ref != "" && strings.HasPrefix(id, ref) {
			if found != nil {
				found = nil
				break
			}
			found = pn
		}
	}
	if found != nil {
		return found.info.ID, found.sid, nil
	}
	// A session ref uses its focused pane.
	if s := b.d.findSessionLocked(ref); s != nil {
		if fp := focusedLocked(s); fp != nil {
			return fp.info.ID, s.id, nil
		}
		return "", "", fmt.Errorf("session %s has no pane", ref)
	}
	return "", "", fmt.Errorf("no session or pane %q", ref)
}

// closePane closes one rex block; closing a session's last block leaves
// rex to close the window.
func (b *rexBackend) closePane(blockID string) error {
	b.d.mu.Lock()
	pn := b.d.panes[blockID]
	var sid string
	if pn != nil {
		sid = pn.sid
	}
	b.d.mu.Unlock()
	if sid == "" {
		return fmt.Errorf("no pane %s", blockID)
	}
	if err := b.api.Call(b.ctx, rexMethodBlockClose, map[string]any{
		"session_id": sid, "block_id": blockID,
	}, nil); err != nil {
		return err
	}
	b.refreshView(sid)
	return nil
}

// closeSession destroys a rex session and its blocks, then drops the
// kero session.
func (b *rexBackend) closeSession(ref string) error {
	b.d.mu.Lock()
	s := b.d.findSessionLocked(ref)
	if s == nil {
		b.d.mu.Unlock()
		return fmt.Errorf("no session %s", ref)
	}
	id := s.id
	b.d.sessions = removeSessionPtr(b.d.sessions, s)
	for _, pn := range s.panes {
		delete(b.d.panes, pn.info.ID)
	}
	b.d.mu.Unlock()
	if err := b.api.Call(b.ctx, rexMethodSessionDestroy, map[string]any{"session_id": id}, nil); err != nil {
		b.d.log.Printf("rex session.destroy %s: %v", id, err)
	}
	b.d.changed()
	return nil
}

// rename sets a kero session's name locally (rex labels are separate);
// the daemon owns names.

// focus/zoom/move delegate to rex session methods and update local state.

func (b *rexBackend) focus(sessionID, blockID string) error {
	if err := b.api.Call(b.ctx, rexMethodSessionFocusBlock, map[string]any{
		"session_id": sessionID, "block_id": blockID,
	}, nil); err != nil {
		return err
	}
	b.d.mu.Lock()
	if s := b.d.findSessionLocked(sessionID); s != nil {
		s.focus = blockID
	}
	b.d.mu.Unlock()
	b.d.changed()
	return nil
}

func (b *rexBackend) zoom(sessionID, blockID string, on bool) error {
	args := map[string]any{"session_id": sessionID, "zoom": on}
	if blockID != "" {
		args["block_id"] = blockID
	}
	if err := b.api.Call(b.ctx, rexMethodSessionZoomBlock, args, nil); err != nil {
		return err
	}
	b.refreshView(sessionID)
	return nil
}

// reorder tells rex to move a session within its own order, so `rex ls`
// agrees with the sidebar. kero's order is project-grouped and its own;
// this is best-effort — the local reorder in d.move is authoritative.
func (b *rexBackend) reorder(id string, before string) {
	args := map[string]any{"session_id": id}
	if before != "" {
		args["before_session_id"] = before
	}
	if err := b.api.Call(b.ctx, rexMethodSessionMove, args, nil); err != nil {
		b.d.log.Printf("rex session.move %s: %v", id, err)
	}
}

// sendInput writes bytes to a pane's terminal via its block's write
// method (terminal.write types text; for raw input the data plane is
// W3's — this covers `kero send`-style text).
func (b *rexBackend) sendInput(blockID, data string) error {
	b.d.mu.Lock()
	pn := b.d.panes[blockID]
	var sid string
	if pn != nil {
		sid = pn.sid
	}
	b.d.mu.Unlock()
	if sid == "" {
		return fmt.Errorf("no pane %s", blockID)
	}
	_, err := b.blockCall(sid, blockID, "write", map[string]any{"data": data})
	return err
}

// readText returns a pane's screen text via the terminal format method.
func (b *rexBackend) readText(blockID string, scrollback bool, lines int) (string, error) {
	b.d.mu.Lock()
	pn := b.d.panes[blockID]
	var sid string
	if pn != nil {
		sid = pn.sid
	}
	b.d.mu.Unlock()
	if sid == "" {
		return "", fmt.Errorf("no pane %s", blockID)
	}
	args := map[string]any{"format": "text", "trim": true}
	out, err := b.blockCall(sid, blockID, "format", args)
	if err != nil {
		return "", err
	}
	var res struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal(out, &res); err != nil {
		return "", err
	}
	text := res.Content
	all := strings.Split(strings.TrimRight(text, "\n "), "\n")
	if !scrollback && lines <= 0 {
		// default: the screen's rows; use pane info rows.
		b.d.mu.Lock()
		if pn := b.d.panes[blockID]; pn != nil {
			lines = pn.info.Rows
		}
		b.d.mu.Unlock()
	}
	if lines > 0 && len(all) > lines {
		all = all[len(all)-lines:]
	}
	for i, l := range all {
		all[i] = strings.TrimRight(l, " ")
	}
	return strings.Join(all, "\n") + "\n", nil
}

// blockCall invokes a terminal block method and returns its raw result.
// block.method takes the method's short name ("write", "format"): the
// block's creator scopes it, and a full name like
// com.superlogical.terminal.format is not found.
func (b *rexBackend) blockCall(sessionID, blockID, method string, args any) (json.RawMessage, error) {
	call := map[string]any{
		"session_id": sessionID,
		"block_id":   blockID,
		// block.method takes the method's short name — "write", "format",
		// "size" — not the creator-qualified one; the qualified form is
		// method_not_found on the live server.
		"method": method,
	}
	if args != nil {
		call["args"] = args
	}
	var out json.RawMessage
	if err := b.api.Call(b.ctx, rexMethodBlockMethod, call, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// --- terminal events: keep pane.info current ---

// handleEvent folds one rex server event into the daemon's model. The
// daemon's event loop calls it for every Events() message. rexconn has
// already unwrapped session_event and block_event, so ev carries the
// session, block, creator and short event name directly.
func (b *rexBackend) handleEvent(ev rexconn.Event) {
	switch ev.Type {
	case "session_created":
		var p struct {
			Session struct {
				SessionID string `json:"session_id"`
				Label     string `json:"label"`
			} `json:"session"`
		}
		if json.Unmarshal(ev.Payload, &p) == nil && p.Session.SessionID != "" {
			b.adopt(p.Session.SessionID)
		}
	case "session_destroyed":
		if ev.SessionID != "" {
			b.d.mu.Lock()
			if s := b.d.findSessionLocked(ev.SessionID); s != nil {
				b.d.sessions = removeSessionPtr(b.d.sessions, s)
				for _, pn := range s.panes {
					delete(b.d.panes, pn.info.ID)
					pn.close()
				}
			}
			b.d.mu.Unlock()
			b.d.changed()
		}
	case "session_view_changed":
		if ev.SessionID != "" {
			b.refreshView(ev.SessionID)
		}
	case "block_event":
		if ev.CreatorName == rexTerminalCreator && ev.SessionID != "" && ev.BlockID != "" {
			b.handleTerminalEvent(ev.SessionID, ev.BlockID, ev.Name, ev.Payload)
		}
	}
}

// handleTerminalEvent applies one terminal.* event to a pane's info.
func (b *rexBackend) handleTerminalEvent(sessionID, blockID, name string, payload json.RawMessage) {
	b.d.mu.Lock()
	pn := b.d.panes[blockID]
	b.d.mu.Unlock()
	if pn == nil {
		return
	}
	pn.mu.Lock()
	changed := false
	switch name {
	case "title_changed":
		var ev struct {
			Title string `json:"title"`
		}
		if json.Unmarshal(payload, &ev) == nil && pn.info.Title != ev.Title {
			pn.info.Title = ev.Title
			changed = true
		}
	case "pwd_changed":
		var ev struct {
			Pwd string `json:"pwd"`
		}
		if json.Unmarshal(payload, &ev) == nil {
			dir := rexPwdToPath(ev.Pwd)
			if pn.info.Dir != dir {
				pn.info.Dir = dir
				changed = true
			}
		}
	case "process_changed":
		var ev struct {
			Foreground json.RawMessage `json:"foreground"`
		}
		if json.Unmarshal(payload, &ev) == nil {
			proc, agent, pdir := rexForeground(ev.Foreground)
			if pn.info.Process != proc || pn.info.Agent != agent {
				pn.info.Process, pn.info.Agent = proc, agent
				changed = true
			}
			if pdir != "" && pn.info.ProcessDir != pdir {
				pn.info.ProcessDir = pdir
				changed = true
			}
		}
	case "child_exited":
		var ev struct {
			ExitCode int    `json:"exit_code"`
			Error    string `json:"error"`
		}
		if json.Unmarshal(payload, &ev) == nil {
			pn.setStatus(proto.Exited)
			pn.info.ExitCode = ev.ExitCode
			if !pn.viewed() {
				pn.info.Unread = true
			}
			changed = true
		}
	case "bell":
		if pn.info.Status != proto.Exited {
			pn.setStatus(proto.Waiting)
			if !pn.viewed() {
				pn.info.Unread = true
			}
			changed = true
		}
	case "program_status_changed", "program_status_removed":
		b.applyProgramStatus(pn, name, payload)
		changed = true
	}
	pn.mu.Unlock()
	if changed {
		b.d.changed()
	}
}

// applyProgramStatus folds a program-status event into the pane's
// records and status, with the same precedence as osc.go's fromRecords.
// pn.mu is held by the caller.
//
// rex reports these one record at a time, not the terminal's whole list:
// program_status_changed carries {id, record, reason} — record is a
// single status object upserted under id — and program_status_removed
// carries {ids, reason}. The record's fields are the program_status
// method's: state, kind, progress, app, title, msg.
func (b *rexBackend) applyProgramStatus(pn *pane, name string, payload json.RawMessage) {
	var ev struct {
		ID     string `json:"id"`
		Record *struct {
			ID       string `json:"id"`
			State    string `json:"state"`
			Kind     string `json:"kind"`
			Progress *int   `json:"progress"`
			App      string `json:"app"`
			Title    string `json:"title"`
			Msg      string `json:"msg"`
		} `json:"record"`
		IDs    []string `json:"ids"`
		Reason string   `json:"reason"`
	}
	if json.Unmarshal(payload, &ev) != nil {
		return
	}
	if name == "program_status_removed" {
		for _, id := range ev.IDs {
			delete(pn.records, id)
		}
	} else if ev.Record != nil {
		// The record's own id, or the event's for the root record that
		// carries none.
		id := ev.Record.ID
		if id == "" {
			id = ev.ID
		}
		r := ev.Record
		rec := proto.Record{
			ID: id, State: r.State, Kind: r.Kind, App: r.App,
			Title: r.Title, Msg: r.Msg, Updated: time.Now().UnixMilli(),
		}
		if r.Progress != nil {
			rec.Progress = *r.Progress
		} else {
			rec.Progress = -1
		}
		if id == "" {
			// The root record has no id; it is the terminal's own status
			// and is kept under a reserved key so fromRexRecords sees it.
			id = ""
		}
		pn.records[id] = rec
	} else if ev.ID != "" && (ev.Reason == "clear" || ev.Reason == "rejected") {
		delete(pn.records, ev.ID)
	}
	pn.fromRexRecords()
}

// --- helpers ---

// rexTerminalOptions builds the flavor options for a kero pane. rex's
// terminal flavor takes no per-block env map, so the kero environment
// (KERO_SESSION, KERO_PANE, KERO_SOCKET, TERM_*, the settings env and the
// pane's own) is injected by a command wrapper that exports it before
// exec'ing the shell — or running the pane's command first, as kero's
// shellArgs does. sessionID is the rex session the block will live in,
// already known: KERO_PANE is the block's own $REX_BLOCK, read at run
// time.
func rexTerminalOptions(d *Daemon, p proto.CreateParams, dir, sessionID string) map[string]any {
	opts := map[string]any{}
	if dir != "" {
		opts["cwd"] = dir
	}
	cols, rows := p.Cols, p.Rows
	if cols <= 0 {
		cols = 120
	}
	if rows <= 0 {
		rows = 36
	}
	opts["size"] = map[string]any{"columns": cols, "rows": rows}
	opts["command"] = rexShellCommand(d, sessionID, p.Command, p.Env)
	return opts
}

// rexShellCommand builds the argv that starts the pane's program with the
// kero environment exported. It is [shell, "-c", script]: the script
// exports every variable d.environment computes — KERO_PANE as the
// block's own $REX_BLOCK, which rex sets — then runs the pane's command
// when it has one, and execs the user's shell so the session goes on, as
// kero's own wrapper does.
func rexShellCommand(d *Daemon, sid string, command, extra []string) []string {
	shell := userShell()
	name := shellName(shell)
	// paneID "$REX_BLOCK" makes environment() emit KERO_PANE=$REX_BLOCK,
	// which the export below expands inside the block's own shell.
	env := d.environment(sid, "$REX_BLOCK", shell, extra)
	var sb strings.Builder
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		sb.WriteString("export ")
		sb.WriteString(k)
		sb.WriteString("=")
		if k == "KERO_PANE" {
			// Expand the block's own id inside its shell, not a literal.
			sb.WriteString("\"$REX_BLOCK\"")
		} else {
			sb.WriteString(shellQuote(name, v))
		}
		sb.WriteString("; ")
	}
	if len(command) > 0 {
		sb.WriteString(shellJoin(name, command))
		sb.WriteString("; ")
	}
	sb.WriteString("exec ")
	sb.WriteString(shellQuote(name, shell))
	sb.WriteString(" -l")
	return []string{shell, "-c", sb.String()}
}

// rexNodeToLayout converts a rex view layout node into a proto.Layout.
func rexNodeToLayout(n *rexLayoutNode) *proto.Layout {
	if n == nil {
		return nil
	}
	if n.Block != "" {
		return &proto.Layout{Pane: n.Block}
	}
	if n.Split == nil {
		return nil
	}
	return &proto.Layout{
		Row:   n.Split.Direction == "horizontal",
		Ratio: n.Split.Ratio,
		A:     rexNodeToLayout(n.Split.Before),
		B:     rexNodeToLayout(n.Split.After),
	}
}

// rexForeground reads a terminal process object — the foreground field of
// process_changed and of the process method — into the pane's process name,
// detected agent and process directory. It is null when nothing runs, and
// reports only the fields rex shares: name, cwd, and the script/argv0
// detectAgent reads (rex keeps the rest of argv private).
func rexForeground(raw json.RawMessage) (proc, agent, dir string) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", "", ""
	}
	var fg struct {
		Name   string `json:"name"`
		Cwd    string `json:"cwd"`
		Script string `json:"script"`
		Argv0  string `json:"argv0"`
	}
	if json.Unmarshal(raw, &fg) != nil {
		return "", "", ""
	}
	args := []string{fg.Name}
	if fg.Script != "" {
		args = append(args, fg.Script)
	}
	if fg.Argv0 != "" {
		args = append(args, fg.Argv0)
	}
	return fg.Name, detectAgent(fg.Name, args), fg.Cwd
}

// rexPwdToPath turns a terminal.pwd_changed "pwd" (a file:// URL or a
// plain path) into a filesystem path.
func rexPwdToPath(pwd string) string {
	if strings.HasPrefix(pwd, "file://") {
		rest := strings.TrimPrefix(pwd, "file://")
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			rest = rest[i:]
		}
		return rest
	}
	return pwd
}

// fromRexRecords sets the pane's status from its program-status records,
// the same precedence osc.go's fromRecords uses. pn.mu is held.
func (s *pane) fromRexRecords() {
	recs := make([]proto.Record, 0, len(s.records))
	for _, r := range s.records {
		recs = append(recs, r)
	}
	sort.Slice(recs, func(i, j int) bool { return recs[i].ID < recs[j].ID })
	s.info.Records = recs
	if len(recs) == 0 {
		s.info.Kind, s.info.Progress = "", -1
		if s.info.Status == proto.Failed {
			s.setStatus(proto.Idle)
		}
		return
	}
	pick := func(state string) *proto.Record {
		for i := range recs {
			if recs[i].State == state {
				return &recs[i]
			}
		}
		return nil
	}
	// setStatus wakes those waiting on the pane and pokes git, as the
	// PTY path's status changes do; s.mu is held.
	switch {
	case pick("blocked") != nil:
		r := pick("blocked")
		s.setStatus(proto.Waiting)
		s.info.Message, s.info.Kind, s.info.Progress = r.Msg, r.Kind, r.Progress
	case pick("working") != nil:
		r := pick("working")
		s.setStatus(proto.Working)
		s.info.Message, s.info.Progress = r.Msg, r.Progress
	case pick("error") != nil:
		r := pick("error")
		s.setStatus(proto.Failed)
		s.info.Message, s.info.Progress = r.Msg, -1
	case pick("done") != nil:
		r := pick("done")
		s.setStatus(proto.Idle)
		s.info.Message, s.info.Progress = r.Msg, -1
	default:
		s.setStatus(proto.Idle)
		s.info.Message, s.info.Kind, s.info.Progress = "", "", -1
	}
}

// --- small session-slice helpers ---

func indexOfSession(sessions []*session, s *session) int {
	for i, o := range sessions {
		if o == s {
			return i
		}
	}
	return -1
}

func insertSession(sessions []*session, i int, s *session) []*session {
	if i < 0 {
		i = 0
	}
	if i > len(sessions) {
		i = len(sessions)
	}
	return append(sessions[:i], append([]*session{s}, sessions[i:]...)...)
}

func removeSessionPtr(sessions []*session, s *session) []*session {
	for i, o := range sessions {
		if o == s {
			return append(sessions[:i], sessions[i+1:]...)
		}
	}
	return sessions
}

// cleanPaneDir resolves a pane's working directory the way the daemon's
// cleanDir does: expand ~, make absolute, and require it to be a directory.
func cleanPaneDir(dir string) (string, error) {
	if dir == "" {
		return "", nil
	}
	dir = expandHome(dir)
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	st, err := os.Stat(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return "", fmt.Errorf("no directory %s", dir)
		}
		return "", err
	}
	if !st.IsDir() {
		return "", fmt.Errorf("no directory %s", dir)
	}
	return dir, nil
}

// startRexAndRedial asks rex to start the user's server (rex server
// start, what its CLI does on demand) and dials again: a kerod on a host
// without systemd, as a root-only server, gets its rex the first time it
// needs it. A rex that cannot be asked at all — not installed, or a
// server that will not start — makes the dial fail as it did.
func startRexAndRedial(ep string) (*rexconn.Client, error) {
	rex, err := exec.LookPath("rex")
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(rex, "server", "start")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("rex server start: %v: %s", err, strings.TrimSpace(string(out)))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return rexconn.DialContext(ctx, ep, rexconn.Options{Name: "kerod", Kind: "cli", Version: build.Version()})
}

// connectRex dials the rex server and, when it answers, makes it the
// daemon's session/pane backend: existing rex sessions are adopted with
// their saved metadata, and the event stream keeps the model current.
// A rex that is not there leaves kerod on its own terminals, so a kerod
// without rex still runs.
func (d *Daemon) connectRex() {
	// REX_SERVER=off keeps kerod on its own terminals even when a rex
	// server is reachable — the tests that exercise that path set it, and
	// it is how a kerod runs standalone beside a rex it does not use.
	if strings.EqualFold(os.Getenv(rexconn.EndpointEnvVar), "off") {
		return
	}
	ep := rexconn.ResolveEndpoint()
	client, err := rexconn.DialContext(context.Background(), ep, rexconn.Options{
		Name:    "kerod",
		Kind:    "cli",
		Version: build.Version(),
		// A reconnect is a new connection, subscribed to nothing: attach to
		// every session's events again, once the backend exists. The first
		// connect fires this before d.rex is set, and newRexBackend
		// attaches itself for it.
		OnConnect: func(*rexconn.Welcome) {
			if b := d.rex; b != nil {
				if err := b.attachAll(); err != nil {
					d.log.Printf("rex: reattach after reconnect: %v", err)
				}
			}
		},
	})
	if err != nil {
		// No rex answered. When the endpoint is this machine's per-user
		// socket, the server may simply not run yet: rex starts one for
		// the user, as its CLI's autostart does, and the dial is tried
		// once more. A custom endpoint (REX_SERVER) is left as it is:
		// whoever set it owns the server it names.
		if os.Getenv(rexconn.EndpointEnvVar) == "" {
			if c2, err2 := startRexAndRedial(ep); err2 == nil {
				client, err = c2, nil
			}
		}
	}
	if err != nil {
		d.log.Printf("rex: %v (running kerod's own terminals)", err)
		return
	}
	b, err := newRexBackend(d, client)
	if err != nil {
		d.log.Printf("rex: %v", err)
		client.Close()
		return
	}
	// The data plane's snapshot decoder needs libghostty-vt, the same
	// library the local terminal emulator loads; and a block's
	// child_exited on a data stream updates the pane it belongs to.
	rexconn.GhosttyLibraryPath = terminal.LibraryPath
	RexChildExited = d.rexChildExited
	d.rex = b
	d.log.Printf("rex: multiplexing over %s", ep)
	// Adoption and the event stream wait for restore(): the sessions rex
	// brings back are matched to the metadata kerod saved, and events that
	// arrive meanwhile queue on the client's channel.
}

// eventLoop reads the rex event stream into the daemon's model until the
// connection ends.
func (b *rexBackend) eventLoop() {
	for ev := range b.api.Events() {
		b.handleEvent(ev)
	}
	b.d.log.Printf("rex: event stream ended")
}
