package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"kero/internal/build"
	"kero/internal/proto"
	"kero/internal/rexconn"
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
	rexMethodSessionZoomBlock  = "session.zoom_block"
	rexMethodSessionFocusBlock = "session.focus_block"
	rexMethodSessionMoveBlock  = "session.move_block"
	rexMethodBlockClose        = "block.close"
	rexMethodBlockMethod       = "block.method"
	rexMethodBlockEvent        = "block.event"
	rexMethodSessionAttachAll  = "session.attach_all"

	rexTerminalCreator = "com.superlogical.terminal"
	rexTerminalFlavor  = "com.superlogical.terminal.shell"
)

// rexBlock is a kero pane's handle on its rex terminal block: the block
// id and the engine that calls its methods.
type rexBlock struct {
	id string // block:<uuid>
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

// newRexBackend wraps a connected rexAPI, subscribes to the server's
// events, and adopts the sessions already on it, so a restarted kerod
// sees what rex restored.
func newRexBackend(d *Daemon, api rexAPI) (*rexBackend, error) {
	b := &rexBackend{d: d, api: api, ctx: context.Background(), views: map[string]*rexView{}}
	// scope "all": kero's model needs block_event (terminal title, pwd,
	// process, status) as much as the session lifecycle events.
	if err := b.attachAll(); err != nil {
		return nil, fmt.Errorf("rex session.attach_all: %w", err)
	}
	var list rexSessionListResult
	if err := b.api.Call(b.ctx, rexMethodSessionList, nil, &list); err != nil {
		return nil, fmt.Errorf("rex session.list: %w", err)
	}
	for _, s := range list.Sessions {
		b.adopt(s.SessionID)
	}
	return b, nil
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
	info := b.d.sessionInfo(s)
	b.d.mu.Unlock()
	// Close the panes rex dropped, outside the lock: it wakes those
	// waiting on them and frees what a client held.
	for _, p := range gone {
		p.close()
	}
	b.d.changed()
	_ = info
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
	return pn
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

	layout := map[string]any{
		"block": map[string]any{
			"flavor":  rexTerminalFlavor,
			"options": rexTerminalOptions(b.d, p, dir),
		},
	}
	args := map[string]any{"initial_windows": []any{map[string]any{"layout": layout}}}
	if name := strings.TrimSpace(p.Name); name != "" {
		args["label"] = name
	}
	var out struct {
		SessionID      string `json:"session_id"`
		InitialWindows []struct {
			BlockIDs []string `json:"block_ids"`
		} `json:"initial_windows"`
	}
	if err := b.api.Call(b.ctx, rexMethodSessionCreate, args, &out); err != nil {
		b.d.removeWorktree(wt)
		return proto.Session{}, fmt.Errorf("rex session.create: %w", err)
	}
	id := out.SessionID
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
	var paneID string
	if len(out.InitialWindows) > 0 && len(out.InitialWindows[0].BlockIDs) > 0 {
		paneID = out.InitialWindows[0].BlockIDs[0]
	}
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
			"options": rexTerminalOptions(b.d, p, dir),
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
		"method":     method,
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

// attachAll subscribes this connection to every session's events, with
// block events included: the scope "all" is the only one that carries
// block_event, which the pane's status, title and directory come from.
// rexconn reattaches on every reconnect through Options.OnConnect, since
// a new connection is subscribed to nothing until it asks again.
func (b *rexBackend) attachAll() error {
	return b.api.Call(b.ctx, rexMethodSessionAttachAll, map[string]any{"event_scope": "all"}, nil)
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
			Foreground *struct {
				Name string `json:"name"`
				Cwd  string `json:"cwd"`
				Pid  int    `json:"pid"`
			} `json:"foreground"`
		}
		if json.Unmarshal(payload, &ev) == nil {
			proc := ""
			pdir := ""
			if ev.Foreground != nil {
				proc = ev.Foreground.Name
				pdir = ev.Foreground.Cwd
			}
			if pn.info.Process != proc {
				pn.info.Process = proc
				pn.info.Agent = detectAgent(proc, nil)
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
func (b *rexBackend) applyProgramStatus(pn *pane, name string, payload json.RawMessage) {
	var ev struct {
		Records []struct {
			ID       string `json:"id"`
			State    string `json:"state"`
			Kind     string `json:"kind"`
			Progress *int   `json:"progress"`
			App      string `json:"app"`
			Title    string `json:"title"`
			Msg      string `json:"msg"`
		} `json:"records"`
		IDs    []string `json:"ids"`
		Reason string   `json:"reason"`
	}
	if json.Unmarshal(payload, &ev) != nil {
		return
	}
	if name == "program_status_removed" || ev.IDs != nil {
		for _, id := range ev.IDs {
			delete(pn.records, id)
		}
	} else {
		// records is the terminal's whole new list: replace ours.
		clear(pn.records)
		for _, r := range ev.Records {
			rec := proto.Record{
				ID: r.ID, State: r.State, Kind: r.Kind, App: r.App,
				Title: r.Title, Msg: r.Msg, Updated: time.Now().UnixMilli(),
			}
			if r.Progress != nil {
				rec.Progress = *r.Progress
			} else {
				rec.Progress = -1
			}
			pn.records[r.ID] = rec
		}
	}
	pn.fromRexRecords()
}

// --- helpers ---

// rexTerminalOptions builds the flavor options for a kero pane. Because
// this rex version's terminal flavor takes no per-block env map, the
// kero environment (KERO_SESSION, KERO_PANE, KERO_SOCKET, TERM_* and the
// pane's own env) is injected by wrapping the shell in a command that
// exports it first.
func rexTerminalOptions(d *Daemon, p proto.CreateParams, dir string) map[string]any {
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
	// The command the pane runs: kero's own command, or a shell. rex's
	// command runs through the login shell's environment; we pass the
	// user's shell wrapped to set the kero env, unless a command is given.
	if len(p.Command) > 0 {
		opts["command"] = p.Command
	} else {
		opts["command"] = rexShellCommand(d, "", "", p.Env)
	}
	return opts
}

// rexShellCommand builds the argv that starts the user's shell with the
// kero environment exported. It mirrors shellArgs' "run command then
// re-exec the login shell" shape, but the "command" is just the env
// setup: export the vars, then exec the shell.
func rexShellCommand(d *Daemon, sid, paneID string, extra []string) []string {
	shell := userShell()
	name := shellName(shell)
	// Build the export script for the kero-specific vars. The full
	// environment() list is large; the vars programs key on are the
	// KERO_* ones plus TERM_PROGRAM/LC_TERMINAL and the PATH addition.
	vars := []string{
		"KERO_SESSION=" + sid,
		"KERO_PANE=" + paneID,
		"KERO_SOCKET=" + proto.SocketPath(),
		"TERM=xterm-256color",
		"COLORTERM=truecolor",
		"TERM_PROGRAM=ghostty",
		"TERM_PROGRAM_VERSION=" + ghosttyVersion,
		"LC_TERMINAL=kero",
	}
	for _, kv := range extra {
		if strings.Contains(kv, "=") {
			vars = append(vars, kv)
		}
	}
	// Export each, then exec the shell. POSIX shells share the syntax;
	// fish differs but kero's fish path is a smaller surface.
	var sb strings.Builder
	for _, kv := range vars {
		k, v, _ := strings.Cut(kv, "=")
		sb.WriteString("export ")
		sb.WriteString(k)
		sb.WriteString("=")
		sb.WriteString(shellQuote(name, v))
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

var _ = context.Background
var _ = errors.New

// connectRex dials the rex server and, when it answers, makes it the
// daemon's session/pane backend: existing rex sessions are adopted with
// their saved metadata, and the event stream keeps the model current.
// A rex that is not there leaves kerod on its own terminals, so a kerod
// without rex still runs.
func (d *Daemon) connectRex() {
	ep := rexconn.ResolveEndpoint()
	client, err := rexconn.DialContext(context.Background(), ep, rexconn.Options{
		Name:    "kerod",
		Kind:    "cli",
		Version: build.Version(),
		// A reconnect is a new connection, subscribed to nothing: attach
		// to every session's events again, once the backend exists. The
		// first connect fires this before d.rex is set, and newRexBackend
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
		d.log.Printf("rex: %v (running kerod's own terminals)", err)
		return
	}
	b, err := newRexBackend(d, client)
	if err != nil {
		d.log.Printf("rex: %v", err)
		client.Close()
		return
	}
	d.rex = b
	d.log.Printf("rex: multiplexing over %s", ep)
	go b.eventLoop()
}

// eventLoop reads the rex event stream into the daemon's model until the
// connection ends.
func (b *rexBackend) eventLoop() {
	for ev := range b.api.Events() {
		b.handleEvent(ev)
	}
	b.d.log.Printf("rex: event stream ended")
}
