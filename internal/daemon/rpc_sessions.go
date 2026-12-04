package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"kero/internal/proto"
)

func init() {
	registerRPC("state", rpcState)
	registerRPC("subscribe", rpcSubscribe)
	registerRPC("watch", rpcWatch)
	registerRPC("create", rpcCreate)
	registerRPC("split", rpcSplit)
	registerRPC("close", rpcClose)
	registerRPC("pane.close", rpcPaneClose)
	registerRPC("restart", rpcRestart)
	registerRPC("rename", rpcRename)
	registerRPC("move", rpcMove)
	registerRPC("focus", rpcFocus)
	registerRPC("zoom", rpcZoom)
	registerRPC("layout", rpcLayout)
	registerRPC("send", rpcSend)
	registerRPC("read", rpcRead)
	registerRPC("view", rpcView)
	registerRPC("select", rpcSelect)
	registerRPC("do", rpcDo)
}

// subscribe and watch both follow the state; a watcher, as kero events,
// hears what an app does but is no app (Daemon.watchers). The first
// state goes out under the lock the later ones do, so none of them comes
// before it.
func rpcSubscribe(d *Daemon, c *controlConn, _ json.RawMessage) (any, error) {
	d.mu.Lock()
	d.subs[c] = struct{}{}
	st := d.stateLocked()
	c.event(proto.Message{Event: "state", State: &st})
	d.mu.Unlock()
	return true, nil
}

func rpcWatch(d *Daemon, c *controlConn, _ json.RawMessage) (any, error) {
	d.mu.Lock()
	d.watchers[c] = struct{}{}
	st := d.stateLocked()
	c.event(proto.Message{Event: "state", State: &st})
	d.mu.Unlock()
	return true, nil
}

func rpcCreate(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.CreateParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return d.create(p)
}

func rpcSplit(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.CreateParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	if p.Split == "" {
		return nil, errors.New("split: which pane?")
	}
	return d.create(p)
}

func rpcClose(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.CloseParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return true, d.closeSession(p)
}

func rpcPaneClose(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.IDParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	pn, err := findPane(d, p.ID)
	if err != nil {
		return nil, err
	}
	return true, d.removePane(pn.info.ID)
}

func rpcRestart(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.IDParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	pn, err := findPane(d, p.ID)
	if err != nil {
		return nil, err
	}
	return true, pn.restart()
}

func rpcRename(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.RenameParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	d.mu.Lock()
	s := d.findSessionLocked(p.ID)
	if s != nil {
		s.name = strings.TrimSpace(p.Name)
		s.agentNamed = false
		if by := d.panes[p.By]; by != nil && s.name != "" {
			by.mu.Lock()
			s.agentNamed = by.info.Agent != "" || by.info.AgentSession != nil
			by.mu.Unlock()
		}
	}
	d.mu.Unlock()
	if s == nil {
		return nil, fmt.Errorf("no session %q", p.ID)
	}
	d.changed()
	return true, nil
}

func rpcMove(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.MoveParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	return true, d.move(p)
}

func rpcFocus(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.FocusParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	d.mu.Lock()
	s := d.findSessionLocked(p.Session)
	rexBacked := s != nil && s.rex != ""
	ok := s != nil && slices.ContainsFunc(s.panes, func(o *pane) bool { return o.info.ID == p.Pane })
	var sid string
	if s != nil {
		sid = s.id
	}
	d.mu.Unlock()
	if rexBacked {
		if !ok {
			return nil, fmt.Errorf("no pane %q in session %q", p.Pane, p.Session)
		}
		return true, d.rex.focus(sid, p.Pane)
	}
	d.mu.Lock()
	if ok {
		s.focus = p.Pane
		if s.zoomed != "" {
			s.zoomed = p.Pane
		}
	}
	d.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("no pane %q in session %q", p.Pane, p.Session)
	}
	d.changed()
	return true, nil
}

func rpcZoom(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.FocusParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	d.mu.Lock()
	s := d.findSessionLocked(p.Session)
	rexBacked := s != nil && s.rex != ""
	ok := s != nil && (p.Pane == "" || slices.ContainsFunc(s.panes, func(o *pane) bool { return o.info.ID == p.Pane }))
	var sid, curZoom string
	if s != nil {
		sid, curZoom = s.id, s.zoomed
	}
	d.mu.Unlock()
	if rexBacked {
		if s == nil {
			return nil, fmt.Errorf("no session %q", p.Session)
		}
		if !ok {
			return nil, fmt.Errorf("no pane %q in session %q", p.Pane, p.Session)
		}
		// rex zoom toggles; compute the target state kero means.
		on := !(p.Pane == "" || curZoom == p.Pane)
		if p.Pane == "" {
			on = curZoom == ""
		}
		return true, d.rex.zoom(sid, p.Pane, on)
	}
	d.mu.Lock()
	if ok {
		if p.Pane == "" || s.zoomed == p.Pane {
			s.zoomed = ""
		} else {
			s.zoomed, s.focus = p.Pane, p.Pane
		}
	}
	d.mu.Unlock()
	if s == nil {
		return nil, fmt.Errorf("no session %q", p.Session)
	}
	if !ok {
		return nil, fmt.Errorf("no pane %q in session %q", p.Pane, p.Session)
	}
	d.changed()
	return true, nil
}

func rpcLayout(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.LayoutParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	d.mu.Lock()
	s := d.findSessionLocked(p.Session)
	ok := s != nil && sameLeaves(p.Layout, s.panes)
	if ok {
		s.layout = p.Layout
		if s.layout.Leaf() {
			s.layout = nil
		}
	}
	d.mu.Unlock()
	if !ok {
		return nil, errors.New("layout: not the session's panes")
	}
	d.changed()
	return true, nil
}

func rpcSend(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.SendParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	pn, err := findPane(d, p.ID)
	if err != nil {
		return nil, err
	}
	// A pane takes input through its terminal, of this machine's or of
	// rex's; only a browser's, which has neither, takes none.
	if pn.term == nil && pn.rex == nil {
		return nil, fmt.Errorf("pane %s is a browser, which takes no input", pn.info.ID)
	}
	// A write that failed is said: the send did not reach the pane.
	if err := pn.input([]byte(p.Data)); err != nil {
		return nil, err
	}
	return true, nil
}

func rpcRead(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.ReadParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	pn, err := findPane(d, p.ID)
	if err != nil {
		return nil, err
	}
	if pn.rex != nil {
		text, err := d.rex.readText(pn.info.ID, p.Scrollback, p.Lines)
		if err != nil {
			return nil, err
		}
		return proto.ReadResult{Text: text}, nil
	}
	return proto.ReadResult{Text: pn.readText(p.Scrollback, p.Lines)}, nil
}

func rpcView(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.ViewParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	id := ""
	var panes []*pane
	d.mu.Lock()
	if s := d.findSessionLocked(p.ID); s != nil {
		id, panes = s.id, slices.Clone(s.panes)
	}
	d.mu.Unlock()
	d.viewed.Store(&id)
	for _, pn := range panes {
		pn.mu.Lock()
		pn.info.Unread = false
		dir := pn.info.WorkDir()
		pn.mu.Unlock()
		// What the user looks at is up to date.
		d.git.poke(dir)
	}
	d.changed()
	return true, nil
}

func rpcSelect(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.FocusParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	d.mu.Lock()
	s := d.findSessionLocked(p.Session)
	if s != nil && p.Pane != "" {
		if pn := d.findPaneLocked(p.Pane); pn != nil && pn.sid == s.id {
			s.focus = pn.info.ID
		}
	}
	d.mu.Unlock()
	if s == nil {
		return nil, fmt.Errorf("no session %q", p.Session)
	}
	// The state goes first: the subscribers hear of a session just
	// made, as by kero new --focus, only once a burst of changes
	// settles (broadcastLoop), and the app shows no session it does
	// not know of.
	st := d.state()
	d.mu.Lock()
	for sub := range d.subs {
		sub.event(proto.Message{Event: "state", State: &st})
		sub.event(proto.Message{Event: "select", Select: s.id})
	}
	n := len(d.subs)
	d.mu.Unlock()
	d.changed()
	return n > 0, nil
}

func rpcDo(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.DoParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	d.mu.Lock()
	for sub := range d.subs {
		sub.event(proto.Message{Event: "action", Action: p.Action, Args: p.Args})
	}
	n := len(d.subs)
	d.mu.Unlock()
	return n > 0, nil
}
