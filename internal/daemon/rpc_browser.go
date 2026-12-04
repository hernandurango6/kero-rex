package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"kero/internal/proto"
)

func init() {
	registerRPC("pane.page", rpcPanePage)
	registerRPC("browser", rpcBrowser)
	registerRPC("browser.answer", rpcBrowserAnswer)
	registerRPC("notify", rpcNotify)
	registerRPC("pane.report", rpcPaneReport)
	registerRPC("wait", rpcWait)
	registerRPC("pane.agentSession", rpcPaneAgentSession)
}

func rpcPanePage(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.PageParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	if p.URL == "" {
		return nil, errors.New("pane.page: which page?")
	}
	pn, err := findPane(d, p.ID)
	if err != nil {
		return nil, err
	}
	return true, pn.setPage(p.URL, p.Title)
}

func rpcBrowser(d *Daemon, c *controlConn, raw json.RawMessage) (any, error) {
	var p proto.BrowserParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	pn, err := findPane(d, p.ID)
	if err != nil {
		return nil, err
	}
	return d.browse(c, pn, p)
}

func rpcBrowserAnswer(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.BrowserAnswer
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	d.mu.Lock()
	ch := d.asks[p.Req]
	d.mu.Unlock()
	if ch == nil {
		return false, nil
	}
	select {
	case ch <- p:
	default:
	}
	return true, nil
}

func rpcNotify(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.NotifyParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	pn, err := findPane(d, p.ID)
	if err != nil {
		return nil, err
	}
	pn.mu.Lock()
	pn.flag(p.Title, p.Body)
	pn.mu.Unlock()
	return true, nil
}

func rpcPaneReport(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.ReportParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	pn, err := findPane(d, p.ID)
	if err != nil {
		return nil, err
	}
	rep, ok := parseStatus(p.Report)
	if !ok || rep.query {
		return nil, fmt.Errorf("not a status report: %q", p.Report)
	}
	pn.mu.Lock()
	pn.applyReport(rep.rec)
	pn.mu.Unlock()
	return true, nil
}

// wait waits for a pane's status to be one of p.Status.
func rpcWait(d *Daemon, c *controlConn, raw json.RawMessage) (any, error) {
	var p proto.WaitParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	pn, err := findPane(d, p.ID)
	if err != nil {
		return nil, err
	}
	return d.wait(c, pn, p)
}

func rpcPaneAgentSession(d *Daemon, _ *controlConn, raw json.RawMessage) (any, error) {
	var p proto.AgentSessionParams
	if err := decodeParams(raw, &p); err != nil {
		return nil, err
	}
	as := &proto.AgentSession{Agent: p.Agent, ID: p.Session}
	if resumeCommand(as) == nil {
		return nil, fmt.Errorf("no agent session %q of %q", p.Session, p.Agent)
	}
	pn, away := d.agentPane(p.PID, p.Agent, p.Dir)
	if pn == nil {
		return nil, fmt.Errorf("no pane runs %s session %q", p.Agent, p.Session)
	}
	pn.mu.Lock()
	pn.info.AgentSession = as
	id := pn.info.ID
	pn.mu.Unlock()
	d.changed()
	d.mu.Lock()
	sid := pn.sid
	d.mu.Unlock()
	d.noteConversations()
	return proto.AgentSessionResult{Pane: id, Session: sid, Away: away}, nil
}

// browseGrace is how long kerod waits for the app's answer to a browser
// call past the call's own timeout: what the page does may take a while,
// and the app waits on the page.
const browseGrace = 30 * time.Second

// browse has the app do something on a browser pane's page, which lives
// in the app, not in kerod, and waits for its answer. Every subscriber
// is asked: one that shows the pane answers with the page's result, the
// others why they can't; the first result wins, else the first refusal.
func (d *Daemon) browse(c *controlConn, s *pane, p proto.BrowserParams) (any, error) {
	s.mu.Lock()
	id, browser := s.info.ID, s.info.Browser()
	s.mu.Unlock()
	if !browser {
		return nil, fmt.Errorf("pane %s is a terminal, not a browser", id)
	}
	d.mu.Lock()
	n := len(d.subs)
	if n == 0 {
		d.mu.Unlock()
		return nil, errors.New("the app is not open: a browser pane's page lives in it")
	}
	if d.asks == nil {
		d.asks = map[int64]chan proto.BrowserAnswer{}
	}
	d.lastAsk++
	req := d.lastAsk
	ch := make(chan proto.BrowserAnswer, n)
	d.asks[req] = ch
	for sub := range d.subs {
		sub.event(proto.Message{Event: "browser", Browser: &proto.BrowserRequest{Req: req, Pane: id, BrowserParams: p}})
	}
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		delete(d.asks, req)
		d.mu.Unlock()
	}()
	t := time.NewTimer(time.Duration(p.Timeout)*time.Millisecond + browseGrace)
	defer t.Stop()
	var refused error
	for range n {
		select {
		case a := <-ch:
			if a.Error == "" {
				if a.Result == nil {
					a.Result = &proto.BrowserResult{}
				}
				return a.Result, nil
			}
			if refused == nil {
				refused = errors.New(a.Error)
			}
		case <-t.C:
			return nil, errors.New("the app did not answer")
		case <-c.done:
			return nil, errors.New("canceled")
		case <-d.quit:
			return nil, errors.New("kerod exited")
		}
	}
	return nil, refused
}

// wait waits for a pane's status to be one of p.Status.
func (d *Daemon) wait(c *controlConn, s *pane, p proto.WaitParams) (any, error) {
	want := func(info proto.Pane) bool {
		switch {
		case p.Exit:
			return info.CommandExit != nil || info.Status == proto.Exited
		case len(p.Status) == 0:
			return info.Status != proto.Working
		}
		return slices.Contains(p.Status, info.Status)
	}
	if p.Exit {
		s.mu.Lock()
		unmarked := s.info.CommandExit == nil && !s.ended && !s.awaiting && s.info.Status != proto.Exited
		s.mu.Unlock()
		if unmarked {
			return nil, errors.New("no command to wait for: the pane wasn't started with one, or its shell (cmd) can't tell when it ends")
		}
	}
	var timeout <-chan time.Time
	if p.Timeout > 0 {
		t := time.NewTimer(time.Duration(p.Timeout) * time.Millisecond)
		defer t.Stop()
		timeout = t.C
	}
	// An agent given a prompt takes a moment to start working: waiting
	// for it to stop right away would end at once. Give it a little time
	// to start.
	if len(p.Status) == 0 && !p.Exit {
		s.mu.Lock()
		ch, st, since := s.changed, s.info.Status, s.info.Since
		s.mu.Unlock()
		if st != proto.Working && time.Since(time.UnixMilli(since)) > time.Second {
			select {
			case <-ch:
			case <-time.After(1500 * time.Millisecond):
			case <-c.done:
				return nil, errors.New("canceled")
			}
		}
	}
	for {
		s.mu.Lock()
		info, ch, closed, ended := s.info, s.changed, s.closed, s.ended
		s.mu.Unlock()
		if closed {
			return info, errors.New("pane closed")
		}
		if p.Exit && ended && info.CommandExit == nil {
			// The command ended, but its shell did not tell its status:
			// saying it was 0 would be a lie, and waiting for a status
			// that will not come would hang.
			return info, errors.New("the command ended, but its shell did not tell its status")
		}
		if want(info) {
			return info, nil
		}
		select {
		case <-ch:
		case <-timeout:
			return info, errors.New("timed out")
		case <-c.done:
			return nil, errors.New("canceled")
		case <-d.quit:
			return nil, errors.New("kerod exited")
		}
	}
}
