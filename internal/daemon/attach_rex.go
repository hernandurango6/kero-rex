package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"kero/internal/proto"
	"kero/internal/rexconn"
)

// This file serves kero attach connections whose panes live on a rex
// server: the rex-backed counterpart of pane.attach/serveFrames. It is
// additive — the rex engine routes rex sessions here; nothing in the
// pane path changes.
//
// Wire contract, identical to serveAttach: JSON Hello → JSON Welcome
// (Cols/Rows set) → FrameOutput frames carrying VT bytes → the client
// sends FrameInput/FrameResize/FrameClaim/FrameTheme/FrameClear.
//
// Differences from a local pane, by rex's design:
//   - The first FrameOutput is the block's whole state as restoring
//     escape sequences (the GHOSTSNP snapshot decoded through
//     libghostty-vt), then live output — the same shape a Mirror's
//     first frame has.
//   - Input goes through com.superlogical.terminal.write; the data
//     stream itself is server→client only.
//   - Resize/theme go through block methods; they apply at once when
//     this stream's client owns the block (Own, called on FrameClaim
//     and typed input) or when no client does.
//   - Clear maps both proto.ClearScreen and proto.ClearScrollback to
//     terminal.clear, which keeps the current line: rex has no
//     scrollback-only clear.
//   - child_exited does not close the stream (the block can restart);
//     it is reported through RexChildExited.

// RexChildExited, when set, is called with a terminal block's exit code
// as its data stream reports child_exited. The rex engine wires it to
// pane state; nil ignores the event.
var RexChildExited func(sessionID, blockID string, exitCode int)

// serveRexAttach serves one attach connection over st, which it owns:
// the stream closes when the connection ends. info fills the Welcome's
// pane fields the caller knows (Cols/Rows are re-read from the block).
func (d *Daemon) serveRexAttach(conn net.Conn, r *bufio.Reader, hello proto.Hello, welcome proto.Welcome, st *rexconn.TerminalStream, info proto.Pane) {
	defer st.Close()
	a := newAttachment(conn)
	defer a.finish()

	cols, rows, _, _, _, err := st.Size()
	if err != nil || cols <= 0 || rows <= 0 {
		cols, rows = info.Cols, info.Rows
	}
	if cols <= 0 {
		cols = 80
	}
	if rows <= 0 {
		rows = 24
	}
	welcome.Cols, welcome.Rows = cols, rows
	if err := json.NewEncoder(conn).Encode(welcome); err != nil {
		return
	}
	go a.write()
	go d.rexStreamPump(st, a)
	d.serveRexFrames(st, a, proto.NewFrameReader(r))
}

// rexStreamPump forwards the stream's output as FrameOutput until the
// stream ends — then FrameClosed.
func (d *Daemon) rexStreamPump(st *rexconn.TerminalStream, a *attachment) {
	buf := make([]byte, 32<<10)
	for {
		n, err := st.Read(buf)
		if n > 0 {
			a.send(proto.FrameOutput, buf[:n])
		}
		if err != nil {
			break
		}
	}
	a.send(proto.FrameClosed, nil)
	a.finish()
}

// rexEventPump forwards the stream's control events: a resize the
// server applied goes to the client as FrameResized, a theme change
// updates the daemon's theme as a client's FrameTheme would, and
// child_exited goes to RexChildExited. It ends with the attachment.
func (d *Daemon) rexEventPump(st *rexconn.TerminalStream, a *attachment) {
	for {
		select {
		case ev, ok := <-st.Events():
			if !ok {
				return
			}
			switch ev.Type {
			case "resize":
				if ev.Cols > 0 && ev.Rows > 0 {
					a.send(proto.FrameResized, proto.ResizePayload(ev.Cols, ev.Rows))
				}
			case "theme":
				d.useTheme(rexTheme(ev))
			case "child_exited":
				if RexChildExited != nil {
					RexChildExited(st.SessionID(), st.BlockID(), ev.ExitCode)
				}
			}
		case <-a.done:
			return
		}
	}
}

// serveRexFrames reads the frames a client sends a rex-backed pane and
// maps them to the stream's control methods, as serveFrames does for a
// local pane. Block calls are synchronous: on the local socket an RPC
// is sub-millisecond, and ordering matters (Own before the resize that
// should apply).
func (d *Daemon) serveRexFrames(st *rexconn.TerminalStream, a *attachment, frames *proto.FrameReader) {
	go d.rexEventPump(st, a)
	for {
		kind, payload, err := frames.Read()
		if err != nil {
			return
		}
		switch kind {
		case proto.FrameInput:
			if typed(payload) {
				// Typing claims the block, as pane.claim does: this
				// client's size and theme then apply at once.
				_ = st.Own()
			}
			if _, err := st.Write(payload); err != nil {
				d.log.Printf("rex input to %s: %v", st.BlockID(), err)
			}
		case proto.FrameResize:
			if c, rr, cw, ch, ok := proto.ParseResizePixels(payload); ok {
				_ = st.Resize(c, rr, cw, ch)
			}
		case proto.FrameClaim:
			_ = st.Own()
		case proto.FrameTheme:
			if th, ok := proto.ParseTheme(payload); ok {
				fg, bg, cursor, scheme, palette := rexThemeArgs(th)
				_ = st.Theme(fg, bg, cursor, scheme, palette)
			}
		case proto.FrameClear:
			if len(payload) == 1 {
				// Both clears map to terminal.clear: rex clears the
				// screen and scrollback, keeping the current line.
				_ = st.Clear()
			}
		}
	}
}

// --- theme conversion ---

// rexTheme converts a stream theme event to proto.Theme for
// d.useTheme: #RRGGBB becomes RGBA with A 255, palette "i=#RRGGBB"
// entries fill Palette[i]; unset colors stay zero (A 0).
func rexTheme(ev rexconn.StreamEvent) proto.Theme {
	var t proto.Theme
	t.Foreground = rexColor(ev.Foreground)
	t.Background = rexColor(ev.Background)
	t.Cursor = rexColor(ev.Cursor)
	for _, p := range ev.Palette {
		i := strings.IndexByte(p, '=')
		if i <= 0 {
			continue
		}
		idx, err := strconv.Atoi(p[:i])
		if err != nil || idx < 0 || idx >= 16 {
			continue
		}
		t.Palette[idx] = rexColor(p[i+1:])
	}
	return t
}

// rexThemeArgs converts a client's proto.Theme to set_theme arguments.
// A zero color (A 0) is left out so the server keeps its built-in;
// the scheme is omitted — the server derives it from the background.
func rexThemeArgs(t proto.Theme) (fg, bg, cursor, scheme string, palette []string) {
	fg = rexHex(t.Foreground)
	bg = rexHex(t.Background)
	cursor = rexHex(t.Cursor)
	for i, c := range t.Palette {
		if h := rexHex(c); h != "" {
			palette = append(palette, fmt.Sprintf("%d=#%s", i, h))
		}
	}
	return fg, bg, cursor, scheme, palette
}

// rexColor parses "#RRGGBB" or "RRGGBB" into RGBA; "" yields zero.
func rexColor(s string) [4]byte {
	var c [4]byte
	h := strings.TrimPrefix(strings.TrimSpace(s), "#")
	if len(h) != 6 {
		return c
	}
	v, err := strconv.ParseUint(h, 16, 32)
	if err != nil {
		return c
	}
	c[0], c[1], c[2], c[3] = byte(v>>16), byte(v>>8), byte(v), 255
	return c
}

// rexHex renders an RGBA color as "RRGGBB"; a zero color (A 0) is "".
func rexHex(c [4]byte) string {
	if c[3] == 0 {
		return ""
	}
	return fmt.Sprintf("%02x%02x%02x", c[0], c[1], c[2])
}

// --- read path (the read RPC's rex side) ---

// RexReadText returns a rex terminal block's text for the read RPC:
// the screen, or with scrollback; lines bounds the tail as
// pane.readText's does. c must reach the session's server; Attach is
// called defensively — it is idempotent.
func RexReadText(ctx context.Context, c *rexconn.Client, sessionID, blockID string, scrollback bool, lines int) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := c.Attach(cctx, sessionID); err != nil {
		return "", err
	}
	content, err := c.TerminalFormat(cctx, sessionID, blockID, map[string]any{
		"format": "text",
		"trim":   true,
	})
	if err != nil {
		return "", err
	}
	all := strings.Split(strings.TrimRight(content, "\n "), "\n")
	if !scrollback && lines <= 0 {
		// pane.readText defaults to the screen's rows; the block's
		// current size is the closest equivalent.
		var size struct {
			Rows int `json:"rows"`
		}
		if err := c.BlockMethod(cctx, sessionID, blockID, "size", nil, &size); err == nil && size.Rows > 0 {
			lines = size.Rows
		}
	}
	if lines > 0 && len(all) > lines {
		all = all[len(all)-lines:]
	}
	for i, l := range all {
		all[i] = strings.TrimRight(l, " ")
	}
	return strings.Join(all, "\n") + "\n", nil
}

// rexStreamOpen opens a TerminalStream for attach: endpoint "" uses
// rexconn's resolution (REX_SERVER or the default socket).
func rexStreamOpen(ctx context.Context, endpoint, sessionID, blockID string) (*rexconn.TerminalStream, error) {
	if endpoint == "" {
		endpoint = rexconn.ResolveEndpoint()
	}
	return rexconn.OpenTerminalStream(ctx, endpoint, sessionID, blockID, nil)
}

// rexAttachTarget reports the stream coordinates of a rex-backed pane —
// its session and block ids and the pane info a Welcome fills from — so
// serveAttach can route it to serveRexAttach. ok is false for a local
// pane (no rex block) or a closed one.
func (s *pane) rexAttachTarget() (sessionID, blockID string, info proto.Pane, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.rex == nil {
		return "", "", proto.Pane{}, false
	}
	return s.sid, s.rex.id, s.info, true
}

// serveRexPaneAttach routes one attach connection to a rex-backed pane:
// it opens the block's data stream and hands the connection to
// serveRexAttach, which owns the stream from there. A stream that cannot
// open answers the Welcome with the error, as a closed session does.
func (d *Daemon) serveRexPaneAttach(conn net.Conn, r *bufio.Reader, hello proto.Hello, welcome proto.Welcome, sessionID, blockID string, info proto.Pane) {
	st, err := rexStreamOpen(context.Background(), "", sessionID, blockID)
	if err != nil {
		welcome.Error = fmt.Sprintf("rex attach: %v", err)
		json.NewEncoder(conn).Encode(welcome)
		return
	}
	d.serveRexAttach(conn, r, hello, welcome, st, info)
}

// rexChildExited applies a terminal block's child_exited, reported on the
// data stream, to the pane's state — the same exit the control stream's
// child_exited event sets, applied here too since an attach's stream can
// see it first. It is idempotent: an already-exited pane is left as is.
func (d *Daemon) rexChildExited(sessionID, blockID string, exitCode int) {
	d.mu.Lock()
	pn := d.panes[blockID]
	d.mu.Unlock()
	if pn == nil {
		return
	}
	pn.mu.Lock()
	defer pn.mu.Unlock()
	if pn.closed || pn.info.Status == proto.Exited {
		return
	}
	pn.setStatus(proto.Exited)
	pn.info.ExitCode = exitCode
	if !pn.viewed() {
		pn.info.Unread = true
	}
	d.changed()
}
