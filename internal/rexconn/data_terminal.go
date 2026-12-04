package rexconn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
)

// SubprotocolTerminal is the data subprotocol of a terminal block's
// stream; DataRefTerminal its data_ref_id.
const (
	SubprotocolTerminal = TerminalDataProtocol
	DataRefTerminal     = "terminal"
)

// StreamOptions configures OpenTerminalStream.
type StreamOptions struct {
	// Name, Version, Kind, Platform identify the control client in its
	// hello. Defaults: name "kero", kind "cli", platform runtime.GOOS.
	Name, Version, Kind, Platform string
	// GhosttyPath is the libghostty-vt the opening snapshot decodes
	// with. Empty tries $MYGO_GHOSTTY_VT, then GhosttyLibraryPath.
	GhosttyPath string
	// NoReconnect disables the control connection's automatic
	// reconnect; the data stream's own resume is unaffected.
	NoReconnect bool
}

// GhosttyLibraryPath resolves libghostty-vt when neither
// StreamOptions.GhosttyPath nor MYGO_GHOSTTY_VT names one. The daemon
// sets it to the terminal plugin's LibraryPath; nil means snapshots
// can't decode and OpenTerminalStream fails.
var GhosttyLibraryPath func() (string, error)

// StreamEvent is one control message the server interleaves in the
// terminal data stream (APC rex1;<nonce>;<json>).
type StreamEvent struct {
	// Type is "resize", "theme", or "child_exited".
	Type string
	// Resize fields.
	Cols, Rows            int
	CellWidth, CellHeight int
	Owner                 string
	// Theme fields: #RRGGBB colors, palette "i=#RRGGBB" entries.
	Foreground, Background, Cursor string
	Palette                        []string
	Scheme                         string
	// child_exited field.
	ExitCode int
}

// TerminalStream is one terminal block's data stream: Read yields the
// opening snapshot as restoring escape sequences (decoded from
// GHOSTSNP through libghostty-vt, the same dump the emulator's own
// VT() produces) and then everything the program prints, with rex's
// control messages lifted out into Events. Write, Resize, Theme,
// Clear, and Own go through the block's control methods.
//
// A stream owns its control connection: the server allows one data
// connection per block per client, so two streams on one block need
// two clients — OpenTerminalStream dials a dedicated one. Closing the
// stream closes the client.
type TerminalStream struct {
	client    *Client
	sessionID string
	blockID   string

	// Read side.
	mu      sync.Mutex
	cond    *sync.Cond
	chunks  [][]byte
	readErr error
	closed  bool
	done    chan struct{}
	once    sync.Once

	// Write side: serializes Write and holds an incomplete UTF-8 tail.
	wmu sync.Mutex
	in  []byte

	// Events side.
	events chan StreamEvent

	// Pump-owned state; only run touches it outside Close.
	pumpCtx    context.Context
	pumpCancel context.CancelFunc
	ws         *websocket.Conn
	nonce      uint64
	token      [16]byte
	snapBytes  int64 // stream bytes the snapshot occupied
	parser     *streamParser
	snapDone   bool
	clientPtr  atomic.Pointer[Client] // for OnConnect before Dial returns
}

// OpenTerminalStream attaches the session on a dedicated control
// client, opens the block's terminal data stream, and returns once the
// control side is ready; the snapshot decode and live output flow
// through Read. endpoint "" resolves like Dial (REX_SERVER or the
// default).
func OpenTerminalStream(ctx context.Context, endpoint, sessionID, blockID string, opts *StreamOptions) (*TerminalStream, error) {
	if endpoint == "" {
		endpoint = ResolveEndpoint()
	}
	if opts == nil {
		opts = &StreamOptions{}
	}
	if !snapshotSupported {
		return nil, errors.New("rexconn: snapshot decoding needs linux/windows on amd64/arm64")
	}
	path, err := ghosttyPath(opts.GhosttyPath)
	if err != nil {
		return nil, err
	}
	if err := ghosttyLoad(path); err != nil {
		return nil, fmt.Errorf("rexconn: libghostty-vt: %w", err)
	}

	s := &TerminalStream{
		sessionID: sessionID,
		blockID:   blockID,
		done:      make(chan struct{}),
		events:    make(chan StreamEvent, 256),
		parser:    &streamParser{},
	}
	s.cond = sync.NewCond(&s.mu)

	// The control client re-attaches its session on every (re)connect:
	// block methods need the attachment. clientPtr may still be nil on
	// the first OnConnect; the explicit Attach below covers it.
	dopts := Options{
		Name:        opts.Name,
		Version:     opts.Version,
		Kind:        opts.Kind,
		Platform:    opts.Platform,
		NoReconnect: opts.NoReconnect,
		OnConnect: func(w *Welcome) {
			c := s.clientPtr.Load()
			if c == nil {
				return
			}
			cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = c.Attach(cctx, sessionID)
		},
	}
	client, err := DialContext(ctx, endpoint, dopts)
	if err != nil {
		return nil, err
	}
	s.client = client
	s.clientPtr.Store(client)

	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	err = client.Attach(cctx, sessionID)
	cancel()
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("rexconn: session.attach: %w", err)
	}

	s.pumpCtx, s.pumpCancel = context.WithCancel(context.Background())
	go s.run()
	return s, nil
}

// ghosttyPath resolves the libghostty-vt to decode snapshots with.
func ghosttyPath(explicit string) (string, error) {
	if explicit != "" {
		return explicit, nil
	}
	if p := os.Getenv("MYGO_GHOSTTY_VT"); p != "" {
		return p, nil
	}
	if GhosttyLibraryPath != nil {
		if p, err := GhosttyLibraryPath(); err == nil && p != "" {
			return p, nil
		}
	}
	return "", errors.New("rexconn: no libghostty-vt for snapshot decoding (set MYGO_GHOSTTY_VT)")
}

// Events returns the stream's control events: resize, theme, and
// child_exited as the server reports them. The channel stays open
// after Close; stop reading when Read fails or Close returns.
func (s *TerminalStream) Events() <-chan StreamEvent { return s.events }

// Nonce is the data channel's nonce, tagging its APC control messages.
func (s *TerminalStream) Nonce() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nonce
}

// Client is the stream's control connection, for calls the stream
// doesn't wrap (session.view, other blocks' methods).
func (s *TerminalStream) Client() *Client { return s.client }

// SessionID and BlockID name what the stream reads.
func (s *TerminalStream) SessionID() string { return s.sessionID }
func (s *TerminalStream) BlockID() string   { return s.blockID }

// fatalError marks a stream error no retry fixes: a bad snapshot, a
// refused handshake, a dead session.
type fatalError struct{ err error }

func (e fatalError) Error() string { return e.err.Error() }
func (e fatalError) Unwrap() error { return e.err }

// run owns the data connection's lifecycle: ticket handshake, snapshot
// decode, live relay, and resume across drops.
func (s *TerminalStream) run() {
	defer func() {
		s.pumpCancel()
		s.setReadErr(io.EOF)
		s.cond.Broadcast()
		// s.done is Close's to close; a stream that ends by itself
		// signals through Read's error instead.
	}()

	// First connect always takes a ticket: there is no stream to
	// resume yet. After the snapshot decodes, drops resume; a resume
	// the server refuses ends the stream — a fresh ticket would resend
	// the snapshot and replay scrollback the consumer already has.
	attempt := 0
	for {
		if s.isClosed() {
			return
		}
		var err error
		if s.snapDone {
			err = s.resumeOnce()
		} else {
			err = s.connectOnce()
		}
		if err == nil || s.isClosed() {
			return
		}
		var fe fatalError
		var ee *Error
		if errors.As(err, &fe) || (errors.As(err, &ee) && ee.Code == "data_rejected") {
			s.setReadErr(err)
			return
		}
		// Transport failures retry with backoff; the control client
		// reconnects on its own and data.connect waits for it. After
		// ~30 tries (minutes) the stream gives up and Read errors —
		// the caller re-attaches for a fresh snapshot.
		attempt++
		if attempt > 30 {
			s.setReadErr(err)
			return
		}
		backoff := time.Duration(100<<min(attempt, 6)) * time.Millisecond
		if backoff > 5*time.Second {
			backoff = 5 * time.Second
		}
		select {
		case <-s.done:
			return
		case <-time.After(backoff):
		}
	}
}

func (s *TerminalStream) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// connectOnce runs one ticket handshake and relays until the
// connection drops or the stream closes.
func (s *TerminalStream) connectOnce() error {
	ctx, cancel := context.WithTimeout(s.pumpCtx, 15*time.Second)
	tk, err := s.client.DataConnect(ctx, s.sessionID, s.blockID, DataRefTerminal, SubprotocolTerminal)
	if err == nil {
		var conn *websocket.Conn
		var w *dataWelcome
		conn, w, err = s.client.openData(ctx, SubprotocolTerminal, tk.Ticket)
		if err == nil {
			cancel()
			return s.relay(conn, w, false)
		}
	}
	cancel()
	return err
}

// resumeOnce runs one resume handshake with the latest token and the
// count of stream bytes consumed, then relays.
func (s *TerminalStream) resumeOnce() error {
	ctx, cancel := context.WithTimeout(s.pumpCtx, 15*time.Second)
	defer cancel()
	conn, w, err := s.client.resumeData(ctx, SubprotocolTerminal, s.token, s.received())
	if err != nil {
		return err
	}
	return s.relay(conn, w, true)
}

// received is the count of stream bytes consumed so far: the snapshot
// plus everything the parser processed (RESUME's offset).
func (s *TerminalStream) received() uint64 {
	return uint64(s.snapBytes) + uint64(s.parser.pos)
}

// relay serves one established data connection until it drops.
// resumed says the WELCOME came from RESUME: no snapshot follows and
// the parser keeps its place, minus a partial APC tail the server
// resends.
func (s *TerminalStream) relay(conn *websocket.Conn, w *dataWelcome, resumed bool) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		conn.Close(websocket.StatusNormalClosure, "")
		return nil
	}
	s.ws = conn
	s.nonce = w.Nonce
	s.token = w.Token
	if !resumed {
		// A fresh ticket's stream opens with the snapshot again.
		s.snapDone = false
		s.snapBytes = 0
		s.parser = &streamParser{nonce: w.Nonce}
	} else {
		// RESUME continues mid-stream: the server resends from the
		// first unprocessed byte, so a held partial APC starts over.
		s.parser.pending = nil
	}
	s.mu.Unlock()
	defer conn.Close(websocket.StatusNormalClosure, "")

	feed := &frameFeed{ws: conn}
	if !resumed {
		if debugStream {
			println("DBG relay: decoding snapshot")
		}
		vt, rest, used, err := snapshotVT(feed.pull)
		if err != nil {
			return fatalError{fmt.Errorf("rexconn: snapshot: %w", err)}
		}
		if debugStream {
			println("DBG relay: snapshot used", used, "vt", len(vt), "rest", len(rest), "feedbuf", len(feed.buf))
		}
		s.mu.Lock()
		s.snapBytes = int64(used)
		s.snapDone = true
		s.mu.Unlock()
		// The snapshot's restore goes first; the bytes the decoder
		// pulled past its end are live output, parsed like the rest.
		s.push(vt)
		if len(rest) > 0 {
			s.parserFeed(rest)
		}
		if len(feed.buf) > 0 {
			s.parserFeed(feed.buf)
			feed.buf = nil
		}
	}

	for {
		typ, data, err := conn.Read(s.pumpCtx)
		if debugStream && err != nil {
			println("DBG relay: ws read err")
		}
		if err != nil {
			// A normal or block-closed end is the stream's end; any
			// other drop is resumable within the grace window.
			switch dataCloseCode(err) {
			case dataCloseNormal, dataCloseEnded:
				return nil
			}
			return err
		}
		if typ != websocket.MessageBinary || len(data) == 0 {
			continue
		}
		if s.isClosed() {
			return nil
		}
		s.parserFeed(data)
	}
}

// debugStream enables pump diagnostics on stderr.
var debugStream = os.Getenv("KRX_DEBUG") != ""

// parserFeed runs one chunk of stream through the APC parser and
// queues what it yields: VT bytes for Read, events for Events.
func (s *TerminalStream) parserFeed(msg []byte) {
	vt, events := s.parser.feed(msg)
	if debugStream {
		println("DBG feed:", len(msg), "-> vt", len(vt), "events", len(events))
	}
	if len(vt) > 0 {
		s.push(vt)
	}
	for _, ev := range events {
		select {
		case s.events <- ev:
		case <-s.done:
			return
		}
	}
}

// push queues bytes for Read.
func (s *TerminalStream) push(p []byte) {
	if len(p) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.chunks = append(s.chunks, append([]byte(nil), p...))
	s.cond.Signal()
}

// setReadErr records the terminal error Read returns once drained.
func (s *TerminalStream) setReadErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.readErr == nil {
		s.readErr = err
	}
}

// Read returns the terminal's output: first the snapshot's restoring
// sequences, then the program's, with rex control messages removed.
// It returns io.EOF when the stream ends for good (block closed,
// normal end, or Close).
func (s *TerminalStream) Read(p []byte) (int, error) {
	s.mu.Lock()
	for len(s.chunks) == 0 && s.readErr == nil && !s.closed {
		s.cond.Wait()
	}
	if len(s.chunks) == 0 {
		err := s.readErr
		s.mu.Unlock()
		if s.closed || err == nil {
			return 0, io.EOF
		}
		return 0, err
	}
	b := s.chunks[0]
	n := copy(p, b)
	if n == len(b) {
		s.chunks = s.chunks[1:]
	} else {
		s.chunks[0] = b[n:]
	}
	s.mu.Unlock()
	return n, nil
}

// Write types input into the terminal through terminal.write. Bytes
// are held to UTF-8 boundaries: the method carries a JSON string, so a
// rune split across writes waits for the rest rather than corrupt.
func (s *TerminalStream) Write(p []byte) (int, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if s.isClosed() {
		return 0, io.ErrClosedPipe
	}
	s.in = append(s.in, p...)
	n := utf8PrefixLen(s.in)
	if n == 0 {
		return len(p), nil
	}
	data := append([]byte(nil), s.in[:n]...)
	s.in = append(s.in[:0], s.in[n:]...)

	// terminal.write carries the text in one JSON string on a
	// connection whose messages cap at 1 MiB: a large paste goes in
	// chunks, each still on a rune boundary.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for len(data) > 0 {
		m := utf8ChunkLen(data, 256<<10)
		if err := s.client.TerminalWrite(ctx, s.sessionID, s.blockID, string(data[:m])); err != nil {
			return 0, err
		}
		data = data[m:]
	}
	return len(p), nil
}

// utf8ChunkLen returns the largest prefix of b of at most limit bytes
// that ends on a rune boundary; invalid bytes count as one-byte runes.
func utf8ChunkLen(b []byte, limit int) int {
	if len(b) <= limit {
		return len(b)
	}
	i := 0
	for i < len(b) {
		_, size := utf8.DecodeRune(b[i:])
		if i+size > limit {
			break
		}
		i += size
	}
	return i
}

// utf8PrefixLen returns how many leading bytes of b form complete
// UTF-8 sequences; invalid bytes count as complete (the server's JSON
// string replaces them, the best a text channel can do).
func utf8PrefixLen(b []byte) int {
	i := 0
	for i < len(b) {
		if !utf8.FullRune(b[i:]) {
			break
		}
		_, size := utf8.DecodeRune(b[i:])
		i += size
	}
	return i
}

// Resize requests a terminal size through terminal.resize. The server
// applies it at once when this client owns the block or none does;
// ownership is claimed with Own.
func (s *TerminalStream) Resize(cols, rows, cellW, cellH int) error {
	args := map[string]any{"columns": cols, "rows": rows}
	if cellW > 0 && cellH > 0 {
		args["cell_width_px"] = cellW
		args["cell_height_px"] = cellH
	}
	return s.blockCall("resize", args, nil)
}

// Theme replaces the terminal's default colors through set_theme.
// Colors are "#RRGGBB" or "RRGGBB"; palette entries "i=#RRGGBB" for
// ANSI index i (0-255); scheme "light" or "dark" ("" lets the server
// decide).
func (s *TerminalStream) Theme(foreground, background, cursor, scheme string, palette []string) error {
	args := map[string]any{}
	if foreground != "" {
		args["foreground"] = foreground
	}
	if background != "" {
		args["background"] = background
	}
	if cursor != "" {
		args["cursor"] = cursor
	}
	if len(palette) > 0 {
		args["palette"] = palette
	}
	if scheme != "" {
		args["scheme"] = scheme
	}
	return s.blockCall("set_theme", args, nil)
}

// Clear clears the screen and scrollback, keeping the current line,
// through terminal.clear. It changes nothing while a full-screen
// program runs.
func (s *TerminalStream) Clear() error { return s.blockCall("clear", nil, nil) }

// Reset resets the terminal to its starting state and clears screen and
// scrollback; the program keeps running.
func (s *TerminalStream) Reset() error { return s.blockCall("reset", nil, nil) }

// Own claims the block for this stream's client through
// session.own_block, so its resize and theme requests apply at once.
func (s *TerminalStream) Own() error {
	return s.client.Call(context.Background(), "session.own_block", map[string]any{
		"session_id": s.sessionID,
		"block_ids":  []string{s.blockID},
		"mode":       "take",
	}, nil)
}

// Disown gives up this stream's claim on the block.
func (s *TerminalStream) Disown() error {
	return s.client.Call(context.Background(), "session.disown_block", map[string]any{
		"session_id": s.sessionID,
		"block_ids":  []string{s.blockID},
	}, nil)
}

// Size returns the terminal's size, cell pixels, and owner through
// terminal.size. Owner is a client id, "" when none owns the block.
func (s *TerminalStream) Size() (cols, rows, cellW, cellH int, owner string, err error) {
	var res struct {
		Columns      int    `json:"columns"`
		Rows         int    `json:"rows"`
		CellWidthPx  int    `json:"cell_width_px"`
		CellHeightPx int    `json:"cell_height_px"`
		Owner        string `json:"owner"`
	}
	if err := s.blockCall("size", nil, &res); err != nil {
		return 0, 0, 0, 0, "", err
	}
	return res.Columns, res.Rows, res.CellWidthPx, res.CellHeightPx, res.Owner, nil
}

// Format calls terminal.format and returns the content, reading the
// rest through blob_read when the server pages it. format is "text",
// "html", or "vt"; trim and unwrap apply to text.
func (s *TerminalStream) Format(format string, trim, unwrap bool, maxBytes int) (string, error) {
	args := map[string]any{"format": format}
	if trim {
		args["trim"] = true
	}
	if unwrap {
		args["unwrap"] = true
	}
	if maxBytes > 0 {
		args["max_bytes"] = maxBytes
	}
	return s.formatAll(context.Background(), args)
}

// FormatVT returns the terminal's whole state — scrollback, screen,
// styles, modes, cursor — as restoring escape sequences, the same dump
// a fresh stream's snapshot decodes to. It is the resync path when the
// consumer's state is lost.
func (s *TerminalStream) FormatVT(ctx context.Context) ([]byte, error) {
	args := map[string]any{"format": "vt"}
	for _, k := range []string{
		"extra_charsets", "extra_cursor", "extra_hyperlink", "extra_keyboard",
		"extra_kitty_keyboard", "extra_modes", "extra_palette", "extra_protection",
		"extra_pwd", "extra_scrolling_region", "extra_style", "extra_tabstops",
	} {
		args[k] = true
	}
	content, err := s.formatAll(ctx, args)
	return []byte(content), err
}

// TerminalFormat calls com.superlogical.terminal.format on a block and
// returns the whole content, following blob_read when the server pages
// it. args are the method's own: format ("text", "html", "vt"), trim,
// unwrap, extra_*, max_bytes.
func (c *Client) TerminalFormat(ctx context.Context, sessionID, blockID string, args map[string]any) (string, error) {
	var res struct {
		Content string `json:"content"`
		ID      int64  `json:"id"`
	}
	if err := c.BlockMethod(ctx, sessionID, blockID, "format", args, &res); err != nil {
		return "", err
	}
	var b strings.Builder
	b.WriteString(res.Content)
	for res.ID != 0 {
		var part struct {
			Content string `json:"content"`
			ID      int64  `json:"id"`
		}
		if err := c.BlockMethod(ctx, sessionID, blockID, "blob_read", map[string]any{
			"id":        res.ID,
			"offset":    b.Len(),
			"max_bytes": 960 << 10,
		}, &part); err != nil {
			return "", err
		}
		b.WriteString(part.Content)
		res = part
	}
	return b.String(), nil
}

// formatAll runs terminal.format and follows blob_read until the whole
// output is in hand.
func (s *TerminalStream) formatAll(ctx context.Context, args map[string]any) (string, error) {
	return s.client.TerminalFormat(ctx, s.sessionID, s.blockID, args)
}

// blockCall invokes a com.superlogical.terminal block method by short
// name.
func (s *TerminalStream) blockCall(method string, args, out any) error {
	return s.blockCallCtx(context.Background(), method, args, out)
}

func (s *TerminalStream) blockCallCtx(ctx context.Context, method string, args, out any) error {
	return s.client.BlockMethod(ctx, s.sessionID, s.blockID, method, args, out)
}

// Close ends the stream: the pump stops, the data connection closes,
// and the stream's own control client closes with it. Input still
// buffered as an incomplete UTF-8 tail is dropped.
func (s *TerminalStream) Close() error {
	s.once.Do(func() {
		s.mu.Lock()
		s.closed = true
		ws := s.ws
		s.mu.Unlock()
		s.pumpCancel()
		close(s.done)
		if ws != nil {
			ws.Close(websocket.StatusNormalClosure, "")
		}
		s.setReadErr(io.EOF)
		s.cond.Broadcast()
		if s.client != nil {
			s.client.Close()
		}
	})
	return nil
}

// --- stream parsing ---

var (
	apcPrefix     = []byte("\x1b_rex1;")
	apcTerminator = []byte("\x1b\\")
	maxAPC        = 4096
)

// streamParser lifts rex1 APC control messages out of the byte stream,
// counting the bytes it consumes for RESUME. pos is the count of stream
// bytes fully processed: everything fed minus a partial APC tail still
// held.
type streamParser struct {
	nonce   uint64 // this channel's APC nonce
	pending []byte // partial APC tail, unprocessed
	pos     int64  // consumed stream bytes (post-snapshot)
}

// feed consumes one chunk of raw stream and returns the VT bytes to
// forward and the control events found.
func (p *streamParser) feed(msg []byte) (vt []byte, events []StreamEvent) {
	oldPending := len(p.pending)
	data := append(p.pending, msg...)
	p.pending = p.pending[:0]
	vt, events = p.apc(data)
	// pos counts what left the parser for good: all of msg plus the
	// old pending it absorbed, minus what is still held.
	p.pos += int64(len(msg)) + int64(oldPending) - int64(len(p.pending))
	return vt, events
}

// apc lifts the rex1 APC control messages out of the stream, returning
// the VT bytes and the events. Incomplete APCs are held in pending.
func (p *streamParser) apc(data []byte) (vt []byte, events []StreamEvent) {
	for len(data) > 0 {
		i := bytes.Index(data, apcPrefix)
		if i < 0 {
			// No APC start: but a partial prefix may sit at the end.
			keep := partialPrefixLen(data, apcPrefix)
			if keep > 0 {
				vt = append(vt, data[:len(data)-keep]...)
				p.pending = append(p.pending, data[len(data)-keep:]...)
			} else {
				vt = append(vt, data...)
			}
			return vt, events
		}
		vt = append(vt, data[:i]...)
		rest := data[i:]
		// Find the terminator.
		j := bytes.Index(rest[len(apcPrefix):], apcTerminator)
		if j < 0 {
			if len(rest) > maxAPC {
				// Not a real APC: emit it as ordinary bytes.
				vt = append(vt, rest...)
				return vt, events
			}
			// Incomplete: hold from the prefix on.
			p.pending = append(p.pending, rest...)
			return vt, events
		}
		end := len(apcPrefix) + j + len(apcTerminator)
		seq := rest[:end]
		data = rest[end:]
		if ev, ok := p.parseAPC(seq); ok {
			events = append(events, ev)
		} else {
			vt = append(vt, seq...) // not ours: a program's own APC
		}
	}
	return vt, events
}

// parseAPC decodes one complete APC sequence; ok is false when its
// nonce isn't this channel's, so the caller passes it through.
func (p *streamParser) parseAPC(seq []byte) (StreamEvent, bool) {
	// seq = ESC _ rex1 ; <nonce> ; <json> ESC \
	body := seq[len(apcPrefix) : len(seq)-len(apcTerminator)]
	semi := bytes.IndexByte(body, ';')
	if semi < 0 {
		return StreamEvent{}, false
	}
	nonce, err := strconv.ParseUint(string(body[:semi]), 10, 64)
	if err != nil || nonce != p.nonce {
		return StreamEvent{}, false
	}
	var raw struct {
		Type         string   `json:"type"`
		Cols         int      `json:"cols"`
		Rows         int      `json:"rows"`
		CellWidthPx  int      `json:"cell_width_px"`
		CellHeightPx int      `json:"cell_height_px"`
		Owner        *string  `json:"owner"`
		Foreground   string   `json:"foreground"`
		Background   string   `json:"background"`
		Cursor       string   `json:"cursor"`
		Palette      []string `json:"palette"`
		Scheme       string   `json:"scheme"`
		ExitCode     int      `json:"exit_code"`
	}
	if json.Unmarshal(body[semi+1:], &raw) != nil {
		return StreamEvent{}, false
	}
	ev := StreamEvent{Type: raw.Type}
	switch raw.Type {
	case "resize":
		ev.Cols, ev.Rows = raw.Cols, raw.Rows
		ev.CellWidth, ev.CellHeight = raw.CellWidthPx, raw.CellHeightPx
		if raw.Owner != nil {
			ev.Owner = *raw.Owner
		}
	case "theme":
		ev.Foreground, ev.Background, ev.Cursor = raw.Foreground, raw.Background, raw.Cursor
		ev.Palette, ev.Scheme = raw.Palette, raw.Scheme
	case "child_exited":
		ev.ExitCode = raw.ExitCode
	default:
		return StreamEvent{}, false
	}
	return ev, true
}

// partialPrefixLen returns how many trailing bytes of b are a proper
// prefix of sub (a split APC introducer), 0 when none.
func partialPrefixLen(b, sub []byte) int {
	max := len(sub) - 1
	if len(b) < max {
		max = len(b)
	}
	for n := max; n > 0; n-- {
		if bytes.HasPrefix(b[len(b)-n:], sub[:n]) {
			return n
		}
	}
	return 0
}

// frameFeed reads the data connection for the snapshot decoder: whole
// binary frames of the stream, whose unread part buf holds.
type frameFeed struct {
	ws  *websocket.Conn
	buf []byte
	err error
}

// pull copies the feed's buffered bytes into p for the decoder; -1 on
// error, 0 at the stream's end.
func (f *frameFeed) pull(p []byte) int {
	for len(f.buf) == 0 && f.err == nil {
		var typ websocket.MessageType
		var data []byte
		typ, data, f.err = f.ws.Read(context.Background())
		if typ != websocket.MessageBinary && f.err == nil {
			continue
		}
		f.buf = data
	}
	if len(f.buf) == 0 {
		if f.err != nil {
			return -1
		}
		return 0
	}
	n := copy(p, f.buf)
	f.buf = f.buf[n:]
	return n
}
