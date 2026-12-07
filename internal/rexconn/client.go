// Package rexconn is a Go client for the rex server control protocol
// (rex.control.v1) and the data-connection handshake used for block streams
// (rex.data.terminal.v1). See PROTOCOL.md for the wire format.
package rexconn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// Protocol constants.
const (
	// ControlProtocol is the WebSocket subprotocol of the control connection.
	ControlProtocol = "rex.control.v1"
	// TerminalDataProtocol is the subprotocol of a terminal data stream.
	TerminalDataProtocol = "rex.data.terminal.v1"

	// ControlPath is the HTTP path of the control WebSocket endpoint.
	ControlPath = "/api/control"
	// DataPath is the HTTP path of the data WebSocket endpoint.
	DataPath = "/api/data"

	// APIServerRevision is the newest API revision this client speaks.
	// It matches rex 0.1.0-preview.25's api revision.
	APIServerRevision = 24
)

// DefaultEndpoint is where the per-user rex server listens on Linux
// when nothing else says otherwise: the runtime directory's socket. It is
// a fallback only — ResolveEndpoint derives the real one per user.
const DefaultEndpoint = "unix:///run/user/1000/rex/server.sock"

// EndpointEnvVar overrides the default endpoint when set.
const EndpointEnvVar = "REX_SERVER"

// Close reasons the server uses, for logging and reconnect decisions.
const (
	closeReasonKeepaliveTimeout = "keepalive timeout"
	closeReasonEventBacklog     = "event backlog exceeded"
	closeReasonProtocolError    = "protocol error"
	closeReasonBlockClosed      = "block closed"
	closeReasonDataRejected     = "data handshake rejected"
)

// Error is a typed rex failure: an API error returned in a response, a
// protocol violation, or a transport failure.
type Error struct {
	// Code is the API error code (bad_request, not_found, conflict, ...).
	// Empty for transport and protocol errors.
	Code string
	// Message is the human-readable detail.
	Message string
	// Status is the HTTP-like status the server assigned (400, 404, ...).
	Status int
	// Method is the API method that failed, when known.
	Method string
	// Err is the underlying transport/protocol error, when any.
	Err error
}

func (e *Error) Error() string {
	var b strings.Builder
	if e.Method != "" {
		b.WriteString(e.Method)
		b.WriteString(": ")
	}
	if e.Code != "" {
		b.WriteString(e.Code)
		if e.Status != 0 {
			fmt.Fprintf(&b, " (%d)", e.Status)
		}
		b.WriteString(": ")
	}
	b.WriteString(e.Message)
	if e.Err != nil {
		fmt.Fprintf(&b, " (%v)", e.Err)
	}
	return b.String()
}

func (e *Error) Unwrap() error { return e.Err }

// APIError returns the *Error if err is one.
func APIError(err error) (*Error, bool) {
	var e *Error
	if errors.As(err, &e) && e.Code != "" {
		return e, true
	}
	return nil, false
}

// IsNotFound reports whether err is a not_found/session_not_found API error.
func IsNotFound(err error) bool {
	e, ok := APIError(err)
	return ok && (e.Code == "not_found" || e.Code == "session_not_found" || e.Code == "method_not_found")
}

// Event is one server event delivered on the control connection.
type Event struct {
	// Seq is the per-connection event sequence number (starts at 1).
	// After a reconnect it restarts at 1, so consumers must not assume
	// it is monotonic across the lifetime of the Client.
	Seq uint64
	// Type is the event name, e.g. "session_created", "session_event",
	// "block_event", "client_joined", "keymap_changed".
	Type string
	// SessionID is set for events wrapped in session_event.
	SessionID string
	// BlockID is set for events wrapped in block_event.
	BlockID string
	// CreatorName is the block creator for block events.
	CreatorName string
	// Name is the block event's short name for block events.
	Name string
	// Payload is the event's own fields (the inner payload object).
	Payload json.RawMessage
	// Raw is the whole inner event object {"type":...,"payload":{...}}.
	Raw json.RawMessage
}

// Welcome is the server's greeting on the control connection.
type Welcome struct {
	Protocol          string `json:"protocol"`
	MaxMessageBytes   int64  `json:"max_message_bytes"`
	APIServerRevision int    `json:"api_server_revision"`
	APIMinRevision    int    `json:"api_min_revision"`
	APICLientRevision int    `json:"api_revision"`
	ClientID          string `json:"-"`
	ReconnectToken    string `json:"-"`
	Resumed           bool   `json:"-"`
}

// Options configures a Client.
type Options struct {
	// Name, Version, Kind, Platform identify this client in the hello.
	// Defaults: name "kero", kind "cli", platform from runtime.GOOS.
	Name     string
	Version  string
	Kind     string
	Platform string
	// Label is an optional client label shown to people.
	Label string
	// APIMinRevision is the oldest API revision the client can speak.
	// Zero means "all revisions from 0".
	APIMinRevision int
	// ReconnectToken resumes a previous client. Empty starts a new one.
	ReconnectToken string
	// HandshakeTimeout bounds the WebSocket upgrade + hello/welcome.
	// Default 10 s.
	HandshakeTimeout time.Duration
	// CallTimeout bounds a single Call when the caller's context has no
	// deadline. Default 30 s.
	CallTimeout time.Duration
	// PingInterval is how often the client pings the server.
	// The server pings every 120 s and closes after ~3 missed pongs;
	// matching that cadence is enough. Default 60 s; <=0 disables.
	PingInterval time.Duration
	// EventBuffer is the capacity of the Events() channel.
	// Default 1024. When full, the oldest event is dropped.
	EventBuffer int
	// OnConnect, if set, is called each time a new control connection is
	// established (initial dial and every reconnect). It receives the
	// welcome. Use it to re-attach sessions and re-issue data tickets.
	OnConnect func(w *Welcome)
	// OnDisconnect, if set, is called when the control connection drops.
	// The error is nil on a clean Close.
	OnDisconnect func(err error)
	// NoReconnect disables transparent reconnect with backoff.
	// Default false: the client reconnects automatically.
	NoReconnect bool
	// ReconnectMin/Max bound the backoff. Defaults 100ms / 10s.
	ReconnectMin, ReconnectMax time.Duration
	// MaxMessageBytes caps incoming WS messages. Default 4 MiB
	// (server allows 1 MiB; we leave headroom).
	MaxMessageBytes int64
	// HTTPClient overrides the HTTP client used for the WebSocket
	// handshake. Its Transport.DialContext must return the transport
	// connection (unix socket, TCP, ssh-forwarded socket). When nil, a
	// default is built from the endpoint.
	HTTPClient *http.Client
	// DialContext, when set, replaces HTTPClient's dial: it is called with
	// the endpoint's network/address ("unix", path or "tcp", addr).
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)
}

// Client is a rex control-protocol client.
type Client struct {
	opts Options

	mu      sync.Mutex
	conn    *websocket.Conn
	welcome *Welcome
	closed  bool
	closing chan struct{}
	dialing bool

	pendingMu sync.Mutex
	pending   map[string]chan *responseMsg
	nextID    atomic.Uint64

	events    chan Event
	eventsMu  sync.Mutex
	eventsOff bool // set when consumer asked to stop

	writeMu sync.Mutex // serializes WS writes (requests + pings share it)

	connCtx    context.Context
	connCancel context.CancelFunc

	reconnectToken atomic.Value // string
	dialBackoff    atomic.Int64 // last dial time for backoff jitter

	dialerMu sync.Mutex
	dialer   *endpointDialer
}

type responseMsg struct {
	payload json.RawMessage
	err     *Error
	seq     uint64
}

// Endpoint describes a parsed rex server endpoint.
type Endpoint struct {
	// Scheme is "unix", "tcp", "ws", or "wss".
	Scheme string
	// Path is the socket path for unix:// endpoints.
	Path string
	// Host and Port are for tcp://, ws://, wss://.
	Host string
	Port string
}

// ParseEndpoint parses "unix:///path/to.sock", "tcp://host:port",
// "ws://host/path", or a bare "/path/to.sock" (treated as unix).
func ParseEndpoint(s string) (*Endpoint, error) {
	if s == "" {
		return nil, errors.New("rexconn: empty endpoint")
	}
	if strings.HasPrefix(s, "/") || strings.HasPrefix(s, "~") {
		if strings.HasPrefix(s, "~/") {
			home, err := os.UserHomeDir()
			if err != nil {
				return nil, fmt.Errorf("rexconn: expand ~: %w", err)
			}
			s = home + s[1:]
		}
		return &Endpoint{Scheme: "unix", Path: s}, nil
	}
	u, err := url.Parse(s)
	if err != nil {
		return nil, fmt.Errorf("rexconn: parse endpoint %q: %w", s, err)
	}
	e := &Endpoint{Scheme: u.Scheme, Host: u.Hostname(), Port: u.Port(), Path: u.Path}
	switch u.Scheme {
	case "unix":
		if u.Path == "" {
			return nil, fmt.Errorf("rexconn: unix endpoint %q has no path", s)
		}
		e.Path = u.Path
	case "tcp", "ws", "wss":
		if e.Host == "" {
			return nil, fmt.Errorf("rexconn: endpoint %q has no host", s)
		}
		if e.Port == "" {
			if u.Scheme == "wss" {
				e.Port = "443"
			} else {
				e.Port = "80"
			}
		}
	default:
		return nil, fmt.Errorf("rexconn: unsupported endpoint scheme %q (want unix, tcp, ws, wss)", u.Scheme)
	}
	return e, nil
}

// ResolveEndpoint resolves the rex server endpoint: REX_SERVER env var
// first, then the per-user default of the platform — the runtime
// directory's socket, as rex itself finds it ($XDG_RUNTIME_DIR/rex, else
// /run/user/<uid>/rex on Linux) — and finally the compile-time default.
func ResolveEndpoint() string {
	if s := os.Getenv(EndpointEnvVar); s != "" {
		return s
	}
	if runtime.GOOS == "windows" {
		// rex on Windows listens on a named pipe; kero's remote bridge
		// normally forwards a unix socket instead. Fall back to env or
		// the well-known pipe path when nothing else is set.
		if p := namedPipeEndpoint(); p != "" {
			return p
		}
		return DefaultEndpoint
	}
	if p := userRuntimeSocket(); p != "" {
		return "unix://" + p
	}
	return DefaultEndpoint
}

// userRuntimeSocket is the per-user rex server socket on Linux and the
// BSDs: $XDG_RUNTIME_DIR/rex/server.sock when the variable is set, else
// /run/user/<uid>/rex/server.sock, which is where systemd puts the
// runtime directory of every user, root's included. "" when neither can
// be said (no runtime directory, as a bare macOS).
func userRuntimeSocket() string {
	if runtime.GOOS == "darwin" || runtime.GOOS == "windows" {
		return ""
	}
	if d := os.Getenv("XDG_RUNTIME_DIR"); d != "" {
		return d + "/rex/server.sock"
	}
	return fmt.Sprintf("/run/user/%d/rex/server.sock", os.Getuid())
}

// namedPipeEndpoint returns the Windows named-pipe endpoint rex uses, if
// the runtime directory is known.
func namedPipeEndpoint() string {
	if d := os.Getenv("REX_RUNTIME_DIR"); d != "" {
		return "tcp://" + d + "/rex/server.pipe" // placeholder; refined by W5 packaging
	}
	return ""
}

// endpointDialer opens transport connections for an endpoint.
type endpointDialer struct {
	ep *Endpoint
}

func (d *endpointDialer) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	var nd net.Dialer
	switch d.ep.Scheme {
	case "unix":
		return nd.DialContext(ctx, "unix", d.ep.Path)
	case "tcp":
		return nd.DialContext(ctx, "tcp", net.JoinHostPort(d.ep.Host, d.ep.Port))
	case "ws", "wss":
		// For ws/wss endpoints we let http.Transport dial TCP/TLS itself.
		return nd.DialContext(ctx, network, address)
	}
	return nil, fmt.Errorf("rexconn: cannot dial endpoint scheme %q", d.ep.Scheme)
}

// wsURL returns the WebSocket URL for a path on this endpoint.
func (e *Endpoint) wsURL(path string) string {
	switch e.Scheme {
	case "unix":
		return "ws://localhost" + path
	case "tcp":
		return "ws://" + net.JoinHostPort(e.Host, e.Port) + path
	case "ws":
		return "ws://" + net.JoinHostPort(e.Host, e.Port) + path
	case "wss":
		return "wss://" + net.JoinHostPort(e.Host, e.Port) + path
	}
	return ""
}

// Dial connects to the rex server at endpoint (see Endpoint for the
// resolution order) and performs the control handshake: WebSocket upgrade,
// hello, welcome.
func Dial(endpoint string) (*Client, error) {
	return DialContext(context.Background(), endpoint, Options{})
}

// DialContext is Dial with options and a context for the initial connect.
func DialContext(ctx context.Context, endpoint string, opts Options) (*Client, error) {
	if endpoint == "" {
		endpoint = ResolveEndpoint()
	}
	ep, err := ParseEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	if opts.Name == "" {
		opts.Name = "kero"
	}
	if opts.Kind == "" {
		opts.Kind = "cli"
	}
	if opts.Platform == "" {
		opts.Platform = runtime.GOOS
	}
	if opts.HandshakeTimeout <= 0 {
		opts.HandshakeTimeout = 10 * time.Second
	}
	if opts.CallTimeout <= 0 {
		opts.CallTimeout = 30 * time.Second
	}
	if opts.PingInterval == 0 {
		opts.PingInterval = 60 * time.Second
	}
	if opts.EventBuffer <= 0 {
		opts.EventBuffer = 1024
	}
	if opts.ReconnectMin <= 0 {
		opts.ReconnectMin = 100 * time.Millisecond
	}
	if opts.ReconnectMax <= 0 {
		opts.ReconnectMax = 10 * time.Second
	}
	if opts.MaxMessageBytes <= 0 {
		opts.MaxMessageBytes = 4 << 20
	}
	c := &Client{
		opts:    opts,
		pending: map[string]chan *responseMsg{},
		events:  make(chan Event, opts.EventBuffer),
		closing: make(chan struct{}),
		dialer:  &endpointDialer{ep: ep},
	}
	c.reconnectToken.Store("")
	if opts.ReconnectToken != "" {
		c.reconnectToken.Store(opts.ReconnectToken)
	}

	if err := c.connect(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

// connect performs one dial + handshake. On success conn/welcome are set
// and the read loop is running.
func (c *Client) connect(ctx context.Context) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("rexconn: client is closed")
	}
	if c.conn != nil {
		// already connected
		c.mu.Unlock()
		return nil
	}
	if c.dialing {
		c.mu.Unlock()
		return errors.New("rexconn: connect already in progress")
	}
	c.dialing = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.dialing = false
		c.mu.Unlock()
	}()

	dctx, dcancel := context.WithTimeout(ctx, c.opts.HandshakeTimeout)
	defer dcancel()

	conn, welcome, err := c.openControl(dctx)
	if err != nil {
		return err
	}

	c.connCtx, c.connCancel = context.WithCancel(context.Background())

	c.mu.Lock()
	c.conn = conn
	c.welcome = welcome
	c.mu.Unlock()

	go c.readLoop(conn)
	go c.pingLoop(conn)

	if c.opts.OnConnect != nil {
		go c.opts.OnConnect(welcome)
	}
	return nil
}

// openControl does the WebSocket upgrade to /api/control and the
// hello/welcome exchange.
func (c *Client) openControl(ctx context.Context) (*websocket.Conn, *Welcome, error) {
	ep := c.dialer.ep
	opts := &websocket.DialOptions{
		Subprotocols:    []string{ControlProtocol},
		CompressionMode: websocket.CompressionDisabled, // hello must stay small/plain
	}
	if c.opts.HTTPClient != nil {
		opts.HTTPClient = c.opts.HTTPClient
	} else {
		opts.HTTPClient = &http.Client{Transport: &http.Transport{
			DialContext: c.dialer.dialContext,
		}}
	}

	u := ep.wsURL(ControlPath)
	conn, resp, err := websocket.Dial(ctx, u, opts)
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		return nil, nil, &Error{Message: fmt.Sprintf("dial %s: %v", u, err), Err: err}
	}
	if resp != nil && resp.Body != nil {
		resp.Body.Close()
	}
	if sp := conn.Subprotocol(); sp != ControlProtocol {
		conn.Close(websocket.StatusProtocolError, "subprotocol")
		return nil, nil, &Error{Message: fmt.Sprintf("server negotiated subprotocol %q, want %q", sp, ControlProtocol)}
	}
	conn.SetReadLimit(c.opts.MaxMessageBytes)

	// hello
	hello := map[string]any{
		"type":             "hello",
		"api_revision":     APIServerRevision,
		"api_min_revision": c.opts.APIMinRevision,
	}
	if tok, _ := c.reconnectToken.Load().(string); tok != "" {
		hello["reconnect_token"] = tok
	}
	client := map[string]any{}
	if c.opts.Name != "" {
		client["name"] = c.opts.Name
	}
	if c.opts.Version != "" {
		client["version"] = c.opts.Version
	}
	if c.opts.Kind != "" {
		client["kind"] = c.opts.Kind
	}
	if c.opts.Platform != "" {
		client["platform"] = c.opts.Platform
	}
	if c.opts.Label != "" {
		client["label"] = c.opts.Label
	}
	if len(client) > 0 {
		hello["client"] = client
	}
	hb, err := json.Marshal(hello)
	if err != nil {
		conn.CloseNow()
		return nil, nil, err
	}
	if len(hb) > 512 {
		// spec: keep hello under 512 bytes; ours is tiny anyway.
	}
	if err := conn.Write(ctx, websocket.MessageText, hb); err != nil {
		conn.CloseNow()
		return nil, nil, &Error{Message: "write hello", Err: err}
	}

	// welcome (first server message)
	mt, data, err := conn.Read(ctx)
	if err != nil {
		conn.CloseNow()
		return nil, nil, &Error{Message: "read welcome", Err: err}
	}
	if mt != websocket.MessageText {
		conn.Close(websocket.StatusProtocolError, "welcome not text")
		return nil, nil, &Error{Message: "welcome was not a text message"}
	}
	var env struct {
		Type     string `json:"type"`
		Protocol string `json:"protocol"`
		Limits   struct {
			MaxMessageBytes int64 `json:"max_message_bytes"`
		} `json:"limits"`
		Client *struct {
			ID             string `json:"id"`
			ReconnectToken string `json:"reconnect_token"`
			Resumed        bool   `json:"resumed"`
		} `json:"client"`
		APIRevision       int `json:"api_revision"`
		APIServerRevision int `json:"api_server_revision"`
		APIMinRevision    int `json:"api_min_revision"`
	}
	if err := json.Unmarshal(data, &env); err != nil {
		conn.Close(websocket.StatusProtocolError, "welcome not json")
		return nil, nil, &Error{Message: "welcome is not JSON", Err: err}
	}
	if env.Type != "welcome" {
		conn.Close(websocket.StatusProtocolError, "first message not welcome")
		return nil, nil, &Error{Message: fmt.Sprintf("first message type %q, want welcome", env.Type)}
	}
	if env.Protocol != ControlProtocol {
		conn.Close(websocket.StatusProtocolError, "protocol mismatch")
		return nil, nil, &Error{Message: fmt.Sprintf("welcome protocol %q, want %q", env.Protocol, ControlProtocol)}
	}
	w := &Welcome{
		Protocol:          env.Protocol,
		MaxMessageBytes:   env.Limits.MaxMessageBytes,
		APIServerRevision: env.APIServerRevision,
		APIMinRevision:    env.APIMinRevision,
		APICLientRevision: env.APIRevision,
	}
	if env.Client != nil {
		w.ClientID = env.Client.ID
		w.ReconnectToken = env.Client.ReconnectToken
		w.Resumed = env.Client.Resumed
	}
	if w.MaxMessageBytes > 0 && w.MaxMessageBytes < c.opts.MaxMessageBytes {
		conn.SetReadLimit(w.MaxMessageBytes)
	}
	if w.ReconnectToken != "" {
		c.reconnectToken.Store(w.ReconnectToken)
	}
	return conn, w, nil
}

// readLoop consumes control messages until the connection dies.
func (c *Client) readLoop(conn *websocket.Conn) {
	defer func() {
		c.connectionLost(conn, nil)
	}()
	for {
		mt, data, err := conn.Read(c.connCtx)
		if err != nil {
			c.connectionLost(conn, err)
			return
		}
		if mt != websocket.MessageText {
			// Binary on control is a protocol error; the server will close.
			continue
		}
		c.dispatch(data)
	}
}

// dispatch routes one incoming JSON message.
func (c *Client) dispatch(data []byte) {
	var head struct {
		Type string `json:"type"`
		ID   string `json:"id"`
	}
	if err := json.Unmarshal(data, &head); err != nil || head.Type == "" {
		return // not ours to handle; server enforces protocol
	}
	switch head.Type {
	case "response":
		c.handleResponse(data)
	case "event":
		c.handleEvent(data)
	default:
		// welcome already consumed; unknown types are skipped per spec.
	}
}

type wireResponse struct {
	Type    string          `json:"type"`
	ID      string          `json:"id"`
	Seq     uint64          `json:"seq"`
	Payload json.RawMessage `json:"payload"`
	Error   *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		Status  int    `json:"status"`
	} `json:"error"`
}

func (c *Client) handleResponse(data []byte) {
	var r wireResponse
	if err := json.Unmarshal(data, &r); err != nil {
		return
	}
	c.pendingMu.Lock()
	ch, ok := c.pending[r.ID]
	if ok {
		delete(c.pending, r.ID)
	}
	c.pendingMu.Unlock()
	if !ok {
		return // late response after reconnect/timeout
	}
	msg := &responseMsg{seq: r.Seq}
	if r.Error != nil {
		msg.err = &Error{
			Code:    r.Error.Code,
			Message: r.Error.Message,
			Status:  r.Error.Status,
		}
	} else {
		msg.payload = r.Payload
	}
	select {
	case ch <- msg:
	default:
	}
}

// handleEvent unwraps session_event/block_event into a flat Event.
func (c *Client) handleEvent(data []byte) {
	var env struct {
		Type    string          `json:"type"`
		Seq     uint64          `json:"seq"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(data, &env); err != nil || env.Type != "event" {
		return
	}
	var inner struct {
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(env.Payload, &inner); err != nil {
		return
	}
	ev := Event{
		Seq:     env.Seq,
		Type:    inner.Type,
		Payload: inner.Payload,
		Raw:     env.Payload,
	}
	// Server-level events like session_destroyed carry session_id inside
	// their own payload.
	if inner.Type != "session_event" {
		var probe struct {
			SessionID string `json:"session_id"`
		}
		if json.Unmarshal(inner.Payload, &probe) == nil {
			ev.SessionID = probe.SessionID
		}
	}
	// Unwrap session_event and block_event one level each.
	if inner.Type == "session_event" {
		var se struct {
			SessionID string          `json:"session_id"`
			Event     json.RawMessage `json:"event"`
		}
		if json.Unmarshal(inner.Payload, &se) == nil {
			ev.SessionID = se.SessionID
			var be struct {
				Type        string          `json:"type"`
				BlockID     string          `json:"block_id"`
				CreatorName string          `json:"creator_name"`
				Name        string          `json:"name"`
				Payload     json.RawMessage `json:"payload"`
			}
			if json.Unmarshal(se.Event, &be) == nil {
				if be.Type == "block_event" {
					ev.Type = "block_event"
					ev.BlockID = be.BlockID
					ev.CreatorName = be.CreatorName
					ev.Name = be.Name
					ev.Payload = be.Payload
					ev.Raw = se.Event
				} else {
					ev.Type = be.Type
					ev.Payload = be.Payload
					ev.Raw = se.Event
				}
			}
		}
	}
	c.deliverEvent(ev)
}

func (c *Client) deliverEvent(ev Event) {
	c.eventsMu.Lock()
	defer c.eventsMu.Unlock()
	select {
	case c.events <- ev:
	default:
		// Channel full: drop oldest? No — spec says server closes us if we
		// fall 8 MiB behind; locally we drop the event and count it.
		select {
		case <-c.events:
		default:
		}
		select {
		case c.events <- ev:
		default:
		}
	}
}

// Events returns the channel of server events. It is closed when the
// client is closed for good (Close called, not on reconnect).
func (c *Client) Events() <-chan Event { return c.events }

// Call invokes a rex API method and decodes the result into out (may be
// nil). args may be nil for no-argument methods.
func (c *Client) Call(ctx context.Context, method string, args, out any) error {
	if method == "" {
		return errors.New("rexconn: empty method")
	}
	// ensure connected (may trigger a reconnect wait)
	if err := c.ensureConnected(ctx); err != nil {
		return err
	}
	id := strconv.FormatUint(c.nextID.Add(1), 10)
	req := map[string]any{
		"type":   "request",
		"id":     id,
		"method": method,
	}
	if args != nil {
		req["payload"] = args
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return err
	}
	if len(raw) > int(c.opts.MaxMessageBytes) {
		return &Error{Code: "too_large", Message: fmt.Sprintf("request is %d bytes, over the %d byte limit", len(raw), c.opts.MaxMessageBytes), Method: method}
	}

	ch := make(chan *responseMsg, 1)
	c.pendingMu.Lock()
	c.pending[id] = ch
	c.pendingMu.Unlock()
	defer func() {
		c.pendingMu.Lock()
		delete(c.pending, id)
		c.pendingMu.Unlock()
	}()

	c.writeMu.Lock()
	conn := c.conn
	if conn == nil {
		c.writeMu.Unlock()
		return errors.New("rexconn: not connected")
	}
	// Bound the write by the caller's ctx; a stuck write means a dead conn.
	err = conn.Write(ctx, websocket.MessageText, raw)
	c.writeMu.Unlock()
	if err != nil {
		return &Error{Message: fmt.Sprintf("send %s: %v", method, err), Method: method, Err: err}
	}

	// deadline
	wctx := ctx
	cancel := func() {}
	if _, ok := ctx.Deadline(); !ok {
		wctx, cancel = context.WithTimeout(ctx, c.opts.CallTimeout)
	}
	defer cancel()

	select {
	case msg := <-ch:
		if msg.err != nil {
			msg.err.Method = method
			return msg.err
		}
		if out != nil && len(msg.payload) > 0 && string(msg.payload) != "null" {
			if err := json.Unmarshal(msg.payload, out); err != nil {
				return &Error{Message: fmt.Sprintf("decode %s result: %v", method, err), Method: method, Err: err}
			}
		}
		return nil
	case <-wctx.Done():
		return &Error{Code: "timeout", Message: fmt.Sprintf("%s: %v", method, wctx.Err()), Method: method, Err: wctx.Err()}
	case <-c.closing:
		return errors.New("rexconn: client closed")
	}
}

// CallTimeout is a convenience: Call with the client's default timeout.
func (c *Client) CallTimeout(ctx context.Context, method string, args, out any) error {
	return c.Call(ctx, method, args, out)
}

// ensureConnected returns nil if a connection is up; if AutoReconnect is
// on and the last connection died, it waits for the read loop's
// reconnect goroutine to bring a new one up (bounded by ctx).
func (c *Client) ensureConnected(ctx context.Context) error {
	c.mu.Lock()
	if c.conn != nil {
		c.mu.Unlock()
		return nil
	}
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return errors.New("rexconn: client is closed")
	}
	if c.opts.NoReconnect {
		return errors.New("rexconn: not connected")
	}
	// Wait for reconnect: poll briefly.
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			c.mu.Lock()
			up := c.conn != nil
			closed := c.closed
			c.mu.Unlock()
			if up {
				return nil
			}
			if closed {
				return errors.New("rexconn: client is closed")
			}
		}
	}
}

// connectionLost handles a dead control connection: fail pending calls,
// then either reconnect (AutoReconnect) or shut down.
func (c *Client) connectionLost(conn *websocket.Conn, err error) {
	c.mu.Lock()
	if c.conn != conn {
		c.mu.Unlock()
		return // stale connection already replaced
	}
	c.conn = nil
	c.mu.Unlock()

	// Fail all pending calls.
	c.pendingMu.Lock()
	for id, ch := range c.pending {
		delete(c.pending, id)
		select {
		case ch <- &responseMsg{err: &Error{Code: "connection_lost", Message: "control connection lost", Err: err}}:
		default:
		}
	}
	c.pendingMu.Unlock()

	if c.connCancel != nil {
		c.connCancel()
	}

	var closeErr error
	var wsCE websocket.CloseError
	if errors.As(err, &wsCE) {
		closeErr = &Error{Message: fmt.Sprintf("control closed: %s %s", wsCE.Code, wsCE.Reason), Err: err}
	} else if err != nil {
		closeErr = &Error{Message: fmt.Sprintf("control connection lost: %v", err), Err: err}
	}

	if c.opts.OnDisconnect != nil {
		go c.opts.OnDisconnect(closeErr)
	}

	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed || c.opts.NoReconnect {
		return
	}
	go c.reconnectLoop()
}

// reconnectLoop redials with exponential backoff until success or Close.
func (c *Client) reconnectLoop() {
	backoff := c.opts.ReconnectMin
	for {
		select {
		case <-c.closing:
			return
		case <-time.After(backoff):
		}
		c.mu.Lock()
		if c.closed || c.conn != nil {
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), c.opts.HandshakeTimeout)
		err := c.connect(ctx)
		cancel()
		if err == nil {
			return
		}
		backoff *= 2
		if backoff > c.opts.ReconnectMax {
			backoff = c.opts.ReconnectMax
		}
		// jitter ±20%
		jitter := time.Duration(int64(backoff) * int64(c.nextID.Add(1)%41-20) / 100)
		backoff += jitter
		if backoff < c.opts.ReconnectMin {
			backoff = c.opts.ReconnectMin
		}
	}
}

// pingLoop pings the server periodically. coder/websocket answers pings
// automatically; our pings verify the server is alive and measure health.
func (c *Client) pingLoop(conn *websocket.Conn) {
	if c.opts.PingInterval <= 0 {
		return
	}
	t := time.NewTicker(c.opts.PingInterval)
	defer t.Stop()
	for {
		select {
		case <-c.connCtx.Done():
			return
		case <-c.closing:
			return
		case <-t.C:
		}
		pctx, pcancel := context.WithTimeout(c.connCtx, 30*time.Second)
		err := conn.Ping(pctx)
		pcancel()
		if err != nil {
			// Ping needs a concurrent reader; readLoop provides it.
			// A failed ping means the conn is likely dead; readLoop will
			// notice soon anyway. Don't kill it here to avoid races.
			continue
		}
	}
}

// Close shuts the client down: no reconnect, pending calls fail, events
// channel closes.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	conn := c.conn
	c.mu.Unlock()

	close(c.closing)
	if c.connCancel != nil {
		c.connCancel()
	}
	// Fail pending.
	c.pendingMu.Lock()
	for id, ch := range c.pending {
		delete(c.pending, id)
		select {
		case ch <- &responseMsg{err: &Error{Code: "closed", Message: "client closed"}}:
		default:
		}
	}
	c.pendingMu.Unlock()

	var err error
	if conn != nil {
		// Give the server a clean close so it drops the client at once
		// instead of waiting out the 60 s reconnect grace. Close has its
		// own internal timeout; CloseNow guarantees we don't hang.
		err = conn.Close(websocket.StatusNormalClosure, "client closing")
		conn.CloseNow()
	}
	c.eventsMu.Lock()
	close(c.events)
	c.eventsMu.Unlock()
	return err
}

// Conn exposes the underlying control WebSocket for callers that need
// raw access (e.g. W3's data-plane helpers on the same connection are
// NOT supported — data connections are separate sockets; this is only
// for diagnostics).
func (c *Client) Conn() *websocket.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn
}

// Welcome returns the latest welcome, or nil before connect.
func (c *Client) Welcome() *Welcome {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.welcome
}

// Endpoint returns the parsed endpoint this client dialed.
func (c *Client) Endpoint() *Endpoint { return c.dialer.ep }

// ReconnectToken returns the latest reconnect token (empty before welcome).
func (c *Client) ReconnectToken() string {
	if s, ok := c.reconnectToken.Load().(string); ok {
		return s
	}
	return ""
}

// --- convenience typed wrappers -------------------------------------

// ServerVersion calls server.version.
func (c *Client) ServerVersion(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	err := c.Call(ctx, "server.version", nil, &out)
	return out, err
}

// SessionList calls session.list → []SessionInfo.
func (c *Client) SessionList(ctx context.Context) ([]SessionInfo, error) {
	var out struct {
		Sessions []SessionInfo `json:"sessions"`
	}
	if err := c.Call(ctx, "session.list", nil, &out); err != nil {
		return nil, err
	}
	return out.Sessions, nil
}

// SessionInfo is one entry of session.list.
type SessionInfo struct {
	SessionID string `json:"session_id"`
	Label     string `json:"label"`
}

// AttachAll calls session.attach_all with the given scope.
func (c *Client) AttachAll(ctx context.Context, scope string) error {
	return c.Call(ctx, "session.attach_all", map[string]any{"event_scope": scope}, nil)
}

// BootstrapResult is the session.bootstrap response.
type BootstrapResult struct {
	ClientID string `json:"client_id"`
	// AttachAll is the session.attach_all result (sessions snapshot).
	AttachAll struct {
		Sessions []SessionInfo `json:"sessions"`
	} `json:"attach_all"`
	// SelectedSession is set when attach_session_ids was omitted: the
	// session the server picked (null when it has none).
	SelectedSession json.RawMessage `json:"selected_session"`
	// AttachedSessions lists sessions attached via attach_session_ids.
	AttachedSessions []struct {
		SessionID string          `json:"session_id"`
		View      json.RawMessage `json:"view"`
	} `json:"attached_sessions"`
	// ServerStatus is the server.status snapshot.
	ServerStatus json.RawMessage `json:"server_status"`
	// DataTickets holds pre-issued data tickets when requested.
	DataTickets []json.RawMessage `json:"data_tickets"`
}

// Sessions returns the session list from the bootstrap snapshot.
func (b *BootstrapResult) Sessions() []SessionInfo { return b.AttachAll.Sessions }

// Bootstrap calls session.bootstrap: events + session list + attach in
// one request. Apps send it as the first request on a new connection.
// scope is "session" or "all"; sessionIDs optionally names sessions to
// attach (nil lets the server pick one, empty slice attaches none).
func (c *Client) Bootstrap(ctx context.Context, scope string, sessionIDs []string) (*BootstrapResult, error) {
	args := map[string]any{"event_scope": scope}
	if sessionIDs != nil {
		args["attach_session_ids"] = sessionIDs
	}
	var out BootstrapResult
	if err := c.Call(ctx, "session.bootstrap", args, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Attach calls session.attach for one session.
func (c *Client) Attach(ctx context.Context, sessionID string) error {
	return c.Call(ctx, "session.attach", map[string]any{"session_id": sessionID}, nil)
}

// Detach calls session.detach.
func (c *Client) Detach(ctx context.Context, sessionID string) error {
	return c.Call(ctx, "session.detach", map[string]any{"session_id": sessionID}, nil)
}

// SessionView calls session.view and returns the raw view payload.
func (c *Client) SessionView(ctx context.Context, sessionID string) (json.RawMessage, error) {
	var out json.RawMessage
	err := c.Call(ctx, "session.view", map[string]any{"session_id": sessionID}, &out)
	return out, err
}

// SessionCreate calls session.create.
type CreateWindow struct {
	WindowLabel string          `json:"window_label,omitempty"`
	Layout      json.RawMessage `json:"layout"`
}

type CreatedSession struct {
	SessionID      string `json:"session_id"`
	InitialWindows []struct {
		WindowID string   `json:"window_id"`
		BlockIDs []string `json:"block_ids"`
		Revision int64    `json:"revision"`
	} `json:"initial_windows"`
}

func (c *Client) SessionCreate(ctx context.Context, label string, windows []CreateWindow) (*CreatedSession, error) {
	args := map[string]any{}
	if label != "" {
		args["label"] = label
	}
	if len(windows) > 0 {
		ws := make([]map[string]any, len(windows))
		for i, w := range windows {
			ws[i] = map[string]any{"layout": w.Layout}
			if w.WindowLabel != "" {
				ws[i]["window_label"] = w.WindowLabel
			}
		}
		args["initial_windows"] = ws
	}
	var out CreatedSession
	if err := c.Call(ctx, "session.create", args, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// SessionDestroy calls session.destroy.
func (c *Client) SessionDestroy(ctx context.Context, sessionID string) error {
	return c.Call(ctx, "session.destroy", map[string]any{"session_id": sessionID}, nil)
}

// TerminalWrite types text into a terminal block.
func (c *Client) TerminalWrite(ctx context.Context, sessionID, blockID, data string) error {
	return c.Call(ctx, "com.superlogical.terminal.write", map[string]any{
		"session_id": sessionID,
		"block_id":   blockID,
		"args":       map[string]any{"data": data},
	}, nil)
}

// BlockMethod calls a block method by short name.
func (c *Client) BlockMethod(ctx context.Context, sessionID, blockID, method string, args, out any) error {
	payload := map[string]any{
		"session_id": sessionID,
		"block_id":   blockID,
		"method":     method,
	}
	if args != nil {
		payload["args"] = args
	}
	return c.Call(ctx, "block.method", payload, out)
}

// DataConnect gets a one-time ticket for a block's data stream.
type DataTicket struct {
	Ticket          string `json:"ticket"`
	ExpiresInMillis int    `json:"expires_in_ms"`
}

// DataConnect calls data.connect for a block's data source.
func (c *Client) DataConnect(ctx context.Context, sessionID, blockID, dataRefID, subprotocol string) (*DataTicket, error) {
	args := map[string]any{
		"session_id":  sessionID,
		"block_id":    blockID,
		"data_ref_id": dataRefID,
	}
	if subprotocol != "" {
		args["subprotocol"] = subprotocol
	}
	var out DataTicket
	if err := c.Call(ctx, "data.connect", args, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
