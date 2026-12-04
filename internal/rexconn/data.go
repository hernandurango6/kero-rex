package rexconn

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/coder/websocket"
)

// Handshake message tags of the rex.data.* subprotocols, and the close
// codes the server uses on them (see PROTOCOL.md).
const (
	dataMsgHello    = 0x01
	dataMsgResume   = 0x02
	dataMsgWelcome  = 0x81
	dataMsgReject   = 0x82
	dataCloseNormal = 1000
	dataCloseEnded  = 4000 // "block closed": the stream is gone for good
	dataCloseRenew  = 1013 // "data reconnect required": buffer overflowed, new ticket
)

// dataReject reasons carried by a REJECT handshake message.
const (
	rejectBadTicket    = 0x01
	rejectAlreadyOpen  = 0x02 // this client already has a conn to the source: RESUME instead
	rejectStreamGone   = 0x03 // unavailable, or RESUME byte count too low
	rejectMalformed    = 0x05 // malformed/late handshake, or RESUME count too high
	rejectServerFailed = 0x06
	rejectSubprotocol  = 0x07
)

// dataWelcome is the parsed WELCOME handshake message.
type dataWelcome struct {
	// Token resumes this stream on a later data connection.
	Token [16]byte
	// Grace is how long the server keeps the stream for a resume.
	Grace time.Duration
	// Nonce tags the stream's inline control messages (APC rex1).
	Nonce uint64
	// Raw is the whole 32-byte message.
	Raw []byte
}

// dataHTTPClient is the HTTP client a data connection dials with: the
// one the caller gave, or a transport over the endpoint's dialer.
func (c *Client) dataHTTPClient() *http.Client {
	if c.opts.HTTPClient != nil {
		return c.opts.HTTPClient
	}
	return &http.Client{Transport: &http.Transport{
		DialContext: c.dialer.dialContext,
	}}
}

// dialDataWS opens the /api/data WebSocket for subprotocol. It never
// compresses: the handshake and the stream must stay byte-exact.
func (c *Client) dialDataWS(ctx context.Context, subprotocol string) (*websocket.Conn, error) {
	opts := &websocket.DialOptions{
		Subprotocols:    []string{subprotocol},
		CompressionMode: websocket.CompressionDisabled,
		HTTPClient:      c.dataHTTPClient(),
	}
	u := c.dialer.ep.wsURL(DataPath)
	conn, resp, err := websocket.Dial(ctx, u, opts)
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		return nil, &Error{Message: fmt.Sprintf("dial %s: %v", u, err), Err: err}
	}
	if resp != nil && resp.Body != nil {
		resp.Body.Close()
	}
	if sp := conn.Subprotocol(); sp != subprotocol {
		conn.Close(websocket.StatusProtocolError, "subprotocol")
		return nil, &Error{Message: fmt.Sprintf("server negotiated subprotocol %q, want %q", sp, subprotocol)}
	}
	// The opening snapshot can be megabytes; the control connection's
	// small message limit does not apply here.
	conn.SetReadLimit(64 << 20)
	return conn, nil
}

// decodeTicket turns a data.connect ticket into its 16 bytes.
func decodeTicket(ticket string) ([16]byte, error) {
	var t [16]byte
	raw, err := base64.RawURLEncoding.DecodeString(ticket)
	if err != nil || len(raw) != len(t) {
		return t, fmt.Errorf("rexconn: bad data ticket %q", ticket)
	}
	copy(t[:], raw)
	return t, nil
}

// handshake reads the first binary message of a data connection and
// returns the WELCOME, or a reject/transport error.
func dataHandshake(ctx context.Context, conn *websocket.Conn) (*dataWelcome, error) {
	for {
		typ, msg, err := conn.Read(ctx)
		if err != nil {
			return nil, &Error{Message: fmt.Sprintf("data handshake: %v", err), Err: err}
		}
		if typ != websocket.MessageBinary || len(msg) == 0 {
			continue
		}
		switch msg[0] {
		case dataMsgWelcome:
			if len(msg) < 32 {
				return nil, &Error{Message: fmt.Sprintf("data WELCOME of %d bytes, want 32", len(msg))}
			}
			var w dataWelcome
			copy(w.Token[:], msg[1:17])
			w.Grace = time.Duration(binary.LittleEndian.Uint32(msg[20:24])) * time.Millisecond
			w.Nonce = binary.LittleEndian.Uint64(msg[24:32])
			w.Raw = append([]byte(nil), msg...)
			return &w, nil
		case dataMsgReject:
			reason := byte(0)
			if len(msg) > 1 {
				reason = msg[1]
			}
			return nil, &Error{Code: "data_rejected", Message: fmt.Sprintf("data handshake rejected: reason %#x", reason)}
		default:
			return nil, &Error{Message: fmt.Sprintf("data handshake: bad tag %#x", msg[0])}
		}
	}
}

// openData performs the ticket handshake: dial /api/data, send HELLO,
// read WELCOME. The ticket is single-use; a REJECT consumes it.
func (c *Client) openData(ctx context.Context, subprotocol, ticket string) (*websocket.Conn, *dataWelcome, error) {
	t, err := decodeTicket(ticket)
	if err != nil {
		return nil, nil, err
	}
	conn, err := c.dialDataWS(ctx, subprotocol)
	if err != nil {
		return nil, nil, err
	}
	hctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = conn.Write(hctx, websocket.MessageBinary, append([]byte{dataMsgHello}, t[:]...))
	cancel()
	if err != nil {
		conn.Close(websocket.StatusInternalError, "hello")
		return nil, nil, &Error{Message: fmt.Sprintf("data HELLO: %v", err), Err: err}
	}
	w, err := dataHandshake(ctx, conn)
	if err != nil {
		conn.Close(websocket.StatusNormalClosure, "")
		return nil, nil, err
	}
	return conn, w, nil
}

// resumeData performs the resume handshake: dial /api/data, send
// RESUME with the stream's latest token and the exact count of stream
// bytes consumed, read WELCOME.
func (c *Client) resumeData(ctx context.Context, subprotocol string, token [16]byte, received uint64) (*websocket.Conn, *dataWelcome, error) {
	conn, err := c.dialDataWS(ctx, subprotocol)
	if err != nil {
		return nil, nil, err
	}
	msg := make([]byte, 25)
	msg[0] = dataMsgResume
	copy(msg[1:17], token[:])
	binary.LittleEndian.PutUint64(msg[17:25], received)
	hctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = conn.Write(hctx, websocket.MessageBinary, msg)
	cancel()
	if err != nil {
		conn.Close(websocket.StatusInternalError, "resume")
		return nil, nil, &Error{Message: fmt.Sprintf("data RESUME: %v", err), Err: err}
	}
	w, err := dataHandshake(ctx, conn)
	if err != nil {
		conn.Close(websocket.StatusNormalClosure, "")
		return nil, nil, err
	}
	return conn, w, nil
}

// dataCloseCode reports the WebSocket close code of a data read error,
// or 0 when the error isn't a close.
func dataCloseCode(err error) int {
	var ce websocket.CloseError
	if errors.As(err, &ce) {
		return int(ce.Code)
	}
	return 0
}
