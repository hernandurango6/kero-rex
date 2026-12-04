# rex control/data wire protocol

Reverse-engineered from `rex` 0.1.0-preview.25 (api revision 24) and verified
live against the local server at `unix:///run/user/1000/rex/server.sock`.
The authoritative machine-readable source is `GET /llms.txt` (or `/api/help`
for the method schemas) on the server itself — it documents the same protocol
and always matches the server's version. This file is the kero-side summary.

## Endpoints

| Path        | Subprotocol          | Purpose                                            |
| ----------- | -------------------- | -------------------------------------------------- |
| `/api/control` | `rex.control.v1`  | One long-lived JSON-text WebSocket: requests, responses, events. |
| `/api/data`    | `rex.data.terminal.v1`, `rex.data.bytes.v1`, … | One WebSocket per block stream (binary frames). |
| `/api/help`    | —                  | JSON method catalog (`help.all`).                  |
| `/llms.txt`    | —                  | Full protocol + method reference, Markdown.        |

Both WebSockets share the same HTTP listener as the unix socket (or TCP
address for remote servers). `Sec-WebSocket-Protocol` must name the
subprotocol; the server closes with 1002 otherwise.

## Control connection (`rex.control.v1`)

Every message is one JSON object in one WebSocket **text** message.

### Client → server

1. **`hello`** — must be the first message, within 5 s of the upgrade.
   ```json
   {
     "type": "hello",
     "api_revision": 24,
     "api_min_revision": 0,
     "client": {"kind": "cli", "name": "kero", "version": "...", "platform": "linux"}
   }
   ```
   - `api_revision`: newest revision the client speaks. Omit → 0.
   - `api_min_revision`: oldest revision the client can use. Omit → 0
     (means "every revision 0..api_revision"). Server picks the newest
     common revision and reports it in the welcome.
   - `client`: optional identification. `kind` ∈ app|cli|agent|other,
     `platform` ∈ macos|ios|linux|windows|freebsd|web|other,
     `name`/`version` ≤256 bytes, `label` ≤64 bytes.
   - `reconnect_token`: optional; see Reconnection.
   - Keep the whole hello under 512 bytes; don't compress it.

2. **`request`** — every later client message:
   ```json
   {"type": "request", "id": "1", "method": "session.create", "payload": {"label": "x"}}
   ```
   `id` is any non-empty string unique among in-flight requests (the server
   closes the connection if it is reused while pending). `payload` is the
   method's argument object; omit for no-arg methods.

### Server → client

1. **`welcome`** — always the first server message:
   ```json
   {
     "type": "welcome",
     "protocol": "rex.control.v1",
     "limits": {"max_message_bytes": 1048576},
     "client": {"id": "client:<uuid>", "reconnect_token": "...", "resumed": false},
     "api_revision": 24,
     "api_server_revision": 24,
     "api_min_revision": 0
   }
   ```
   `reconnect_token` continues this client across reconnects; each welcome
   carries a new one — keep the newest. `resumed: true` means the hello's
   token was accepted; `false` means a new client was started.

2. **`response`** — answers a request, matching `id`:
   ```json
   {"type": "response", "id": "1", "seq": 0, "payload": {...}}
   ```
   On failure `error` replaces `payload`:
   `{"code": "not_found", "message": "...", "status": 404}`.
   `seq` is the seq of the last event queued before the request ran — apply
   events with `seq` greater than it on top of the result.

3. **`event`** — unsolicited:
   ```json
   {"type": "event", "seq": 1, "payload": {"type": "session_created", "payload": {...}}}
   ```
   `payload.type` is the event name; `payload.payload` its fields.
   Session events arrive wrapped in `session_event` (adds `session_id` and
   `event`); block events arrive as `block_event` inside a `session_event`
   (adds `block_id`, `creator_name`, `name`, `payload`). Skip unknown types.

### Ordering

Responses may arrive out of order; wait for a response before sending a
dependent request. A list of methods (`block.event`, `client.key`,
`session.new_split`, `session.zoom_block`, …) runs strictly in arrival order
on the connection — these are the "ordered" methods. Everything else,
including all block methods like `com.superlogical.terminal.write`, may run
concurrently; for ordered output, await each response or batch the text.

### Errors

Branch on `error.code`, never on `message`. Codes: `bad_request` (400),
`not_found` (404), `method_not_found` (404), `session_not_found` (404),
`conflict` (409), `not_supported` (400), `refused` (403),
`client_unavailable` (409), `too_large` (413), `revision_too_low` (400),
`timeout` (504), `internal` (500). Unknown codes → use `status`.

### Events subscription

There is no separate subscribe message: event delivery is governed by
attachments.

- `session.attach_all` `{event_scope: "session"|"all"}` — server-wide events.
  `"session"`: session lifecycle + all session events except `block_event`,
  plus `session_created/destroyed/moved`, `tailscale_status_changed`.
  `"all"`: adds `block_event` and client events (`client_joined`,
  `client_left`, `client_changed`, `client_performed`, …).
- `session.attach` `{session_id}` — joins one session as a client: every
  event from it (including `block_event`) plus `session_destroyed`. Also
  required before `data.connect`, `session.own_block`, `session.disown_block`.
- `session.bootstrap` — `attach_all` + attach in one call; apps send it first.
- `session.detach` `{session_id}` — leave one session.

Event `seq` is per-connection, starts at 1, no gaps. Responses carry the
`seq` of the last queued event when the request started; combine results
with events per the rules in `/llms.txt` ("Combining Results With Events").
If the client falls >8 MiB behind, the server closes with 1008
`event backlog exceeded` — reconnect and re-read state.

### Keepalive / close codes

Server pings every 120 s, expects a pong within 60 s, closes 1001
`keepalive timeout` after 3 misses. `coder/websocket` answers pings
automatically; call `Conn.Ping` on the same schedule to detect a dead server.

| Status | Reason | Meaning |
| ------ | ------ | ------- |
| 1001 | `keepalive timeout` | Client stopped answering pings. |
| 1002 | `protocol error` | Wrong/missing subprotocol, non-hello first message, non-JSON or missing `type`, bad request `id`/`method`, duplicate in-flight `id`. |
| 1003 | `protocol error` | Client sent a binary message on the control connection. |
| 1007 | `protocol error` | Text wasn't valid UTF-8. |
| 1008 | `no common API revision: …` | No shared revision; reason says which side to update. |
| 1008 | `event backlog exceeded` | Client >8 MiB behind. |
| 1009 | `read limited at …` / `event exceeds message limit` | Message too large. |
| 1006 | (no close frame) | No hello within 5 s — server just drops the TCP connection. |

### Reconnection

If the connection drops without a close frame, the server keeps the client
(id, attachments, scripts) for 60 s. Open a new connection and send the last
welcome's `reconnect_token` in `hello.reconnect_token`. The new welcome has
`resumed: true` and a new token; the old token is dead. Events during the
gap are lost; `seq` restarts at 1 — re-read state (`session.view`,
`session.list`). In-flight requests may or may not have run; check state
before retrying non-idempotent calls.

## Data connections (`rex.data.terminal.v1`)

One stream per block, bytes flow server → client only. Input goes through
the control connection (`client.key`, `block.event` with `key`/`paste`, or
block methods such as `com.superlogical.terminal.write`).

### Open

1. On the control connection, `session.attach` (or `session.bootstrap`) to
   the block's session. `session.attach_all` alone is **not** enough.
2. `data.connect`:
   ```json
   {"session_id": "session:<uuid>", "block_id": "block:<uuid>",
    "data_ref_id": "terminal", "subprotocol": "rex.data.terminal.v1"}
   ```
   → `{"ticket": "<22-char base64url>", "expires_in_ms": 60000}`.
   The ticket is 16 bytes as unpadded base64url; single-use; ~60 s lifetime;
   only usable by the same user/principal that called `data.connect`.
   `data_ref_id` names the block's data source (`terminal` for terminals,
   `download:<uuid>`/`upload:<uuid>` for `rex.data.bytes.v1` file streams);
   `subprotocol` pins the WS subprotocol the ticket is valid for.
3. `GET /api/data` WebSocket with the same subprotocol. Never compressed.
4. Within 5 s send **one binary message**: HELLO = `0x01` + the 16 raw
   ticket bytes.
5. Server answers with **one binary message**: WELCOME or REJECT, then —
   on success — stream data as further binary messages.

### Handshake frames (little-endian, fixed layout)

| Msg     | Size  | Layout |
| ------- | ----- | ------ |
| HELLO   | 17 B  | `0x01`, ticket[16] |
| RESUME  | 25 B  | `0x02`, reconnect_token[16], received_bytes u64 |
| WELCOME | 32 B  | `0x81`, reconnect_token[16], 3×0x00, resume_grace_ms u32, channel_nonce u64 (≠0) |
| REJECT  | 2 B   | `0x82`, reason u8 |

Bytes after the fixed part are ignored, so later versions can extend.

REJECT reasons: `0x01` bad/expired/used/foreign ticket or dead session,
`0x02` this client already has a connection to that data source (use RESUME
instead), `0x03` stream unavailable or RESUME byte count too low,
`0x04` limit (unused), `0x05` malformed/late handshake or RESUME count too
high, `0x06` server failure, `0x07` subprotocol mismatch. Unknown reason →
treat as failure. A refused HELLO consumes the ticket — call `data.connect`
again.

### Stream payload

After WELCOME, each binary message holds 1–65536 bytes of the stream;
concatenate in order, message boundaries are meaningless.

Terminal stream (`rex.data.terminal.v1`) content:

1. **Snapshot** — Ghostty snapshot format (starts with `GHOSTSNP` magic),
   meant for emulators built on libghostty.
2. **Program output** — everything the terminal's program writes, with rex
   control messages interleaved as APC sequences:
   `ESC _ rex1;<nonce>;<json> ESC \` where `<nonce>` is the WELCOME's
   channel nonce in decimal. Ignore AP-Cs whose nonce doesn't match (a
   program can print look-alikes).
   - `{"type":"resize","cols":…,"rows":…,"cell_width_px":…,"cell_height_px":…,"owner":…}` — first one right after the snapshot, then on each size change.
   - `{"type":"theme","foreground":"#RRGGBB","background":…,"cursor":…,"palette":["i=RRGGBB",…],"scheme":"light|dark"}` — replaces previous theme.
   - `{"type":"child_exited","exit_code":N}` — program exited; stream stays open.
   - Unknown `type` → skip.

Client→terminal direction (resize, theme, text) all goes over the **control**
connection via block methods: `com.superlogical.terminal.resize`
(`{columns, rows, cell_width_px?, cell_height_px?}`),
`com.superlogical.terminal.set_theme`, `com.superlogical.terminal.write`
(`{data}`), or `block.event` with `key`/`paste`/`mouse`/`wheel`/`focus`
events.

### Resume

If the data connection drops (no close frame, or non-1000 close), the
server keeps the stream for 60 s (`resume_grace_ms` in WELCOME). To resume:

1. Open a new `GET /api/data` WS, same subprotocol.
2. Send binary RESUME: `0x02` + latest WELCOME's reconnect_token + exact
   count of stream bytes consumed so far (u64 LE). Count bytes your code
   has used across all connections of this stream — not the WELCOME, not
   bytes a WS library read ahead.
3. Server replies WELCOME (new token, same nonce) and continues from the
   first unreceived byte.

A RESUME needs no ticket and no control connection. An exact count is
mandatory: too low → REJECT `0x03`, too high → REJECT `0x05`; either way the
stream ends — start over with a fresh `data.connect` ticket + HELLO.

### Close codes (data)

| Status | Reason | Meaning |
| ------ | ------ | ------- |
| 1000 | | Stream ended normally. |
| 1001 | `keepalive timeout` / `data provider canceled` | Resume / server stopped it. |
| 1008 | `data provider unavailable` | No such `data_ref_id`, or subprotocol unsupported. |
| 1011 | `data provider failed` | Block failed. |
| 1013 | `data reconnect required` | Buffer overflow while away — new ticket. |
| 4000 | `block closed` | Block closed; do not reconnect. |
| 1002/1008/1011/1013 | `data handshake rejected` | REJECT was sent; see reason byte. |

## Endpoint discovery

- Default local: `unix:///run/user/1000/rex/server.sock` (per-user server,
  autostarted). On Linux the socket lives under `$XDG_RUNTIME_DIR/rex/`.
- `REX_SERVER` env var (set by rex in its own terminals) names the server
  endpoint; `rex -S` accepts labels from `rex hosts` too, but kero connects
  to the resolved socket/address directly.
- `rex server status` prints `endpoint` — the canonical address.
- Remote: rex's ssh/tailnet support forwards the unix socket; kero treats
  the forwarded socket the same way (`unix://` path or `tcp://`/`ws://`
  address).
