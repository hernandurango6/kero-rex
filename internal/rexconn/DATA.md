# rex data plane (`rex.data.terminal.v1`)

How kero attaches to a terminal block living on a rex server. The
control protocol is in [PROTOCOL.md](PROTOCOL.md) (W1); this file covers
the data stream and the kero-side mapping. Everything below was verified
against rex 0.1.0-preview.25 (api revision 24).

## Stream lifecycle

`OpenTerminalStream(ctx, endpoint, sessionID, blockID, opts)`:

1. Dials a **dedicated** control `Client` (own `client_id`). The server
   allows **one data connection per block per client** — a second HELLO
   for the same block on the same client is REJECTed (`0x02`), so each
   kero attach gets its own client. `Options.OnConnect` re-issues
   `session.attach` after every control reconnect.
2. `session.attach` (required — `attach_all`/`bootstrap` alone do not
   count for `data.connect`).
3. `data.connect{session_id, block_id, data_ref_id:"terminal",
   subprotocol:"rex.data.terminal.v1"}` → `{ticket, expires_in_ms}`.
4. `GET /api/data` WS, subprotocol `rex.data.terminal.v1`, no
   compression. Binary HELLO `0x01`+ticket[16] within 5 s → binary
   WELCOME `0x81`+token[16]+3×0+resume_grace_ms u32+channel_nonce u64.
5. The stream opens with a **GHOSTSNP snapshot** (libghostty binary),
   then live program output. `snapshotVT` decodes the snapshot through
   libghostty-vt's `ghostty_snapshot_decoder_*` +
   `ghostty_formatter_terminal_*` (purego, same bindings as GoRex's):
   the decoder reports the snapshot's length (`DATA_SOURCE_OFFSET`),
   bytes it read past the end are live output, and the formatted VT is
   exactly what kero's `Terminal.Snapshot()`/`VT()` produces — scrollback,
   screen, styles, modes, cursor. `Read` yields that VT first, then the
   live bytes.

libghostty-vt resolution: `StreamOptions.GhosttyPath` →
`$MYGO_GHOSTTY_VT` → `rexconn.GhosttyLibraryPath` (the daemon sets it to
`terminal.LibraryPath`). Without it `OpenTerminalStream` fails — there
is no way to find the snapshot/live boundary otherwise.

## Live stream content

Concatenated binary WS messages (boundaries meaningless, ≤64 KiB each).
Two kinds of bytes:

- **Program output** — raw VT, fed to the emulator as-is.
- **Control messages** — APC `ESC _ rex1;<nonce>;<json> ESC \` where
  `<nonce>` is the WELCOME's channel nonce in decimal. `streamParser`
  lifts them out (foreign look-alikes pass through as program output):
  - `resize{cols,rows,cell_width_px,cell_height_px,owner}` → `Events()`
    + `FrameResized` to the kero client.
  - `theme{foreground,background,cursor,palette["i=#RRGGBB"],scheme}` →
    `Events()` + `d.useTheme`.
  - `child_exited{exit_code}` → `Events()` + `RexChildExited` hook. The
    stream stays open (the block can restart).

## Input and control → block methods

All client→terminal traffic goes over the **control** connection as
`block.method` calls on `com.superlogical.terminal` (short names):

| kero frame / call | rex block method |
| ----------------- | ---------------- |
| `FrameInput`      | `write{data}` — see UTF-8 note below |
| `FrameResize`     | `resize{columns,rows,cell_width_px?,cell_height_px?}` |
| `FrameClaim`, typed input | `session.own_block{block_ids,mode:"take"}` |
| `FrameTheme`      | `set_theme{foreground,background,cursor,palette,scheme}` |
| `FrameClear` 's'/'b' | `clear{}` — both map here (see degradation) |
| read RPC          | `format{format:"text",trim:true}` + `size{}` for the row default |
| resync            | `format{format:"vt",extra_*}` (`FormatVT`) |

Ownership: `resize`/`set_theme` apply at once when the caller owns the
block or no client does; otherwise they are recorded as "desired" and
apply when the caller becomes owner. kero maps `FrameClaim` and typed
input to `own_block take`, mirroring `pane.claim`.

### UTF-8 input

`write.data` is a JSON string, so input is held to UTF-8 boundaries: a
rune split across `Write` calls waits for the rest, and payloads are
chunked at 256 KiB rune boundaries (the control WS caps messages at
1 MiB — large pastes would otherwise fail). Bytes that are not valid
UTF-8 degrade to U+FFFD server-side; there is no raw-byte input path.

Verified live on a login shell: `\r` and `\n` both submit a command,
`\x1b[A` recalls history, `\x03` interrupts (`^C`) — the byte stream
passes through as if typed, so kero's FrameInput maps directly. (A
report that `\r` does not execute does not reproduce here; if it shows
up on another pane type it is worth re-checking that pane's mode.)

`client.key` exists for semantic keys (`enter`, `numpad_enter`, arrows,
`mods`, `text`, …) and gives Lua key bindings first chance — an
alternative if kero ever wants rex's own bindings to see keys, but the
byte-stream `write` covers the attach path's needs.

### Clear degradation

`proto.ClearScreen` and `proto.ClearScrollback` both map to
`terminal.clear` ("clear the screen and scrollback, keeping the current
line"). rex has no scrollback-only clear and `clear` is a no-op while a
full-screen program runs.

## Resume

If the data connection drops (no close frame, or a resumable close),
the server keeps the stream for `resume_grace_ms` (~60 s). `run` then
opens a new `/api/data` WS and sends RESUME `0x02`+latest token+exact
count of consumed stream bytes (u64 LE). The count is `snapBytes +
parser.pos`: the snapshot's length plus every post-snapshot byte the
parser fully processed — a partial APC tail held back is *not* counted,
so the server resends it and the parser (whose `pending` is cleared on
resume) reassembles it. The WELCOME's nonce is unchanged across resume.

A refused resume (REJECT, or the grace window gone) ends the stream:
`Read` returns the error and the kero client re-attaches, getting a
fresh snapshot. A fresh ticket is never used mid-stream — it would
resend the snapshot and replay scrollback the consumer already has.

Close codes: 1000 normal end and 4000 "block closed" end the stream
cleanly; 1013 "reconnect required" (buffer overflow) and transport
drops go through resume.

## kero attach mapping (`internal/daemon/attach_rex.go`)

`serveRexAttach` mirrors `serveAttach`: JSON Welcome (Cols/Rows from
`terminal.size`, fallback pane info/80×24) → `FrameOutput` pump
(`st.Read` → frames) → `serveRexFrames` dispatch:

- `FrameInput` → typed? `Own()` + `Write`
- `FrameResize` → `Resize` (synchronous; sub-ms on the unix socket)
- `FrameClaim` → `Own()`
- `FrameTheme` → `Theme` (proto.Theme RGBA→#RRGGBB, A=0 omitted; the
  16-color palette maps to ANSI indices 0–15)
- `FrameClear` → `Clear`

Stream events → `FrameResized` (resize), `d.useTheme` (theme),
`RexChildExited` hook (child_exited). Stream end → `FrameClosed`.
`serveRexAttach` owns the stream and closes it with the connection.

`RexReadText(ctx, client, sessionID, blockID, scrollback, lines)` backs
the read RPC: `format text` + `blob_read` pagination + the same
line-tail logic as `pane.readText` (screen default = `size.rows`).

## Known limitations

- One control WS + one data WS + one snapshot decode **per attach**.
  Several windows on one pane each get an independent stream — correct
  but heavier than local panes' shared mirrors.
- `child_exited` doesn't end the attach; pane status/exit-code mapping
  is the rex engine's job (`RexChildExited` hook).
- Non-UTF-8 input bytes can't round-trip (JSON string channel).
- `resize`/`set_theme` from non-owner clients are stored as "desired"
  by rex; they apply on ownership, matching kero's claimer-wins model.
