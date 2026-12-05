# ABP: Agent Binary Protocol, version 1

This is the written protocol specification (proposal §4, plan §3). It describes what goes on the wire. The Go reference implementation lives in `frame/` (framing and fixed layouts), `codec/` (payload encoding) and `abp/` (connection runtime).

Every byte sequence in §9 is checked by a test (`frame/golden_test.go`, `codec/codec_test.go`), so this document and the code cannot drift apart. If you change the wire format, change the test and this file in the same commit.

Everything here is implemented in the reference implementation unless marked **[stretch]** (optional, not implemented) or **[not implemented]**.

## 1. Transport

- ABP runs over one persistent TCP connection per agent pair, optionally wrapped in TLS. TCP_NODELAY is on.
- The client is the side that opens the TCP connection. It opens odd stream IDs; the server opens even ones.
- Multiplexing over one TCP connection does not remove TCP's own head-of-line blocking under packet loss. That is a known limitation, measured in experiments 3 and 5.

## 2. Frame header

Every frame is an 11-byte header followed by `Length` bytes of payload. All integers are big-endian.

```
 0        1        2        3                  7                  11
+--------+--------+--------+------------------+------------------+-------------
| Version|  Type  | Flags  |  Stream ID (u32) |   Length (u32)   | Payload ...
+--------+--------+--------+------------------+------------------+-------------
```

| Field | Rule | Violation |
|---|---|---|
| Version | `0x01` | `ERROR(UNSUPPORTED_VERSION)`, close |
| Type | see §3. Unknown types are ignored. | — |
| Flags | `0x01` END_STREAM, `0x02` ACK. Senders set other bits to 0; receivers ignore them. | — |
| Stream ID | 31 bits; the top bit is reserved and must be 0. Stream 0 is the connection. IDs a side opens strictly increase. | `ERROR(PROTOCOL)`, close |
| Length | at most the receiver's `max_frame_size` (16 384 until its HELLO says otherwise). Checked before the payload is read. | `ERROR(FRAME_SIZE)`, close |

## 3. Frame types

Only CAPABILITIES, TASK_REQUEST and TASK_UPDATE are encoded with the sender's codec (§5). Every other frame has a fixed binary layout, so it can be read before the peer's codec is known.

| Code | Type | Stream | Payload | Uses credit |
|---|---|---|---|---|
| `0x01` | HELLO | 0 | fixed layout, §4 | no |
| `0x02` | CAPABILITIES | 0 | codec: `[skills: [[name, desc, params_schema]]]` | no |
| `0x03` | TASK_REQUEST | new ID; opens a task stream | codec: `[skill, priority, params, body_len, deadline_ms]` | no |
| `0x04` | TASK_UPDATE | a task stream, or a new ID to open a push stream | codec: `[seq, progress, text, bin, body_len, related_stream]` | yes |
| `0x05` | DATA | a stream whose last head frame announced a body | raw body bytes | yes |
| `0x06` | CANCEL | a stream | optional UTF-8 reason (≤ 1024 bytes) | no |
| `0x07` | RST_STREAM | a stream | u32 error code (exactly 4 bytes) | no |
| `0x08` | PING | 0 | 8 opaque bytes; the reply has ACK and echoes them | no |
| `0x09` | WINDOW_UPDATE | 0 or a stream | u32 increment, 1 to 2³¹−1 (exactly 4 bytes) | no |
| `0x0A` | ERROR | 0 or a stream | u32 code, then an optional UTF-8 message (≤ 1024 bytes) | no |
| `0x0B` | GOAWAY **[stretch]** | 0 | u32 last stream ID, u32 code (exactly 8 bytes) | no |

A control frame with the wrong payload length is `FRAME_SIZE`; an invalid value (zero increment, invalid UTF-8, reserved bit) is `PROTOCOL`. A connection-level frame on a non-zero stream, or a stream frame on stream 0, is `PROTOCOL`.

### Error codes

Numbered in the order of the plan's list (team decision K3, `docs/KARARLAR.md`):

| Value | Name | Value | Name |
|---|---|---|---|
| 0 | NO_ERROR | 6 | CANCELLED |
| 1 | PROTOCOL | 7 | UNKNOWN_SKILL |
| 2 | FLOW_CONTROL | 8 | INTERNAL |
| 3 | FRAME_SIZE | 9 | UNSUPPORTED_VERSION |
| 4 | STREAM_CLOSED | 10 | UNSUPPORTED_CODEC |
| 5 | REFUSED_STREAM | | |

- An `ERROR` on stream 0 ends the connection; the sender closes after writing it.
- An `ERROR` on a stream ends that stream and carries a message, for example `UNKNOWN_SKILL` or a failed task. It is the stream-level counterpart of `RST_STREAM` with an explanation.

## 4. HELLO and the handshake

### Layout (never codec-encoded)

| Offset | Size | Field | Rule |
|---|---|---|---|
| 0 | 1 | `codec` | `0` MessagePack, `1` JSON. The encoding of every codec payload this side **sends**. Unknown: `UNSUPPORTED_CODEC`. |
| 1 | 1 | reserved | must be 0 |
| 2 | 4 | `max_frame_size` | 16 384 to 2²⁴−1 |
| 6 | 4 | `stream_window` | ≥ 65 536, ≥ 2 × `max_frame_size`, ≤ 2³¹−1 |
| 10 | 4 | `conn_window` | ≥ 65 536, ≥ 2 × `max_frame_size`, ≤ 2³¹−1 |
| 14 | 4 | `max_streams` | ≥ 100 |
| 18 | 2 | `agent_id_len` | must match the remaining payload; ≤ 1024 |
| 20 | n | `agent_id` | UTF-8 |

A HELLO whose length does not match `agent_id_len` is `FRAME_SIZE`. Any other violation except the codec is `PROTOCOL`.

### Rules

1. **The client speaks first.** Its first frame is HELLO (flags 0). It may then send TASK_REQUESTs at once, within the defaults, without waiting for the server (pipelining). The handshake therefore costs no round trip beyond TCP (and TLS).
2. **The server answers** with HELLO carrying ACK, then CAPABILITIES. The client does not acknowledge.
3. **Codecs are declared, not negotiated.** Each side encodes what it sends with its own codec and decodes what it receives with the peer's. Pipelined requests are never ambiguous: the client's HELLO precedes them on the same ordered byte stream.
4. **Defaults until the peer's HELLO arrives:** `max_frame_size` 16 384, `stream_window` 65 536, `conn_window` 65 536, `max_streams` 100. A HELLO may only raise them, so anything sent under the defaults stays valid.
5. **Windows are at least 2 × `max_frame_size`,** so a full-size head frame always fits once the receiver returns credit.
6. The first frame from either side must be HELLO (or a connection-level ERROR); anything else is `PROTOCOL`. A second HELLO is `PROTOCOL`. Only the server's HELLO carries ACK.
7. A server closes a connection whose HELLO has not arrived within a timeout (10 s in the reference implementation).
8. When the peer's HELLO arrives, add `peer.conn_window − 65 536` to the connection send window and `peer.stream_window − 65 536` to every open stream's send window.

## 5. Codecs and payloads

- **MessagePack (default):** every payload struct is a MessagePack **array** in the field order below, never a map, so field names are not sent. Integers use the smallest encoding that fits. Text is a `str`, binary is a `bin`, an absent byte string is `nil`.
- **JSON:** the same structs as objects with the field names below; binary is base64. Used for the codec ablation (experiment 6).
- A payload that fails to decode is a stream-level `PROTOCOL` error (`RST_STREAM`).

Field order (it is part of the protocol: only append new fields at the end):

```
TaskRequest  = [skill: str, priority: uint (0..7), params: Params, body_len: uint, deadline_ms: uint]
Params       = [size: uint, kind: str, text: str, bin: bin|nil, tokens: uint,
                token_delay_ms: uint, steps: uint, step_delay_ms: uint]
TaskUpdate   = [seq: uint, progress: uint (0..100), text: str, bin: bin|nil,
                body_len: uint, related_stream: uint]
Capabilities = [skills: [SkillInfo...]]
SkillInfo    = [name: str, desc: str, params_schema: str]
```

- `priority` is 0 (most urgent) to 7. A client that does not choose sends 5 (team decision K4). A value above 7 is a stream-level `PROTOCOL` error.
- `Params` mirrors the HTTP baseline's JSON-RPC params, so both stacks carry the same data.

## 6. Messages: head frame plus body

- A message is a **head frame** (TASK_REQUEST or TASK_UPDATE) and an optional **body**.
- A head frame always fits in one frame. An implementation never splits one; encoding a head larger than the peer's `max_frame_size` is a local error.
- **`inline_max` = 8 KiB.** Data up to 8 192 bytes goes inline (`params.text`/`bin` or the update's `text`/`bin`). Larger data goes in the body: the head announces `body_len`, and exactly that many bytes follow as DATA frames of at most the peer's `max_frame_size`. 8 KiB leaves room for the other fields and for JSON's base64 expansion (8 192 B → about 11 KB), so an inline payload always fits in a 16 KiB frame.
- No other head frame goes on the stream until the body is complete.
- **END_STREAM is on the last frame of the stream:** the head if there is no body, otherwise the last DATA frame. END_STREAM on a head that announces a body is `PROTOCOL`.
- DATA that no head announced, more DATA than announced, or END_STREAM before the body is complete is a stream-level `PROTOCOL` error, answered with `RST_STREAM(PROTOCOL)`.

Example: a 1 MiB `echo` reply is `TASK_UPDATE{seq: 1, body_len: 1048576}` followed by 64 DATA frames of 16 384 bytes, END_STREAM on the last.

## 7. Streams

### Kinds

- **TASK_REQUEST opens a task stream.** The opener asks the peer to run a skill; the peer answers with TASK_UPDATEs (and DATA). Only the client opens task streams; a TASK_REQUEST from the server is refused with `RST_STREAM(REFUSED_STREAM)`. Server-initiated tasks on even IDs are **[not implemented]**.
- **TASK_UPDATE on a new stream opens a push stream:** an unsolicited one-way stream of updates from the side that opened it (either side; the server on even IDs), optionally tied to a task by `related_stream`. The push is half-closed from the start: the receiver never sends on it, except CANCEL or RST_STREAM to stop it. The sender ends it with END_STREAM. Pushes count against `max_streams` and use credit. A receiver that does not accept pushes answers `RST_STREAM(REFUSED_STREAM)`.
- Stream-opening frames (TASK_REQUEST, and the TASK_UPDATE that opens a push) leave a side in stream-ID order, so the peer always sees increasing IDs.

### Lifecycle

```
idle → open → half-closed (one side sent END_STREAM) → closed (both sent END_STREAM, or RST_STREAM / stream ERROR)
```

- The client sends its request with END_STREAM on its last frame; the server answers with updates, END_STREAM on the last.
- A peer may have at most `max_streams` streams open towards a side. A TASK_REQUEST beyond the limit gets `RST_STREAM(REFUSED_STREAM)`; the client may retry. A client waits instead of opening more than the server's `max_streams` (100 until the server's HELLO arrives).
- A stream stops counting against `max_streams` as soon as its side has queued its END_STREAM, so a peer that has just received the final update can open a new stream at once without being refused.
- Frames that arrive on a stream that is already closed are dropped. Their credit is still released (§8).

### Cancellation

- **CANCEL** is an application-level "please stop". The task's handler is told to stop and may still send a final update, or ends the stream with `ERROR(CANCELLED)`.
- **RST_STREAM** aborts the stream immediately with an error code. No more frames follow on it. A client whose call is abandoned sends `RST_STREAM(CANCELLED)`.

## 8. Flow control and priority

### Flow control

- Only TASK_UPDATE and DATA payloads use credit. Control frames and TASK_REQUEST do not; opening tasks is bounded by `max_streams`.
- The sender subtracts a frame's payload length from the stream and connection windows when it sends it, and adds increments from WINDOW_UPDATE. A WINDOW_UPDATE that takes a window above 2³¹−1 is `FLOW_CONTROL`. A WINDOW_UPDATE for a stream that has ended is ignored.
- The receiver charges every TASK_UPDATE and DATA frame to the connection window on arrival, whatever its stream's state, and to the stream window if the stream is open. Data beyond either window is `ERROR(FLOW_CONTROL)` and the connection closes.
- **When credit comes back:**
  - a TASK_UPDATE head: when the application reads the update;
  - DATA body bytes: as they arrive. The receiver buffers a whole body before handing the message over, so holding the credit until then would deadlock every body larger than the window (team decision K8);
  - frames on closed, reset or refused streams: at once;
  - everything still unread on a stream the receiver ends: at once. Without this rule every cancellation leaks connection credit until the connection stalls.
- The receiver sends a WINDOW_UPDATE once released bytes pass half the initial window, separately per stream and per connection. A stream that has received END_STREAM gets no more stream-level WINDOW_UPDATEs.

### Scheduler (sender side)

A side's writer asks the scheduler for one frame at a time, in this order:

1. Control frames (HELLO, CAPABILITIES, PING, WINDOW_UPDATE, CANCEL, RST_STREAM, ERROR), FIFO.
2. Stream-opening frames, FIFO, so stream IDs stay in order. A push opener also waits for credit.
3. Stream frames by priority level, strictly from 0 (most urgent) to 7. The level is the task's `priority` (or the push's), default 5.
4. Within a level, byte-based deficit round-robin with a 16 KiB quantum; a stream may overdraw by one frame.
5. A lower level that had sendable data while 1 MiB of higher-level traffic went out gets one quantum.

A stream is eligible only if both windows cover its next frame: a whole TASK_UPDATE (it cannot be split), or 1 byte of DATA. A body is cut into DATA frames only when its turn comes, to at most `min(rest of body, peer max_frame_size, stream window, connection window)`.

Priority only works while frames wait in the scheduler. The reference implementation therefore keeps its write buffer to about one frame, writes one frame per `Write` call, and on Linux sets `TCP_NOTSENT_LOWAT` (32 KiB by default) so the kernel does not hold megabytes of already-chosen bytes. An urgent frame then waits for at most one frame being written, plus the low-water mark, plus whatever the network itself has queued.

## 9. Golden vectors

Hex, with spaces between fields. Checked by `frame/golden_test.go`.

| Frame | Bytes |
|---|---|
| Client HELLO, MessagePack, defaults, `agent-a` | `01 01 00 00000000 0000001b` `00 00 00004000 00010000 00010000 00000064 0007 6167656e742d61` |
| Server HELLO+ACK, 1 MiB / 3 MiB windows, 1024 streams, `agent-b` | `01 01 02 00000000 0000001b` `00 00 00004000 00100000 00300000 00000400 0007 6167656e742d62` |
| DATA, stream 3, END_STREAM, `"abc"` | `01 05 01 00000003 00000003 616263` |
| CANCEL, stream 9, `"user"` | `01 06 00 00000009 00000004 75736572` |
| RST_STREAM, stream 5, CANCELLED | `01 07 00 00000005 00000004 00000006` |
| PING with ACK | `01 08 02 00000000 00000008 0102030405060708` |
| WINDOW_UPDATE, connection, +32 768 | `01 09 00 00000000 00000004 00008000` |
| ERROR, connection, UNSUPPORTED_VERSION `"v2"` | `01 0a 00 00000000 00000006 00000009 7632` |
| GOAWAY, last stream 7, NO_ERROR | `01 0b 00 00000000 00000008 00000007 00000000` |

MessagePack payloads, checked by `codec/codec_test.go`:

| Payload | Bytes | Size |
|---|---|---|
| `TaskUpdate{seq: 1, progress: 2, text: "agent "}` | `96 01 02 a6 6167656e7420 c0 00 00` | 13 B (JSON: about 40 B) |
| `TaskRequest{skill: "echo", priority: 5, params: {text: "hi"}}` | `95 a4 6563686f 05 98 00 a0 a2 6869 c0 00 00 00 00 00 00` | 20 B |

A one-token streaming update on the wire is therefore 11 B of header + 13 B of payload = 24 bytes.
