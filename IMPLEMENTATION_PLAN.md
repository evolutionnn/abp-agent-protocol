# ABP: Implementation Plan for the Code

Source: `ABP_Project_Proposal.pdf` (CSE 476). This plan covers everything in proposal §4 (code deliverables) plus the code that §5 (evaluation) needs. It doesn't cover writing the report or preparing the presentation.

## What changed in revision 3

A second review raised six points. Five were valid. Point 1 was wrong about the kernel, but it exposed two real gaps. Points 1 and 3 were checked against the Go 1.25.6 source and the Linux kernel documentation.

| # | Review point | Verdict | Fix | Where |
|---|---|---|---|---|
| 1 | `TCP_NOTSENT_LOWAT` only gates epoll, so `write()` still fills the whole send buffer | **Not valid as stated.** The kernel docs say `sendmsg()` "will also not add new buffers if the limit is hit". A non-blocking write then comes back short or with `EAGAIN`, and Go waits on epoll, which also honours the limit. Two real gaps remained: the backlog can overshoot by about one kernel buffer, and the option only helps if the writer never hands a whole body to a single `Write` call. | One frame per `Write` call. A corrected worst-case bound. Measure the unsent backlog (`tcpi_notsent_bytes`) to prove it works on the benchmark kernel. | §4.3 |
| 2 | ERROR uses the codec, but errors before the handshake happen before the codec is known | Valid | Every control frame (ERROR, CANCEL, GOAWAY included) has a fixed binary layout. The codec applies only to CAPABILITIES, TASK_REQUEST and TASK_UPDATE. | §3.2 |
| 3 | Go's HTTP/2 reads frames of up to 1 MiB by default, and its receive buffers must be under 4 MiB | Valid. Confirmed in Go 1.25.6: `defaultMaxReadFrameSize = 1 << 20` on both server and client. The 4 MiB limit is in Go's documentation, though 1.25.6 doesn't enforce it. | `MaxReadFrameSize: 16384` on both sides. Windows of 1 MiB per stream and 3 MiB per connection on both stacks. Check the exchanged SETTINGS once with `GODEBUG=http2debug=2`. | §2, §4.5 |
| 4 | The scheduler treats a stream as sendable when its window is above 0, but a TASK_UPDATE can't be split | Valid | Sendable means the window covers the whole head frame (1 byte for DATA). New HELLO rule: windows must be at least 2 × `max_frame_size`, so a full head frame always fits once the receiver catches up. | §3.3, §4.3 |
| 5 | Exp 5 never builds a queue: a one-shot 1 MB transfer finishes in milliseconds on an uncapped link | Valid | Continuous low-priority bulk load, an urgent probe at a fixed rate, netem `rate`, and a netem queue of about 2 × BDP. A huge queue would become a FIFO that no sender can reorder. | §4.7, §4.8 |
| 6 | The client can't read the server's CPU use; Exp 4 has no concurrency or token delay; `echo` has no inline-vs-DATA threshold | Valid | An admin endpoint on a separate port. Exp 4 parameters and a minimum sample count. `inline_max` = 8 KiB in the spec. | §3.4, §4.6, §4.7 |

## What changed in revision 2

An external review found seven gaps in revision 1. All seven were valid. This revision fixes them, plus one related problem found while fixing #3.

| # | Problem in revision 1 | Fix | Where |
|---|---|---|---|
| 1 | Pipelining TASK_REQUEST before HELLO+ACK clashed with negotiating the codec in HELLO. HELLO had no fixed encoding of its own, and only one `initial_window` field. | HELLO has a fixed binary layout. Each side *declares* its codec instead of negotiating one. Spec defaults apply until the peer's HELLO arrives, and HELLO can only raise them. Stream and connection windows are separate fields. | §3.3 |
| 2 | TASK_REQUEST used flow-control credit, so a burst of tasks could stall on the connection window. Payloads over 16 KB had no defined encoding. Credit for frames arriving on a stream we had reset was never returned. | TASK_REQUEST is outside flow control, bounded by `max_streams`. Large payloads are a head frame plus a DATA body. Frames on reset or refused streams are always counted and credited back. | §3.4, §3.5 |
| 3 | The scheduler counted frames, not bytes (revision 1 also contradicted itself here). A low-priority 16 KB chunk weighed the same as a 64 B urgent frame. | Strict priority between levels, byte-based deficit round-robin within a level, byte-based protection against starvation. | §4.3 |
| 4 | Go's HTTP/2 server allows 250 concurrent streams by default. At concurrency 1000, Go's client silently opens extra TCP connections. | Raise the limit to 1024, the same as ABP's `max_streams`. The harness counts TCP connections and fails runs that open extra ones. | §4.5 |
| 5 | The main HTTP/1.1 baseline used unbounded connections, giving it 100–1000× the congestion window of a single connection. | The main baseline uses a pool of 6. Pools of 1 and unbounded become labelled sensitivity runs. | §2, §4.7 |
| 6 | Binary MessagePack can't be sent over text-based SSE, so the codec ablation was undefined. | The ablation uses text payloads, plain request/response bodies, and a length-prefixed binary stream for both codecs. | §4.5, §4.7 |
| 7 | "Server push" was really server-initiated TASK_REQUEST, which is peer RPC rather than unsolicited notification. The schedule assumed the code starts from nothing on Dec 4. | A push is a stream that opens with TASK_UPDATE. The schedule starts with a status check and splits the work into MVP and stretch. The language advice depends on whether a prototype exists. | §3.6, §7, §0 |
| + | Found while fixing #3: frames already handed to the kernel can't be reordered, and Linux lets several MB pile up in the socket send buffer. That hides any priority effect. | Set `TCP_NOTSENT_LOWAT` and keep the write buffer at about one frame. | §4.3 |

---

## 0. Language recommendation: **Go**, if you're starting from scratch

Use **Go (1.24 or newer, ideally the current release)** for everything that gets measured: the ABP library, the demo agents, the HTTP baselines and the benchmark harness. Use Python (pandas + matplotlib) only to plot the harness's output offline.

**This only holds if no prototype exists yet.** The proposal planned a working prototype by Nov 8. If one exists in Python, **keep Python**: rewriting the code three weeks before the deadline costs more than Go's advantages are worth. See §7, step 0.

### Why Go and not Python asyncio (the proposal's other option)

| Concern | Go | Python asyncio |
|---|---|---|
| **Fair baselines** ("same language", §5) | The `net/http` standard library includes production-grade HTTP/1.1 and HTTP/2, plus cleartext h2c through `http.Protocols` since 1.24. All three protocols are native Go code of similar quality. | HTTP/2 needs third-party stacks (h2, hypercorn, httpx) written in pure Python. HTTP/1.1 parsers are C-accelerated (httptools, aiohttp). The ABP codec would be pure Python. You'd end up measuring library implementations, not protocols. |
| **Measuring the protocol, not the interpreter** | The codec and scheduler run at microsecond scale, so protocol effects show through: bytes on the wire, round trips, head-of-line (HoL) blocking. | Per-frame interpreter overhead and a single-core event loop dominate at 1000 concurrent tasks with small payloads. The results would mostly describe CPython. |
| **Concurrency model** | One goroutine per stream plus one reader and one writer goroutine per connection. That matches Fig. 1 directly. | Works, but saturates one core. |
| **Binary encoding and socket options** | `encoding/binary` and mature MessagePack libraries. `golang.org/x/sys/unix` covers `TCP_NOTSENT_LOWAT`. | `struct`, `msgpack` and `socket.setsockopt` all work. |
| **Testing** | `go test`, the `-race` detector, native fuzzing (`go test -fuzz`), built-in benchmarks, `pprof`. | pytest, hypothesis. |
| **tc-netem deployment** | One static binary and a tiny Docker image. | An interpreter and a venv in every container. |

**When Python is the better choice:** a prototype already exists in Python, or nobody on the team has written Go and there's no time to learn it. In that case, use asyncio + uvloop, run *the same* HTTP stack for both h1 and h2 (hypercorn server, httpx client), and state the performance caveat explicitly in the report. Every protocol decision in §2–§3 applies unchanged.

### Libraries

| Purpose | Library |
|---|---|
| MessagePack payloads | `github.com/vmihailenco/msgpack/v5` (simple, reflection-based). Switch to `github.com/tinylib/msgp` (code generation) only if pprof shows encoding is hot. |
| Latency histograms | `github.com/HdrHistogram/hdrhistogram-go` |
| HTTP/1.1, HTTP/2, h2c | Standard library `net/http`, configured through `http.Protocols` and `http.HTTP2Config` (Go 1.24+) |
| Socket options | `golang.org/x/sys/unix` (`TCP_NOTSENT_LOWAT`) |
| TLS | `crypto/tls` with one self-signed certificate shared by all three protocols |
| Goroutine leak checks | `go.uber.org/goleak` |
| Plots | Python 3 + pandas + matplotlib (`analysis/` only) |

---

## 1. Requirements extracted from the proposal

### Functional requirements

| ID | Requirement | Source |
|---|---|---|
| F1 | 11-byte header `[Version 1B, Type 1B, Flags 1B, Stream ID 4B, Length 4B]` followed by the payload | §2, Fig. 1 |
| F2 | One persistent TCP connection per agent pair, with TCP_NODELAY | §2, Fig. 1 |
| F3 | Many logical streams (one per task) multiplexed by Stream ID. The client opens odd IDs (1, 3, 5, …) | §2, Fig. 1 |
| F4 | Frame types: HELLO, CAPABILITIES, TASK_REQUEST, TASK_UPDATE, DATA, CANCEL, RST_STREAM, PING, WINDOW_UPDATE, ERROR | §2 |
| F5 | Session and capability handshake (agent identity, skill discovery) | §2, Fig. 1 |
| F6 | Per-stream credit-based flow control | §2 |
| F7 | A priority scheduler that lets control frames interleave ahead of bulk data | §2 |
| F8 | Large payloads split into bounded DATA frames (default 16 KB) | §2 |
| F9 | Full duplex, with server push | §2 |
| F10 | Compact payload encoding (varint/MessagePack) instead of text headers and JSON | §2 |
| F11 | Client/server API: `open_stream`, `send`, `on_message` | Fig. 1 |
| F12 | Two demo agents: a task request with streamed partial responses | §4 |
| F13 | HTTP/1.1 + JSON and HTTP/2 + JSON baselines (REST/JSON-RPC) running identical workloads | §4 |
| F14 | A benchmark harness that measures and plots automatically | §4 |
| F15 | A public Git repo with unit tests and a written protocol spec | §4 |

### Evaluation requirements

| ID | Requirement |
|---|---|
| E1 | Metrics: throughput (msg/s, MB/s); request-to-response latency at p50/p95/p99; time to first byte (TTFB) of streamed updates; overhead in bytes per message |
| E2 | Variables: concurrency 1 to 1000; payload 64 B to 1 MB; tc-netem with RTT 10 to 200 ms applied in both directions and 0 to 5% loss |
| E3 | Same language and workload for every protocol, with TLS either on or off for all of them |
| E4 | Measure and discuss TCP-level head-of-line blocking under loss honestly |

---

## 2. Decisions the proposal leaves open

The proposal doesn't settle these, but the code depends on them. §3 has the protocol details.

1. **The ABP header is 2 bytes *larger* than HTTP/2's.** HTTP/2's frame header is 9 bytes (3B length, 1B type, 1B flags, 4B stream ID). Any overhead advantage therefore comes from having no HPACK header blocks or HTTP semantics, and from MessagePack replacing JSON. Keep the 11 bytes as proposed, but make the overhead argument on those grounds in the report.

2. **Encoding is a confound.** ABP differs from the baselines in two ways at once: the framing protocol and the payload encoding (MessagePack vs JSON). Make the payload codec switchable (`msgpack | json`) in both ABP and the HTTP baseline, and run the ablation in §4.7, Exp 6. That shows how much of the gain comes from each. It's also the question you're most likely to get at the presentation.

3. **The main HTTP/1.1 baseline uses a pool of 6 connections.** That's the usual per-host browser limit and a typical client default. An unbounded pool would give HTTP/1.1 up to 1000 independent TCP connections, which means 1000 initial congestion windows and independent loss recovery against ABP's one. That isn't a protocol comparison. Run pool = 1 (one connection, like ABP) and pool = unbounded only as labelled sensitivity runs (§4.7). With 6 connections at high concurrency, HTTP/1.1 latency is dominated by request queueing. That's exactly the request-level HoL blocking the proposal's motivation describes, so it's a fair thing to show. The report should still note that 6 connections start with 6× the initial congestion window of one.

4. **Streaming in the HTTP baselines mirrors A2A and MCP.** Send a JSON-RPC 2.0 request with `POST /rpc`, and stream the response as Server-Sent Events (SSE, `text/event-stream`), one event per partial update. SSE is a text format, so it can't carry raw MessagePack. The codec ablation therefore uses a length-prefixed binary stream instead (§4.5).

5. **Frame size, windows and stream limits must match across stacks.** A 64 KB window at 200 ms RTT caps a stream at about 320 KB/s. Go 1.25's HTTP/2 defaults differ from ABP's on all three counts: it reads frames of up to 1 MiB (ABP uses 16 KiB), it has its own window sizes, and its server allows 250 concurrent streams. Use the same values on both stacks: 16 KiB frames, 1 MiB per stream, 3 MiB per connection, and 1024 streams (§4.5). Go documents its receive buffers as valid only below 4 MiB, which is why the connection window is 3 MiB. Record all of these with every result.

6. **CANCEL and RST_STREAM mean different things.** CANCEL is an application-level "please stop": the task may still send a final TASK_UPDATE with END_STREAM. RST_STREAM is an immediate protocol-level abort with an error code, and no more frames follow on that stream.

7. **GOAWAY is optional and not in the proposal (stretch).** It shuts a connection down gracefully by announcing the last processed stream ID.

8. **Flow control covers TASK_UPDATE and DATA only (§3.5).** Opening a task is limited by `max_streams`, not by credit. Frames on reset streams are still counted and credited back.

9. **The handshake doesn't cost a round trip, and stays unambiguous (§3.3).** HELLO has a fixed binary layout. Codecs are declared, not negotiated. Defaults apply until the peer's HELLO arrives.

10. **Payloads above `inline_max` (8 KiB) are a head frame plus a DATA body (§3.4).** This covers the 1 MB end of the payload sweep.

11. **"Server push" means unsolicited streams (§3.6).** A stream that opens with TASK_UPDATE is a push. A server-initiated TASK_REQUEST is the server asking the client to run a task, which is a separate feature.

---

## 3. Protocol spec v1 (what the codec implements)

### 3.1 Frame header (11 bytes, big-endian)

```
 0        1        2        3                  7                  11
+--------+--------+--------+------------------+------------------+-------------
| Version|  Type  | Flags  |  Stream ID (u32) |   Length (u32)   | Payload ...
+--------+--------+--------+------------------+------------------+-------------
```

- **Version** is `0x01`. On a mismatch, send `ERROR(UNSUPPORTED_VERSION)` and close.
- **Stream ID** `0` is connection level (HELLO, CAPABILITIES, PING, connection WINDOW_UPDATE, connection ERROR, GOAWAY). The top bit is reserved and must be 0, which gives a 31-bit ID space as in HTTP/2. Client-initiated IDs are odd; server-initiated IDs are even. IDs strictly increase.
- **Length** must not exceed the receiver's `max_frame_size`, which is 16 384 until its HELLO says otherwise. A larger value triggers `ERROR(FRAME_SIZE)` and a close, which also stops a corrupt header from causing a 4 GB allocation.

### 3.2 Frame types

"Codec" means the encoding the *sending* side declared in its HELLO: MessagePack or JSON. **Only CAPABILITIES, TASK_REQUEST and TASK_UPDATE use the codec.** Every control frame has a fixed binary layout, because some of them can be sent before the peer knows which codec to read, such as an ERROR about an unsupported version or codec. This also keeps the codec ablation clean: the codec only touches application payloads.

| Code | Type | Stream | Payload | Uses credit |
|---|---|---|---|---|
| `0x01` | HELLO | 0 | **Fixed binary layout (§3.3)**, the same in every codec. The server's HELLO carries the ACK flag. | no |
| `0x02` | CAPABILITIES | 0 | Codec: `{skills: [{name, desc, params_schema?}]}` | no |
| `0x03` | TASK_REQUEST | new ID; opens a task stream | Codec: `{skill, priority 0–7, params, body_len, deadline_ms?}` | **no** (bounded by §3.5) |
| `0x04` | TASK_UPDATE | an existing task stream, or a new ID to open a push stream | Codec: `{seq, progress 0–100, partial, body_len, related_stream?}` | **yes** |
| `0x05` | DATA | a stream whose last head frame announced a body | Raw body bytes (§3.4) | **yes** |
| `0x06` | CANCEL | a stream | Fixed: an optional UTF-8 reason (the rest of the payload) | no |
| `0x07` | RST_STREAM | a stream | Fixed: u32 error code | no |
| `0x08` | PING | 0 | Fixed: 8 opaque bytes. The ACK echoes them. | no |
| `0x09` | WINDOW_UPDATE | 0 or a stream | Fixed: u32 increment | no |
| `0x0A` | ERROR | 0 or a stream | Fixed: u32 code, then an optional UTF-8 message (the rest of the payload) | no |
| `0x0B` | GOAWAY *(stretch)* | 0 | Fixed: u32 last stream ID, u32 code | no |

- **Flags:** `0x01` END_STREAM, `0x02` ACK. All other bits are reserved: senders must leave them 0 and receivers ignore them.
- **Error codes:** NO_ERROR, PROTOCOL, FLOW_CONTROL, FRAME_SIZE, STREAM_CLOSED, REFUSED_STREAM, CANCELLED, UNKNOWN_SKILL, INTERNAL, UNSUPPORTED_VERSION, UNSUPPORTED_CODEC.
- **An ERROR about the version or codec is best effort.** The sender writes it and closes, whether or not the peer can read it. The version byte always comes first in the header, so any future version can at least recognise the mismatch.
- **Encode MessagePack payloads as arrays, not maps** (`msgpack:",as_array"`). String keys bring back exactly the verbosity that ABP sets out to remove from JSON.

### 3.3 HELLO and the handshake

**HELLO payload: a fixed layout, big-endian, never codec-encoded**

| Offset | Size | Field | Meaning |
|---|---|---|---|
| 0 | 1 | `codec` | `0` = MessagePack, `1` = JSON. The encoding this side uses for every codec payload *it sends*. |
| 1 | 1 | reserved | Must be 0 |
| 2 | 4 | `max_frame_size` | Largest frame this side will accept. At least 16 384. |
| 6 | 4 | `stream_window` | Initial receive window this side gives each stream. At least 65 536, and at least 2 × `max_frame_size`. |
| 10 | 4 | `conn_window` | Initial receive window this side gives the whole connection. At least 65 536, and at least 2 × `max_frame_size`. |
| 14 | 4 | `max_streams` | Concurrent streams this side accepts from the peer. At least 100. |
| 18 | 2 | `agent_id_len` | Length of `agent_id` |
| 20 | n | `agent_id` | UTF-8 |

**Rules**

- **Codecs are declared, not negotiated.** Each side encodes its own payloads with the codec it declared, and every implementation decodes both. A pipelined TASK_REQUEST can never be ambiguous: the client's HELLO arrives before it on the same ordered TCP stream. If a side declares an unknown codec, the peer sends `ERROR(UNSUPPORTED_CODEC)` and closes. In benchmark runs, both sides declare the same codec.
- **Defaults apply until the peer's HELLO arrives:** `max_frame_size` 16 384, `stream_window` 65 536, `conn_window` 65 536, `max_streams` 100.
- **HELLO can raise the defaults but never lower them.** A value below its default is a `PROTOCOL` error. That way, anything sent under the defaults is still legal once the real values arrive.
- **Windows must be at least twice the frame size.** A head frame can't be split, so it needs its whole size in window at once. The receiver returns credit once half a window has been consumed. So once it has read everything it was sent, the sender always has more than half a window left. Windows of at least 2 × `max_frame_size` therefore guarantee that a full-size head frame always fits eventually. A HELLO that breaks this rule is a `PROTOCOL` error.
- **When the peer's HELLO arrives**, add `(peer.conn_window − 65 536)` to the connection's send window and `(peer.stream_window − 65 536)` to the send window of every stream already open. HTTP/2 handles `SETTINGS_INITIAL_WINDOW_SIZE` the same way. Values only go up, so windows never go negative.
- **Pipelining:** the client may send TASK_REQUESTs right after its own HELLO, up to the default 100 streams and within the default windows, without waiting for the server's HELLO+ACK. This avoids paying an extra round trip that HTTP/2 doesn't pay.
- The server answers with its HELLO (ACK flag set), then CAPABILITIES. The client doesn't acknowledge the server's HELLO.

### 3.4 Messages larger than one frame

- A message is a **head frame** (TASK_REQUEST or TASK_UPDATE, codec-encoded, always within `max_frame_size`) plus an optional **body**.
- If the head has `body_len > 0`, the next `body_len` bytes of DATA on that stream are its body. They travel as raw bytes in DATA frames of at most `max_frame_size`, which the scheduler chunks (§4.3). No other head frame goes on that stream until the body is complete.
- **END_STREAM goes on the last frame of the stream:** the head frame if there's no body, otherwise the last DATA frame.
- DATA that no head announced, or more DATA than announced, is a `PROTOCOL` error, answered with RST_STREAM.
- **Inline limit:** a payload of up to `inline_max` = 8 KiB goes inline in `params` or `partial`, encoded with the codec. A larger payload goes in the body as raw bytes.
  - The limit leaves room for the head frame's other fields and for JSON's base64 expansion of binary data (8 KiB becomes about 11 KiB), so an inline payload always fits in a 16 KiB frame.
  - Benchmark text payloads use only ASCII letters and digits, so JSON never escapes them.
  - Record `inline_max` with every result. It decides which payload sizes the codec touches (§4.7, Exp 6).
- If an encoded head frame would be larger than `max_frame_size`, the library returns an error. It never splits a head frame silently.
- Example: a 1 MB `echo` reply is `TASK_UPDATE{seq: 1, body_len: 1048576}` followed by 64 DATA frames, with END_STREAM on the last one.

### 3.5 Flow control rules

- **What uses credit:** the payload bytes of TASK_UPDATE and DATA. Control frames never do, and neither does TASK_REQUEST.
- **Why TASK_REQUEST is exempt:** opening a task should be limited by `max_streams`, not by how much bulk data other streams have in flight. If requests used credit, a burst of 1000 tasks would queue behind other streams' transfers on the connection window. If the receiver also returned a request's credit only once a handler picked it up, the connection could deadlock. HTTP/2 makes the same choice: HEADERS frames aren't flow-controlled.
  - Requests stay bounded anyway: a TASK_REQUEST fits in one frame, and streams beyond `max_streams` are refused with `RST_STREAM(REFUSED_STREAM)` (the client retries). So the most a receiver ever buffers for requests is `max_streams × max_frame_size` (1024 × 16 KB = 16 MB).
  - Request *bodies* are DATA, so they do use credit.
- **Sender:** subtract a frame's payload length from its stream window and the connection window when the frame is sent. Add the increment when a WINDOW_UPDATE arrives.
- **Receiver: charge every frame on arrival.** Each TASK_UPDATE and DATA frame is charged to the connection window when it arrives, whatever state its stream is in: open, half-closed, reset by us, refused or unknown. RFC 9113 §6.9 has the same rule.
- **Release bytes that will never be read.** Credit the bytes back to the connection straight away if their stream is closed, reset or refused. When we reset a stream ourselves, release anything in its inbound queue that the application hasn't read. Without this rule, every cancellation leaks connection credit, and after enough cancellations the whole connection stalls. That's the classic HTTP/2 flow-control deadlock.
- **Batching:** send one WINDOW_UPDATE once the consumed bytes pass half the initial window. Track the stream and the connection separately.
- **Violation:** if the peer sends beyond its window, send `ERROR(FLOW_CONTROL)` and close.

### 3.6 Stream kinds: tasks and pushes

The first frame on a new stream decides what kind of stream it is.

- **TASK_REQUEST opens a task stream.** The side that opens it asks the peer to run a skill, and the peer answers with TASK_UPDATE and/or DATA. Either side can open one: the client on odd IDs, the server on even IDs (agent B asking agent A to do something). This is peer-to-peer RPC, not push.
- **TASK_UPDATE opens a push stream.** It's an unsolicited, one-way stream of updates from the side that opened it: notifications, events, or status changes that no request asked for.
  - The optional `related_stream` field ties a push to an existing task, for example "the result artifact for task 5 is ready".
  - The receiver handles it in `OnPush` and can stop it with CANCEL or RST_STREAM. The sender ends it with END_STREAM.
  - Push streams count against `max_streams` and use credit like any other TASK_UPDATE.
- **The HTTP equivalent** is a long-lived SSE subscription (`GET /events`) opened at startup. That's how A2A and MCP deliver server-initiated messages over HTTP. HTTP/2's own server push only pushes responses to requests the client would have made, and Go's client turns it off.

### 3.7 Connection lifecycle

1. The client opens TCP, optionally wrapped in TLS. Go enables TCP_NODELAY by default. On Linux, also set `TCP_NOTSENT_LOWAT` (§4.3).
2. The client sends HELLO and may pipeline TASK_REQUESTs within the defaults (§3.3).
3. The server sends HELLO+ACK, then CAPABILITIES.
4. Either side opens task or push streams (§3.6). Each message is a head frame plus an optional body (§3.4).
5. Either side can send CANCEL or RST_STREAM. Sending PING while idle is optional.
6. To shut down, send GOAWAY (stretch) and then close.

### 3.8 Stream states

`idle → open → half-closed (local or remote) → closed`

A stream moves to half-closed when one side sends END_STREAM. It closes once both sides have sent END_STREAM, or when either side sends RST_STREAM. A push stream is half-closed from the moment it opens, because the receiver never sends on it. A frame on a closed stream gets `RST_STREAM(STREAM_CLOSED)`, except for a short grace period after a local reset, as in HTTP/2. Either way, its credit is released (§3.5). A stream beyond `max_streams` gets `RST_STREAM(REFUSED_STREAM)`.

### 3.9 Golden vectors

The spec includes hex dumps of example frames, including a HELLO and a head frame followed by a DATA body. The codec tests check against the same bytes, so the spec and the code can't drift apart.

---

## 4. Code architecture

### 4.1 Repository layout

```
abp/                                   go.mod  (module github.com/<team>/abp)
├── spec/PROTOCOL.md                   written protocol spec (deliverable)
├── frame/                             [Ahmet]  pure codec, no connection state
│   ├── header.go                      Header struct, 11-byte encode/decode
│   ├── types.go                       Type, Flags, ErrCode constants + String()
│   ├── hello.go                       fixed-layout HELLO encode/decode (§3.3)
│   ├── control.go                     fixed-layout control frames (ERROR, CANCEL, RST_STREAM…)
│   ├── io.go                          ReadFrame(r, maxSize) / WriteFrame(w, ...)
│   ├── payloads.go                    TaskRequest, TaskUpdate… (msgpack as_array)
│   └── frame_test.go, fuzz_test.go, golden_test.go
├── codec/                             [Ahmet]  pluggable payload codec: msgpack | json
├── abp/                               [Sultan] connection runtime + public API
│   ├── conn.go                        reader loop, writer loop, stream table
│   ├── stream.go                      state machine, inbound queue, task + push streams
│   ├── scheduler.go                   priority write scheduler
│   ├── flow.go                        send/recv windows, release-on-reset accounting
│   ├── session.go                     HELLO/CAPABILITIES, settings, PING, GOAWAY
│   ├── sockopt_linux.go               TCP_NOTSENT_LOWAT
│   ├── client.go, server.go           Dial, Serve, Handler, Call(), Push()
│   └── *_test.go                      unit, stress, race, leak tests
├── agents/                            [Evrim]
│   ├── skills/                        protocol-agnostic skills shared by ABP and HTTP
│   ├── cmd/agent-b/                   ABP server agent
│   └── cmd/agent-a/                   ABP client agent (demo CLI)
├── baseline/                          [Evrim]
│   ├── httpserver/                    JSON-RPC 2.0 + SSE, /events, length-prefixed stream
│   ├── httpclient/                    client for h1 / h2 (TLS) / h2c
│   └── cmd/http-agent-b/
├── internal/countconn/                [Rüya]   net.Conn wrapper: counts bytes and dials
├── bench/                             [Rüya]
│   ├── cmd/abpbench/                  one binary: server|client --proto abp|h1|h2
│   ├── workload/                      workload definitions + result schema
│   ├── netem/                         docker-compose.yml, netem.sh, run_matrix.sh
│   └── results/                       raw JSONL (gitignored or in a release asset)
├── analysis/                          [Rüya]   plots.py, requirements.txt
├── Makefile                           test, fuzz, bench, plots, docker
└── .github/workflows/ci.yml
```

**`agents/skills` is the "identical workload" guarantee.** The ABP server and the HTTP server call the same Go code, so the only thing that differs between them is the protocol.

### 4.2 Frame codec (`frame/`)

- `type Header struct { Version, Type, Flags uint8; StreamID, Length uint32 }`
- `func (h Header) AppendTo(b []byte) []byte` uses `binary.BigEndian.AppendUint32`.
- `func ReadFrame(r io.Reader, maxSize uint32) (Header, []byte, error)` reads the 11-byte header with `io.ReadFull`, validates the version, the reserved bit and the length, then reads the payload with `io.ReadFull`.
- `hello.go` and `control.go` encode and decode HELLO and the control frames (ERROR, CANCEL, RST_STREAM, PING, WINDOW_UPDATE, GOAWAY) by hand, with no codec involved. `hello.go` also enforces the HELLO minimums, including windows of at least 2 × `max_frame_size`.
- v1 allocates a new payload buffer per frame. Add `sync.Pool` buffers in v2, and only if pprof shows GC pressure. Pooling needs a clear rule about who owns a buffer, and bugs in that rule are hard to find.
- Head-frame payload structs carry `_msgpack struct{} \`msgpack:",as_array"\``.
- The `codec` package exposes `Marshal/Unmarshal` behind an interface. Each connection keeps two codecs: the one it declared for sending and the one the peer declared for receiving.

### 4.3 Connection runtime (`abp/`)

**Goroutines per connection**

- **1 reader goroutine** runs a `ReadFrame` loop and dispatches by stream ID.
  - It handles control frames inline: PING gets an ACK queued, WINDOW_UPDATE adds credit, HELLO applies the window deltas (§3.3), ERROR and GOAWAY trigger shutdown.
  - It charges TASK_UPDATE and DATA to the connection window *before* dispatching, and releases the bytes at once if the stream is closed, reset or refused (§3.5).
  - It appends stream frames to that stream's inbound queue. When the peer opens a new stream, it creates the stream and calls the task handler or `OnPush` in a new goroutine.
  - **The reader must never block on a slow stream.** If it did, one slow consumer would stall every stream on the connection, which is application-level HoL blocking. Inbound queues are bounded by the windows (and by `max_streams × max_frame_size` for requests), so the queue can be an unbounded slice guarded by a mutex and condition variable.
- **1 writer goroutine** asks the scheduler for the next frame and writes it to a `bufio.Writer`. It **flushes only when the scheduler has nothing ready**, which coalesces small frames into one syscall or TCP segment without delaying anything. That's the main throughput lever when NODELAY is on.
- **N stream goroutines** run application code that calls `Send` and `Recv`.

**Scheduler (`scheduler.go`)**

Revision 1 counted frames ("one frame per turn"). That lets a low-priority stream sending 16 KB DATA frames take most of the bytes from a high-priority stream sending 64 B updates. The scheduler now works in bytes:

1. **Control class: strict priority, FIFO.** PING/ACK, WINDOW_UPDATE, RST_STREAM, CANCEL, ERROR, HELLO, GOAWAY. Control frames always go out before any stream frame, which is what F7 asks for.
2. **Stream frames: strict priority by level**, from 0 (most urgent) to 7. A lower level only sends when no higher level has an eligible frame. This is the urgency model of HTTP's Extensible Priorities (RFC 9218), and it gives the clearest result for Exp 5.
3. **Within a level: byte-based deficit round-robin (DRR).** Each eligible stream gets a 16 KB byte quantum per round, so streams at the same level share bytes evenly whatever their frame sizes. A stream can overdraw by one frame, and the overdraft carries into its next round.
4. **Starvation protection, also in bytes.** While a lower level has eligible data, it's guaranteed one quantum after every `starvation_bytes` (default 1 MB) of higher-level traffic. That's at least about 1.5% of the link. Because it's counted in bytes rather than time, it's deterministic and testable.
5. **Eligibility:** a stream is eligible only if its stream window and the connection window both cover what its next frame needs. A TASK_UPDATE can't be split, so it needs its whole payload. DATA can be split, so it needs 1 byte. Frames that don't use credit only need to be queued.
   - Checking only for a window above 0 would mark a stream with 12 bytes of window and a 50-byte TASK_UPDATE as sendable, and the scheduler would keep picking a frame it can't send.
   - Blocked streams are parked until a WINDOW_UPDATE arrives. The window rule in §3.3 guarantees the wait ends.
6. **Bodies are chunked lazily.** The scheduler slices `min(remaining body, max_frame_size, stream window, connection window)` bytes when it's the stream's turn. A 1 MB body is never pre-split into 64 frames in memory.
7. **Decisions must stay late.** Priority only helps while frames are still waiting in the scheduler. Two buffers below it can hold already-chosen low-priority bytes ahead of a new urgent frame:
   - **The writer's `bufio.Writer`:** size it to about one maximum frame (16 KB + 11 bytes). Small frames still coalesce, but it never holds more than one big frame.
   - **The kernel's socket send buffer:** Linux auto-tunes it up to several MB, so the writer could hand over most of a 1 MB low-priority body before an urgent frame shows up. Set `TCP_NOTSENT_LOWAT` (for example 32 KB) through `SyscallConn()` and `golang.org/x/sys/unix`.
     - With it set, Linux delays epoll's writable signal, and `sendmsg()` also stops adding new buffers once the unsent backlog reaches the limit (kernel docs, `ip-sysctl`: `tcp_notsent_lowat`).
     - Go's `Write` tries the syscall first. A short write or `EAGAIN` makes it wait on epoll, which honours the same limit.
     - Without the option, much of the priority effect in Exp 5 disappears. Make it a flag (`--lowat on|off`) so Exp 5 can show the difference.
   - **Write one frame per `Write` call.** Go's `Write` doesn't return until every byte it was given is in the kernel. If the writer passed a whole 1 MB body to one call, all of it would be committed, and no urgent frame could get in before the call returned. The writer writes one frame at a time through the one-frame `bufio` buffer.
   - **Check that it works.** The kernel checks the limit only when it adds a new buffer, so the backlog can overshoot by up to one kernel buffer (tens of KB). During Exp 5, sample `tcpi_notsent_bytes` from `TCP_INFO` (`unix.GetsockoptTCPInfo`) on the server and record it. It should stay near the low-water mark with lowat on, and grow to MBs with it off.
   - With all of this in place, an urgent frame waits at most for one frame already being written, plus the low-water mark and one kernel buffer.

**Flow control (`flow.go`)** implements §3.5: send windows per stream and per connection, receive-side charging on arrival, release on reset, refusal or closure, and batched WINDOW_UPDATEs. Defaults are a 16 KB `max_frame_size`, and windows that match HTTP/2's receive buffers (§4.5). Record them with every result.

**Public API (`client.go`, `server.go`), following Fig. 1 (`open_stream`, `send`, `on_message`)**

```go
// Low level
conn, err := abp.Dial(ctx, addr, abp.Config{AgentID: "agent-a", Codec: codec.MsgPack, TLS: tlsCfg,
    OnPush: func(ctx context.Context, p *abp.PushStream) { /* unsolicited updates */ }})
caps := conn.PeerCapabilities()
s, err := conn.OpenStream(ctx, abp.Priority(2))                         // open_stream
err = s.SendTaskRequest(ctx, frame.TaskRequest{Skill: "echo", Params: p},
    abp.WithBody(bulk), abp.EndStream)                                  // send: head + DATA body
msg, err := s.Recv(ctx)                                                 // head + body; io.EOF at END_STREAM
s.Cancel("user aborted")                                                // CANCEL
s.Reset(frame.ErrCancelled)                                             // RST_STREAM

// High level
updates, err := conn.Call(ctx, "generate", params, abp.WithPriority(1)) // <-chan abp.Update

// Server side (on_message)
srv := abp.NewServer(abp.Config{AgentID: "agent-b", Codec: codec.MsgPack, MaxStreams: 1024})
srv.HandleSkill("echo", func(ctx context.Context, req *abp.Request, w abp.UpdateWriter) error {
    // ctx is cancelled when CANCEL or RST_STREAM arrives
    return w.Update(ctx, abp.Update{Seq: 1, Body: req.Body, Final: true}) // TASK_UPDATE + DATA, END_STREAM on last chunk
})
srv.Serve(ln)

// Push: open a stream with TASK_UPDATE (§3.6)
ps, err := conn.Push(ctx, abp.Update{Partial: event, RelatedStream: 5})
```

### 4.4 Demo agents (`agents/`)

A protocol-agnostic skill interface:

```go
type Skill interface {
    Name() string
    Run(ctx context.Context, params Params, emit func(Update) error) error
}
```

| Skill | Behaviour | Used for |
|---|---|---|
| `generate` | A mock LLM that streams N tokens with a configurable delay between tokens | Streaming and TTFB demo and benchmark |
| `echo` | Returns a payload of S bytes, either text or binary (`--payload-kind`). Above what fits in one frame, the payload is a DATA body (§3.4). | Unary latency, throughput and payload sweeps, codec ablation |
| `blob` | Returns S bytes as a DATA body | Bulk transfer (the 1 MB case), priority and HoL experiments |
| `progress` | A long-running task that emits progress % | Demonstrating CANCEL |

The mock is deterministic, which keeps the benchmarks reproducible. A real LLM backend could be added behind `generate` later, but the evaluation doesn't need one.

**Demo script (`agent-a`):**

1. Connect and print the server's capabilities.
2. Start a low-priority 1 MB `blob` and a high-priority `generate` at the same time. The streamed tokens interleave instead of waiting behind the transfer.
3. Agent B sends a push stream ("artifact for task N ready") that agent A didn't ask for.
4. Cancel a `progress` task.

One run shows every mechanism from §2 of the proposal, which makes it the live demo for the presentation.

### 4.5 HTTP baselines (`baseline/`)

**Endpoints**

- **`POST /rpc`** takes a JSON-RPC 2.0 body: `{"jsonrpc":"2.0","id":n,"method":"tasks/<skill>","params":{...}}`.
  - A unary skill returns a single JSON response.
  - A streaming skill answers `Accept: text/event-stream` with one SSE event per update: `data: {"jsonrpc":"2.0","id":n,"result":{seq,progress,partial}}`. The handler calls `http.Flusher.Flush()` after each event.
  - Binary payloads travel as base64 inside JSON, which is what JSON-based agent protocols really do.
- **`GET /events`** is a long-lived SSE subscription for server-initiated messages. It's the counterpart to ABP push streams.
- **Codec ablation only:**
  - Unary calls send plain `application/json` or `application/msgpack` bodies.
  - Streaming calls use a length-prefixed binary stream for *both* codecs, so only the codec changes. Each message is a u32 length followed by the encoded message, and the handler flushes after each one. SSE + JSON stays the realistic baseline in the main experiments.

**Cancellation:** the client cancels the request context. HTTP/1.1 closes the connection, and HTTP/2 sends RST_STREAM. Either way, the server handler's `ctx` is cancelled.

**Protocol modes** (Go 1.24+ `http.Protocols`, set on both the server and the `Transport`):

- `h1`: `SetHTTP1(true)` only.
- `h2` over TLS: negotiated with ALPN.
- `h2c` over cleartext: `SetUnencryptedHTTP2(true)`. The TLS-off configuration needs this mode.

**Settings to fix and record with every result**

- **h1:** `MaxConnsPerHost = 6` and `MaxIdleConnsPerHost = 6` for the main baseline. Go's default for idle connections is 2, which would make the client reconnect constantly. Sensitivity runs use 1 and unbounded; for unbounded, `MaxIdleConnsPerHost` must be at least the concurrency level.
- **h2 on the server:** `Server.HTTP2 = &http.HTTP2Config{MaxConcurrentStreams: 1024, MaxReadFrameSize: 16384, MaxReceiveBufferPerStream: 1 << 20, MaxReceiveBufferPerConnection: 3 << 20}`. Use the same values for ABP's `max_streams`, `max_frame_size` and windows.
  - Without `MaxConcurrentStreams`, Go's server allows 250 concurrent streams, and Go's client responds by quietly opening more TCP connections (4 at concurrency 1000).
  - Without `MaxReadFrameSize`, Go advertises 1 MiB frames (`defaultMaxReadFrameSize = 1 << 20` in Go 1.25). A 1 MB response could then travel as one HTTP/2 frame while ABP sends 64.
  - Go documents the receive buffers as valid only below 4 MiB. Go 1.25.6 doesn't enforce that yet, but staying inside the limit avoids depending on behaviour that may change.
- **h2 on the client:** set the same `MaxReadFrameSize` and receive buffers on `Transport.HTTP2`. This matters for downloads, because Go's client otherwise uses 4 MiB per stream and 1 GiB per connection. Send one warm-up request before the burst, so the client has the server's SETTINGS. A burst that starts before then can make the client dial extra connections.
- **Check the settings on the wire once:** run with `GODEBUG=http2debug=2`, which logs the SETTINGS frames both sides send, and confirm the values above.
- **Compression:** `DisableCompression: true`, so gzip doesn't distort bytes per message.

**Counting connections:** wrap the client's `DialContext` so every dial is counted. The harness records `tcp_conns` for each run, and fails the run if ABP or h2 used more than one connection or h1 used more than its pool size.

### 4.6 Benchmark harness (`bench/`)

```
abpbench server --proto abp|h1|h2 --tls=false --codec msgpack --addr :9000 --admin :9100
abpbench client --proto abp --addr server:9000 --admin server:9100 --workload unary|stream|bulk|hol|push \
                --concurrency 100 --payload 1024 --payload-kind text|binary \
                --updates 50 --token-delay 20ms --probe-rate 50 \
                --h1-pool 6 --priority on --lowat on \
                --duration 30s --warmup 5s --tls=false --codec msgpack \
                --out results/exp3.jsonl --tag rtt=50,loss=1
```

**Metrics (E1)**

| Metric | How it's measured |
|---|---|
| Throughput | Completed tasks/s and payload MB/s over the measurement window, excluding warmup |
| Latency | Time from task start to its final frame, recorded in an HDR histogram. Report p50, p95, p99, p99.9 and max. |
| TTFB | Time from task start to the first TASK_UPDATE or SSE event |
| Overhead | `countconn` wraps the raw TCP connection, *beneath* TLS when TLS is on. Bytes per message = (bytes in + bytes out) / tasks; overhead ratio = wire bytes / application payload bytes. Validate the counter once against `tcpdump`. It counts application-layer bytes, which is the part the protocol controls. |
| TCP connections | Dials counted per run (`tcp_conns`), checked against the expected number (§4.5) |
| Connection setup | TCP + TLS + HELLO, compared with TCP + TLS + the h2 preface, measured separately from steady state |
| CPU per message | `getrusage` on both processes, as the change over the measurement window. The client reads the server's figures through the admin endpoint (below). This is a cheap but strong argument for binary encoding. |
| Push delivery (stretch) | Time from the server emitting an event to the client receiving it: an ABP push stream vs `GET /events` |

**Admin endpoint:** the server and the client run in separate containers, so the client can't read the server's CPU use directly. `abpbench server --admin :9100` serves `GET /stats` on a separate port, so it never touches the measured connection. It returns getrusage, bytes and frames sent, the goroutine count and the `tcpi_notsent_bytes` samples. The client reads it when the measurement window opens and when it closes, and stores the difference.

**Load model**

- **Closed loop** for the concurrency sweep: N workers each keep one task outstanding, so concurrency equals N.
- **Fixed-rate probe (MVP, Exp 5):** sends tasks on a timer at `--probe-rate` per second, whatever the load.
- **Open loop (stretch)** at a fixed rate, about 50% of the measured maximum throughput, for the latency-focused runs. It reuses the probe's timer. Latency is measured from the *intended* send time, which avoids coordinated omission.
- **Minimum samples:** a reported p99 needs at least 1000 samples in the run. The harness marks runs that fall short, and you lengthen those runs.

**Output:** one JSON line per run. Each line holds every parameter, the metrics and the environment: Go version, git commit, windows, `max_streams` and h2 `HTTP2Config`, h1 pool, codec, `tcp_conns`, lowat setting, CPU model and netem settings. Save the raw HDR histograms next to it.

### 4.7 Experiment matrix (`bench/netem/run_matrix.sh`)

HTTP/1.1 means the 6-connection pool everywhere unless noted.

| # | Experiment | Sweep | Fixed |
|---|---|---|---|
| 1 | Concurrency | protocol × {1, 10, 100, 1000}. Sensitivity: h1 with pool 1 and unbounded at 100 and 1000. | 1 KB text, no netem |
| 2 | Payload size | protocol × {64 B, 1 KB, 16 KB, 256 KB, 1 MB} × payload kind {text, binary} | concurrency 10, no netem |
| 3 | Network conditions | protocol × RTT {10, 50, 100, 200 ms} × loss {0, 0.5, 1, 2, 5 %} | concurrency 100, 1 KB |
| 4 | Streaming TTFB | protocol × RTT × loss | `generate` at concurrency 100 with 50 updates: the first token at once, then one every 20 ms (about 50 tokens/s, like an LLM). Each task lasts about 1 s, so a 30 s run gives about 3000 TTFB samples. |
| 5 | HoL and priority | ABP × priority {on, off} × lowat {on, off}; h2; h1 — each × loss {0, 1, 5 %} | See the Exp 5 design below. RTT 50 ms, netem `rate 20mbit`, a queue of about 2 × BDP, 60 s runs. |
| 6 | Codec ablation | {ABP, h2} × {msgpack, json} × payload {64 B, 1 KB, 16 KB, 256 KB} | **text payloads only**, concurrency 10. Unary: plain bodies. Streaming (stretch): h2 uses the length-prefixed stream for both codecs; SSE + JSON is shown alongside for reference. |
| 7 | Push delivery *(stretch)* | ABP push vs `GET /events` × RTT | one event every 10 ms |
| — | TLS | all of the above with TLS off as the main setting; a representative subset with TLS on | |

**Exp 5 design.** Priority only matters while a queue exists. On an uncapped virtual link, a single 1 MB transfer finishes in milliseconds, often inside the warmup. The experiment therefore needs:

- **Continuous background load:** 2 low-priority streams that fetch 1 MB `blob`s back to back for the whole run, so the sender always has bulk data waiting.
- **A fixed-rate probe:** high-priority 1 KB `echo` tasks at 50 per second, sent on a timer rather than in a closed loop, so the probe doesn't change the load it measures. A 60 s run gives about 3000 latency samples.
- **A real bottleneck:** netem `rate 20mbit`, so the link limits throughput rather than the CPU.
- **A sane bottleneck queue (§4.8):** bulk data already queued inside netem stays in TCP order, and no sender-side scheduler can overtake it.
- **A reference row:** the probe alone, without background load, for each protocol.
- **Baselines:**
  - h1 uses its pool of 6, so bulk transfers occupy some connections and the probe uses the rest.
  - Go's HTTP/2 server shares bandwidth between streams round-robin by default (Go 1.25) and gets no priority signal from the client, so h2 is the fair-sharing baseline.
  - ABP with priority off puts everything on one level, which shows the same comparison inside ABP.

**Why Exp 6 is text-only:** binary payloads need base64 in JSON, which mixes a third effect into the ablation. Exp 2 reports the base64 cost separately through its binary payload kind.

**Inline vs body in Exp 6:** with `inline_max` = 8 KiB (§3.4), the 64 B and 1 KB payloads are inline and codec-encoded. In ABP, the 16 KB and 256 KB payloads are raw DATA bodies, and the codec only touches the small head frame. Expect ABP's codec difference to vanish above 8 KiB, and report it that way. In HTTP, the codec encodes the whole payload at every size.

- Repeat each configuration **at least 5 times**, and report the median with a 95% CI or min/max error bars.
- Budget the run time. Exp 3 alone is 3 × 4 × 5 = 60 configurations × 5 repeats × ~35 s ≈ 3 hours, so run the matrix overnight from a script.
- Expect h1 to win some high-loss cells in Exp 5. HTTP/1.1 spreads requests over 6 TCP connections, so a lost packet stalls only one of them. That's the honest TCP HoL discussion the proposal commits to (E4).

### 4.8 Network emulation (`bench/netem/`)

- **tc-netem is Linux-only, and this machine runs macOS.** Pick one of these platforms:
  - **Docker:** two containers (client and server) on a user-defined bridge network, each with `cap_add: [NET_ADMIN]`. Check on day 1 that `tc qdisc add ... netem` works inside Docker Desktop's VM.
  - **A Linux VM or lab machine** with two network namespaces joined by a veth pair. It's the most accurate option and the least noisy one.
- **Apply netem on both endpoints' egress.** One-way delay is RTT/2:
  ```
  tc qdisc replace dev eth0 root netem delay 25ms loss 0.5% limit 100000   # on both sides → 50 ms RTT
  ```
- **Set `limit` to suit the configuration.** netem's queue holds both the packets being delayed and, with `rate`, the packets waiting for the link.
  - **Delay only (Exp 3, 4):** the default of 1000 packets is too small. At high throughput with 100 ms or more of delay, the packets in flight exceed it and netem drops them, which looks like loss you didn't configure. Use a large value such as 100 000.
  - **With `rate` (Exp 5):** the queue becomes the bottleneck buffer. A huge `limit` would turn it into seconds of first-in, first-out bulk data that no sender-side scheduler can reorder. Use about 2 × BDP in packets: `ceil(2 × rate × RTT / 1500 bytes)`. At 20 Mbit/s and 50 ms RTT, that's about 170 packets. `netem.sh` computes it and the harness records it.
- **Say what "loss X%" means** in the report. This plan uses X% per direction.
- **`rate`:** required for Exp 5 (above). Elsewhere it's optional, for emulating mobile bandwidth. Without it, the link has effectively unlimited bandwidth.
- **Scripts:** `netem.sh set <rtt_ms> <loss_pct> [rate_mbit]` and `netem.sh clear`, run through `docker exec` by `run_matrix.sh`. Sanity-check each configuration with `ping` (RTT) and `iperf3`.
- **Reduce noise:** pin CPUs (`--cpuset-cpus`), close other applications and repeat runs.

### 4.9 Analysis (`analysis/plots.py`)

- Load the JSONL into pandas. `make plots` regenerates every figure for the report from `bench/results/`.
- Figures:
  - Throughput vs concurrency (log x axis)
  - p99 latency vs concurrency
  - Bytes per message vs payload size (log-log), text and binary
  - Latency CDFs at selected configurations
  - A heatmap over RTT × loss of the p99 ratio ABP / h2 and ABP / h1
  - TTFB vs RTT
  - HoL experiment bars, with the priority and lowat variants
  - Codec ablation bars

---

## 5. Testing and quality

| Level | What |
|---|---|
| Unit: codec | Round trip for every frame type and both codecs. Malformed headers: wrong version, reserved bit set, oversize length, truncation. Golden vectors from the spec, including HELLO. |
| Unit: handshake | Pipelined TASK_REQUESTs sent before HELLO+ACK decode correctly with each codec. A HELLO below the defaults is rejected. An unknown codec gets `UNSUPPORTED_CODEC`. An ERROR sent before either HELLO can be read with no codec. A HELLO whose windows are below 2 × `max_frame_size` is rejected. When the peer's HELLO arrives, the window deltas reach streams that are already open. |
| Unit: bodies | A 1 MB `echo` arrives intact, with END_STREAM on the last DATA frame. Payloads of exactly `inline_max` and one byte more take the inline and body paths. DATA without an announced body, or beyond `body_len`, is rejected. A head frame larger than `max_frame_size` is an error. |
| Unit: flow control | Sending blocks at window 0 and resumes on WINDOW_UPDATE. TASK_REQUEST never waits for credit. A window violation produces an ERROR. **Reset storm:** open 1000 streams, let the peer send bulk data, reset them all mid-transfer, then check that a fresh 10 MB transfer still completes, so no connection credit has leaked. Repeat with REFUSED_STREAM. |
| Unit: scheduler | Control frames preempt data. Levels are served in strict order. Within a level, byte shares stay within tolerance whatever the frame sizes. A lower level gets at least one quantum per `starvation_bytes`. A 64 B urgent frame waits behind at most one 16 KB frame inside the scheduler. A stream with less window than its next TASK_UPDATE is parked rather than picked, and other streams keep sending. |
| Unit: streams | Legal and illegal state transitions. RST_STREAM and CANCEL semantics. Push streams reach `OnPush`, and CANCEL stops them. Streams beyond `max_streams` are refused. |
| Fuzz | `FuzzReadFrame` and `FuzzHello`: never panic and never allocate more than `maxSize`. `FuzzConn` (stretch): random frame sequences into a server never cause a panic or deadlock. |
| Concurrency | `go test -race` everywhere. A stress test with 1000 streams and random cancels, over `net.Pipe` and over loopback TCP. `goleak` confirms the goroutine count returns to baseline. Every test has a timeout and dumps goroutines on a hang. |
| Integration | Client and server over TCP, and over TCP+TLS. End-to-end HTTP baseline tests for h1, h2 and h2c, with the `tcp_conns` check: ABP = 1, h2 = 1 at concurrency 1000, h1 ≤ pool size. On Linux with lowat on, `tcpi_notsent_bytes` stays near the low-water mark while a slow reader receives 100 MB. |
| Equivalence | For every skill and parameter set, the ABP and HTTP outputs hash to the same value. This proves the workloads are identical (F13). |
| CI | GitHub Actions runs `go vet`, `staticcheck`, `go test -race ./...` and a 30 s fuzz smoke test, and builds the Docker images. |

---

## 6. Work breakdown by owner (roles from proposal §6)

**Day-1 contract (whole team, half a day):** freeze the spec v1 frame table, the HELLO and control-frame layouts, the head + body rule and `inline_max`, the `frame` payload structs, the `skills.Skill` interface and the benchmark result JSON schema. Once these are frozen, all four people can work in parallel.

| Owner | Tasks, in order |
|---|---|
| **Ahmet: spec and codec** | 1. `spec/PROTOCOL.md` v1 (§3 above, with byte diagrams and golden hex vectors). 2. The `frame/` package: header, types, fixed-layout HELLO and control frames, read/write, payload structs. 3. The pluggable `codec/` (msgpack and json). 4. Tests and fuzzing. 5. Later, an allocation and profiling pass. |
| **Sultan: multiplexer, scheduler, flow control** | 1. Connection reader and writer loops, the stream table, the state machine and head + body handling, with a **FIFO scheduler and no flow control first**, so end-to-end traffic works early. 2. The handshake with pipelining and window deltas. 3. Flow control, including charge-on-arrival and release-on-reset, plus the reset-storm test. 4. The real scheduler (strict levels, byte DRR, starvation protection, eligibility by bytes needed, lazy chunking, one frame per `Write`) and `TCP_NOTSENT_LOWAT` with the backlog check. 5. Push streams, the TLS option and the public API. 6. Race, stress and leak tests. |
| **Evrim: skills, demo agents, HTTP baseline** | 1. The `agents/skills` package with text and binary payloads. 2. The HTTP JSON-RPC + SSE server and client for h1, h2, h2c and TLS, with the settings from §4.5 (pool of 6, `HTTP2Config` including `MaxReadFrameSize`, warm-up, the `GODEBUG` check). 3. `GET /events` and the length-prefixed stream for the ablation. 4. The ABP demo agents A and B (written against Sultan's API interface until the implementation lands). 5. Equivalence tests and the presentation demo script. |
| **Rüya: harness, netem, analysis** | 1. `abpbench` for HTTP first (the baseline is ready earlier), then ABP. 2. `countconn` (bytes and dials), HDR histograms, JSONL output, the admin endpoint for server CPU, the fixed-rate probe, and the run-failure and sample-count checks. 3. **On day 1, check that netem works on the chosen platform.** Then the docker-compose file, `netem.sh` and `run_matrix.sh`. 4. `plots.py`. 5. Running the experiments. |

### Integration milestones

- **M1:** the codec, handshake and FIFO multiplexer work, including head + body messages. Agent A gets a streamed task from agent B over ABP. The HTTP baseline serves the same skill over h1 and h2.
- **M2:** flow control, the scheduler, push streams and TLS are done. `abpbench` runs all three protocols locally and the connection-count checks pass.
- **M3:** the netem matrix runs automatically, the first full results are in, and the profiling and optimisation pass is done.
- **M4:** final runs and plots, code freeze, README.

---

## 7. Schedule

### Step 0 (Dec 4–5): find out where you actually stand

The proposal planned a working prototype by Nov 8, before the presentations started. This folder only contains the proposal, so this plan can't tell whether that prototype exists.

- **If a prototype exists:** don't restart. Audit it against the checklist below, fix the gaps, and keep its language.
- **If you're starting from scratch:** three weeks with four people is enough for the MVP below and not much more. Leave everything under "stretch" alone until the MVP experiments have run.

**Audit checklist for an existing prototype:**

- [ ] HELLO has a fixed layout, the codec is declared rather than negotiated, and pipelined requests work before HELLO+ACK.
- [ ] Control frames (ERROR, CANCEL, GOAWAY) have fixed layouts, so an ERROR sent before the handshake can be read.
- [ ] Stream and connection windows are separate, HELLO can only raise the defaults, and windows are at least 2 × `max_frame_size`.
- [ ] TASK_REQUEST is outside flow control, and payloads larger than one frame go as head + DATA body.
- [ ] Frames on reset or refused streams are credited back, and the reset-storm test passes.
- [ ] The scheduler uses strict levels and byte-based DRR, and checks the bytes the next frame needs. The writer writes one frame per `Write`. `TCP_NOTSENT_LOWAT` is set and the backlog check passes.
- [ ] h2 `MaxConcurrentStreams` and `MaxReadFrameSize` match ABP, receive buffers are under 4 MiB, the h1 pool is 6, and connections are counted.
- [ ] The harness records `tcp_conns`, server CPU (through the admin endpoint), windows, codec, `inline_max`, pool and netem settings (including `limit` and `rate`) with every run.

### MVP and stretch

| MVP (needed for the report) | Stretch (only after the MVP experiments have run) |
|---|---|
| Codec with both encodings, HELLO, pipelining | GOAWAY |
| Multiplexer, head + body messages, CANCEL/RST_STREAM | Push benchmark (Exp 7) |
| Flow control with reset accounting | Open-loop latency mode |
| Scheduler with lowat | TLS-on beyond one data point |
| Push streams (demo level) | Streaming codec ablation |
| `echo`, `generate`, `blob`, `progress`; demo agents | h1 pool sensitivity beyond Exp 1 |
| h1 (pool 6) and h2/h2c baselines with the §4.5 settings | `FuzzConn`, buffer pooling |
| Harness with all E1 metrics, connection checks, the admin endpoint and the Exp 5 probe | |
| netem automation | |
| Exp 1, 2, 3, 4, 5, and Exp 6 for unary calls | |

### Calendar for a fresh start

| Dates | Milestone |
|---|---|
| Dec 4–5 | Step 0. Day-1 contract. Repo, CI skeleton and Makefile. **Confirm netem works.** |
| Dec 6–9 | **M1:** codec, HELLO, FIFO multiplexer, head + body, skills, HTTP baseline, harness skeleton |
| Dec 10–12 | **M2:** flow control and reset accounting, scheduler and lowat, push streams, TLS flag. The harness covers all three protocols. |
| Dec 13 | **Feature freeze.** Run a reduced matrix (Exp 1, 2, 5, and Exp 3 at RTT {10, 50, 200} × loss {0, 1, 5}) to catch harness and netem problems early. |
| Dec 14–18 | **M3:** full matrix overnight, fixes, unary codec ablation |
| Dec 19–20 | **M4:** reruns after fixes, final plots, code freeze. This matches the proposal's Dec 20 end of experiments. |
| Dec 21–25 | Report writing (not covered by this plan) |

**If a prototype exists:** spend Dec 4–6 on the audit and a fix list and Dec 7–12 on the fixes, then follow the same calendar from Dec 13.

---

## 8. Risks

| Risk | Mitigation |
|---|---|
| Deadlocks in the multiplexer or flow control | The reader never blocks on a stream. Control frames and TASK_REQUEST bypass credit. Credit is released on reset. Use `-race`, the reset-storm and stress tests, test timeouts and goroutine dumps. |
| Buffers below the scheduler hide the priority effect | One frame per `Write`, a one-frame `bufio` buffer, `TCP_NOTSENT_LOWAT` with a measured backlog, and a netem queue of about 2 × BDP. Exp 5 runs with lowat on and off to show it. |
| Exp 5 shows nothing because no queue ever builds | Continuous background load, netem `rate`, and a probe at a fixed rate |
| Baselines quietly use extra connections | `HTTP2Config.MaxConcurrentStreams`, a warm-up request, the h1 pool of 6, and dial counting that fails bad runs |
| The benchmark measures itself (the client is the bottleneck at 1000 × 1 MB) | Record client CPU. Run the client and server in separate containers or cores, and check that the client isn't pinned at 100%. |
| Noise on a laptop or VM | Pin CPUs, repeat runs at least 5 times and report variance |
| netem artifacts | Set `limit` on the netem queue. Validate each configuration with ping and iperf3. |
| An unfair baseline weakens the conclusions | Same skills code. Matching windows and stream limits. Documented h1 pool. The codec ablation. Compression off. |
| TCP HoL makes ABP lose some cells under loss | Expected and in scope (E4). Report it as a finding rather than hiding it. |
| Scope too large for three weeks | Step 0, the MVP/stretch split, and a feature freeze on Dec 13 |
