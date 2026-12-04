# ABP: Agent Binary Protocol

A proposal for a multiplexed binary protocol over TCP, designed for agent-to-agent communication and concurrent long-running tasks.

> **Project:** CSE 476  
> **Layer:** Application layer over TCP  
> **Status:** Project proposal / implementation in progress

## Motivation

Agent systems often communicate through HTTP-based APIs and JSON. These general-purpose approaches can add per-message encoding overhead and do not provide protocol-level concepts for agent tasks, priorities, or streamed task updates. ABP explores a compact, persistent connection protocol with multiplexed task streams, flow control, and full-duplex updates.

ABP runs over one persistent TCP connection. Its fixed 11-byte frame header is followed by a payload:

| Field | Size |
| --- | ---: |
| Version | 1 byte |
| Type | 1 byte |
| Flags | 1 byte |
| Stream ID | 4 bytes |
| Payload length | 4 bytes |

Payloads are planned to use a compact encoding such as varints or MessagePack.

## Design goals

- **Multiplexing:** Interleave independent task streams on one connection.
- **Agent-oriented messages:** Support capability discovery, task requests and updates, data, cancellation, errors, and connection control.
- **Streaming and server push:** Send partial task results and updates in either direction.
- **Flow control and priority:** Use per-stream credit windows and bounded data frames (for example, 16 KiB) so control frames can be scheduled between data frames.
- **Compact framing:** Reduce framing and encoding overhead compared with text headers and JSON.

Planned frame types include `HELLO`, `CAPABILITIES`, `TASK_REQUEST`, `TASK_UPDATE`, `DATA`, `CANCEL`/`RST_STREAM`, `PING`, `WINDOW_UPDATE`, and `ERROR`.

> Multiplexing over one TCP connection does **not** eliminate TCP-level head-of-line blocking under packet loss. This limitation will be measured and discussed in the evaluation.

## Planned deliverables

- ABP reference library (Python `asyncio` or Go): frame codec, stream multiplexer, scheduler, flow control, and client/server API.
- Two demo agents exchanging a task request and streamed partial responses.
- Equivalent HTTP/1.1 and HTTP/2 + JSON baselines using the same workloads.
- Benchmark harness, automated measurements, plots, unit tests, and a written protocol specification.

## Evaluation plan

Compare ABP with HTTP/1.1 and HTTP/2 using the same language, workloads, and TLS configuration. Measurements include:

- Throughput: messages/s and MB/s.
- Latency: p50/p95/p99 request-response latency and streamed-update time-to-first-byte.
- Overhead: bytes per message.

Planned variables include 1–1,000 concurrent tasks, payloads from 64 B to 1 MB, and emulated network conditions using Linux `tc-netem` (10–200 ms RTT and 0–5% packet loss).

## Team

- Ahmet Emre Kurt — protocol specification and frame codec
- Sultan Azize Kuru — multiplexer, scheduler, and flow control
- Evrim Doğa Solmaz — HTTP baseline and demo agents
- Rüya Koçak — benchmark harness, network emulation, and analysis

## License

This project is licensed under the [MIT License](LICENSE).
