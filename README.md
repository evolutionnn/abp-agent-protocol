# ABP: Agent Binary Protocol

A proposal for a multiplexed binary protocol over TCP, designed for agent-to-agent communication and concurrent long-running tasks.

> **Project:** CSE 476  
> **Layer:** Application layer over TCP  
> **Status:** Implementation complete for v1; experiments 1–5 done. See [Implementation status](#implementation-status) and [Results](#results).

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

Task payloads are encoded with MessagePack (as arrays, so field names never go on the wire), or with JSON for comparison. The full wire format is in [spec/PROTOCOL.md](spec/PROTOCOL.md).

## Design goals

- **Multiplexing:** Interleave independent task streams on one connection.
- **Agent-oriented messages:** Support capability discovery, task requests and updates, data, cancellation, errors, and connection control.
- **Streaming and server push:** Send partial task results and updates in either direction.
- **Flow control and priority:** Use per-stream credit windows and bounded data frames (for example, 16 KiB) so control frames can be scheduled between data frames.
- **Compact framing:** Reduce framing and encoding overhead compared with text headers and JSON.

Frame types: `HELLO`, `CAPABILITIES`, `TASK_REQUEST`, `TASK_UPDATE`, `DATA`, `CANCEL`, `RST_STREAM`, `PING`, `WINDOW_UPDATE`, `ERROR`, and optionally `GOAWAY`.

> Multiplexing over one TCP connection does **not** eliminate TCP-level head-of-line blocking under packet loss. This limitation is measured in experiments 3–5; see [Results](#results).

## Implementation status

The reference implementation is in Go (1.24 or newer). The plan is [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md); team decisions are in [docs/KARARLAR.md](docs/KARARLAR.md); a step-by-step progress log (Turkish) is in [docs/ILERLEME.md](docs/ILERLEME.md).

| Part | Package | Status |
| --- | --- | --- |
| Protocol specification with golden vectors | [`spec/PROTOCOL.md`](spec/PROTOCOL.md) | Done for v1, including flow control, the scheduler and push streams |
| Frame codec: header, HELLO, control frames | [`frame/`](frame/) | Done, with golden-vector and fuzz tests |
| Payload codecs: MessagePack and JSON | [`codec/`](codec/) | Done |
| Shared skills: `echo`, `blob`, `generate`, `progress` | [`agents/skills/`](agents/skills/) | Done |
| HTTP/1.1, HTTP/2 and h2c baseline (JSON-RPC 2.0 + SSE) | [`baseline/`](baseline/) | Done; codec-ablation endpoints (experiment 6) not implemented |
| Connection runtime: handshake with pipelining, task streams, head + body, CANCEL/RST_STREAM, PING, TLS | [`abp/`](abp/) | Done (M1) |
| Flow control, priority scheduler, `TCP_NOTSENT_LOWAT`, push streams | [`abp/`](abp/) | Done (M2) |
| Server-initiated tasks, GOAWAY | `abp/` | Not implemented (stretch) |
| Demo agents A and B (all four demo steps) | [`agents/cmd/`](agents/cmd/) | Done |
| Network emulation: Docker image, compose file, `netem.sh`, `link.sh` | [`bench/netem/`](bench/netem/) | Done |
| Benchmark harness `abpbench`: throughput, latency and TTFB percentiles, bytes per task, TCP connections, CPU, JSONL output | [`bench/`](bench/) | Done for the unary, bulk, stream and hol (experiment 5) workloads on all protocols; the push workload (experiment 7) is not implemented |
| Experiment matrix (`run_matrix.sh`) and plots (`analysis/plots.py`) | [`bench/netem/`](bench/netem/), [`analysis/`](analysis/) | Done; experiments 1–5 run in full (633 runs, 0 failed) |

## Repository layout

```
spec/PROTOCOL.md        the written protocol specification
frame/                  11-byte header, HELLO, control frames, payload structs
codec/                  MessagePack and JSON payload encoding
abp/                    connection runtime: Dial, Server, Call, handlers
agents/skills/          protocol-agnostic skills shared by ABP and HTTP
agents/abpskills/       serves and calls those skills over ABP
agents/llm/             the chat skill: a real language model via Ollama (demo only)
agents/cmd/agent-a/     ABP client agent: the live demo
agents/cmd/agent-b/     ABP server agent
baseline/               HTTP baseline: httpconf, jsonrpc, httpserver, httpclient
baseline/cmd/http-agent-b/   runnable HTTP baseline server
internal/tlsutil/       the self-signed certificate shared by all protocols
internal/countconn/     counts bytes and connections beneath TLS
bench/cmd/abpbench/     the benchmark command: server, client, local
bench/harness/          the benchmark server, closed-loop client and result schema
bench/netem/            Docker containers and tc-netem scripts for the network experiments
analysis/               plots.py: figures and summary.csv from the results
docs/                   decisions, progress log, learning guide (Turkish)
```

## Getting started

Requirements: Go 1.24 or newer. Docker is only needed for the network-emulation experiments.

```sh
go test ./...            # unit and integration tests
go test -race ./...      # the same with the race detector (needs cgo)
go vet ./...
```

Run the ABP demo: agent B serves the skills; agent A connects, discovers them, runs a low-priority 1 MiB blob and a high-priority token stream at the same time on one connection, receives a push it never asked for, and cancels a long task:

```sh
go run ./agents/cmd/agent-b -addr 127.0.0.1:7000
go run ./agents/cmd/agent-a -addr 127.0.0.1:7000     # in a second terminal
```

`agent-b -tls -cert-out cert.pem` serves over TLS; `agent-a -tls-cert cert.pem` connects to it. `-codec json` switches either side to JSON. For experiment 5, `agent-b -no-priority` puts every stream on one level and `agent-b -lowat -1` turns `TCP_NOTSENT_LOWAT` off.

### Demo with two real language models

With `-llm`, two small language models talk to each other. Agent A's model runs next to agent A; agent B's model sits behind agent B's `chat` skill, so every reply of agent B streams over ABP, one `TASK_UPDATE` per chunk the model generates. A 1 MiB low-priority blob runs on the same connection during agent B's first reply, and agent A interrupts agent B's last reply with `CANCEL`, which stops agent B's model. The models run in [Ollama](https://ollama.com); model output changes from run to run, so `chat` is never benchmarked.

```sh
brew install ollama && ollama serve          # or the installer from ollama.com
ollama pull llama3.2:1b && ollama pull qwen2.5:1.5b
go run ./agents/cmd/agent-b -addr 127.0.0.1:7000 -llm qwen2.5:1.5b
go run ./agents/cmd/agent-a -addr 127.0.0.1:7000 -llm llama3.2:1b   # in a second terminal
```

`agent-a` takes `-topic`, `-turns` (default 3), `-interrupt` (chunks before the `CANCEL`, 0 = never) and `-blob` (0 = no background transfer). `-lang tr` on both sides asks for Turkish; models of this size write poor Turkish, so use a larger one such as `qwen2.5:3b` for that. Both agents load their model before they start, so the first reply does not wait several seconds for it.

On localhost the blob finishes in milliseconds, so priority is invisible. To show it, run the agents in the netem containers (bench/netem) with a 20 Mbit/s bottleneck; Ollama stays on the host, where it can use the GPU, and the containers reach it at `host.docker.internal`:

```sh
sh bench/netem/link.sh set 50 0 20
docker compose -f bench/netem/docker-compose.yml exec -d server agent-b -addr :7000 -llm qwen2.5:1.5b -ollama http://host.docker.internal:11434
docker compose -f bench/netem/docker-compose.yml exec client agent-a -addr server:7000 -llm llama3.2:1b -ollama http://host.docker.internal:11434
```

Ollama listens only on 127.0.0.1 by default; if the containers cannot reach it, start it with `OLLAMA_HOST=0.0.0.0 ollama serve`.

### Demo logs

Both agents append to two files in `logs/` (git-ignored; `-log-dir` changes the directory, `-log-dir ""` turns logging off):

| File | Written by | Holds |
|---|---|---|
| `logs/abp-trace.log` | agent-a and agent-b | What ABP did: one line per frame each side sent (`->`) or received (`<-`), with its type, stream, length and decoded payload (skill and priority of a `TASK_REQUEST`, the token in a `TASK_UPDATE`, the reason of a `CANCEL`), plus each agent's own events. Lines are tagged with the agent, so both sides of the connection read as one timeline. |
| `logs/conversation.md` | agent-a, with `-llm` | What the two models said, turn by turn, each reply of agent B with its ABP stream, frame count and time to first token. |

```sh
grep -v ' DATA \| WINDOW_UPDATE ' logs/abp-trace.log   # the trace without the blob's body frames
grep 'stream=7 ' logs/abp-trace.log                     # one task from request to CANCEL
```

In Docker, point both agents at the shared mount, e.g. `-log-dir /results/demo`, so they write to `bench/results/demo` on the host. The trace hook (`abp.Config.Trace`) decodes every frame; the benchmarks leave it off.

Run the HTTP baseline server and call it:

```sh
go run ./baseline/cmd/http-agent-b -proto h1 -addr 127.0.0.1:9000
curl -N -H "Accept: text/event-stream" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tasks/generate","params":{"tokens":5,"token_delay_ms":100}}' \
  http://127.0.0.1:9000/rpc
```

`-proto h2` serves HTTP/2 over TLS with a self-signed certificate (`-cert-out cert.pem` writes it for clients); `-proto h2c` serves cleartext HTTP/2.

Benchmark a protocol: one JSON line per run with throughput, latency and TTFB percentiles, bytes per task, TCP connections and CPU use (flags and schema in [bench/README.md](bench/README.md)):

```sh
go run ./bench/cmd/abpbench server -proto abp -addr :9000 -admin :9100
go run ./bench/cmd/abpbench client -proto abp -addr 127.0.0.1:9000 -admin 127.0.0.1:9100 \
  -workload unary -concurrency 100 -payload 1024 -duration 30s -out results.jsonl
go run ./bench/cmd/abpbench local -proto h2c -workload stream -duration 5s   # both in one process, for a quick check
```

Emulate a slow, lossy network between two containers (needs Docker; details in [bench/netem/README.md](bench/netem/README.md)):

```sh
docker compose -f bench/netem/docker-compose.yml up -d --build
sh bench/netem/link.sh set 50 1      # 50 ms RTT, 1 % loss per direction
sh bench/netem/link.sh check
```

Run the experiment matrix overnight and plot it (details in [bench/netem/README.md](bench/netem/README.md#the-experiment-matrix-run_matrixsh)):

```sh
DRY_RUN=1 sh bench/netem/run_matrix.sh          # what it would run, and how long
QUICK=1 sh bench/netem/run_matrix.sh            # the reduced matrix
pip install -r analysis/requirements.txt
python analysis/plots.py bench/results/<run>
```

Fuzz the frame decoder (each target for 30 seconds):

```sh
go test ./frame -run '^$' -fuzz '^FuzzReadFrame$' -fuzztime 30s
go test ./frame -run '^$' -fuzz '^FuzzHello$' -fuzztime 30s
```

## Evaluation

ABP is compared with HTTP/1.1 (pool of 6 connections, as in browsers) and cleartext HTTP/2 (h2c), both carrying JSON-RPC. All servers are written in Go and serve the same skills. Measurements include throughput, p50/p95/p99 latency, time to first token (TTFB) and bytes per task.

| Experiment | What varies | Runs |
| --- | --- | ---: |
| 1. Concurrency | 1–1,000 concurrent tasks, 1 KiB text | 48 |
| 2. Message size | 64 B–1 MiB, text and binary | 90 |
| 3. Network conditions | 10–200 ms RTT × 0–5% loss, 100 concurrent tasks | 180 |
| 4. Streaming TTFB | the same grid, 50 tokens 20 ms apart, 100 concurrent streams | 180 |
| 5. Urgent messages | small urgent requests during bulk transfers, 50 ms RTT, 20 Mbit/s | 135 |

## Results

Each value is the median of 3 repeats at commit `c58e94e`, without TLS. Loss is per direction. The experiments ran on different machines, so compare protocols within one table, not numbers across tables.

**Concurrency** (experiment 1, 100 concurrent tasks, no emulated delay)

| | ABP | HTTP/1.1 | HTTP/2 |
| --- | ---: | ---: | ---: |
| Tasks per second | 90,764 | 36,071 | 25,822 |
| p99 latency | 3.7 ms | 5.4 ms | 8.4 ms |

**Bytes on the wire per task** (experiment 2, request plus response)

| Payload each way | ABP | HTTP/1.1 | HTTP/2 |
| --- | ---: | ---: | ---: |
| 64 B text | 177 B | 548 B | 335 B |
| 1 KiB binary | 2,099 B | 3,155 B | 2,948 B |
| 1 MiB text | 2.10 MB | 2.10 MB | 2.10 MB |
| 1 MiB binary | 2.10 MB | 2.80 MB | 2.80 MB |

**Request latency under delay and loss** (experiment 3, p50, 50 ms RTT)

| Loss | ABP | HTTP/1.1 | HTTP/2 |
| --- | ---: | ---: | ---: |
| 0% | 51 ms | 870 ms | 51 ms |
| 1% | 303 ms | 931 ms | 299 ms |
| 5% | 745 ms | 1,287 ms | 809 ms |

**Time to first token** (experiment 4, 100 ms RTT)

| | ABP | HTTP/1.1 | HTTP/2 |
| --- | ---: | ---: | ---: |
| 0% loss, p50 | 0.10 s | 17.0 s | 0.10 s |
| 5% loss, p50 | 0.32 s | 18.4 s | 2.14 s |
| 5% loss, p99 | 1.15 s | 19.3 s | 5.15 s |

**Urgent message latency during 8 bulk transfers** (experiment 5, p50)

| Loss | ABP | HTTP/1.1 | HTTP/2 |
| --- | ---: | ---: | ---: |
| 0% | 0.22 s | 4.74 s | 0.78 s |
| 1% | 0.24 s | 6.25 s | 2.13 s |
| 5% | 0.67 s | 24.2 s | 5.35 s |

What the results show:

- ABP helps most with small messages, binary payloads, urgent messages during bulk transfers, and token streams on lossy networks.
- For plain request-response traffic over a slow network, ABP and HTTP/2 perform about the same. For large text payloads, the byte savings disappear.
- Packet loss slows every ABP stream, because they share one TCP connection.

Limitations:

- HTTP/1.1 is limited by its 6 connections in many of these tests. With an unlimited pool and 1,000 concurrent tasks it reached 84,838 tasks/s against 80,925 for ABP, with a higher p99 (68 ms against 23 ms).
- HTTP/1.1 can win when a connection is free: with 2 bulk transfers and 1% loss, its urgent messages took 56 ms (p50) against 223 ms for ABP.
- Results at high loss vary between repeats, and 3 repeats is a small sample.
- Experiments 6 (codec ablation) and 7 (server push) were not run, so the gain from MessagePack is not separated from the gain from framing.

## Team

- Ahmet Emre Kurt — protocol specification and frame codec
- Sultan Azize Kuru — multiplexer, scheduler, and flow control
- Evrim Doğa Solmaz — HTTP baseline and demo agents
- Rüya Koçak — benchmark harness, network emulation, and analysis

## License

This project is licensed under the [MIT License](LICENSE).
