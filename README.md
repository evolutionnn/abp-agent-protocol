# ABP: Agent Binary Protocol

A proposal for a multiplexed binary protocol over TCP, designed for agent-to-agent communication and concurrent long-running tasks.

> **Project:** CSE 476  
> **Layer:** Application layer over TCP  
> **Status:** Implementation in progress (milestones M1 and M2 done; experiments next). See [Implementation status](#implementation-status).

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

> Multiplexing over one TCP connection does **not** eliminate TCP-level head-of-line blocking under packet loss. This limitation will be measured and discussed in the evaluation.

## Implementation status

The reference implementation is in Go (1.24 or newer). The plan is [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md); team decisions are in [docs/KARARLAR.md](docs/KARARLAR.md); a step-by-step progress log (Turkish) is in [docs/ILERLEME.md](docs/ILERLEME.md).

| Part | Package | Status |
| --- | --- | --- |
| Protocol specification with golden vectors | [`spec/PROTOCOL.md`](spec/PROTOCOL.md) | Done for v1, including flow control, the scheduler and push streams |
| Frame codec: header, HELLO, control frames | [`frame/`](frame/) | Done, with golden-vector and fuzz tests |
| Payload codecs: MessagePack and JSON | [`codec/`](codec/) | Done |
| Shared skills: `echo`, `blob`, `generate`, `progress` | [`agents/skills/`](agents/skills/) | Done |
| HTTP/1.1, HTTP/2 and h2c baseline (JSON-RPC 2.0 + SSE) | [`baseline/`](baseline/) | Done; codec-ablation endpoints pending |
| Connection runtime: handshake with pipelining, task streams, head + body, CANCEL/RST_STREAM, PING, TLS | [`abp/`](abp/) | Done (M1) |
| Flow control, priority scheduler, `TCP_NOTSENT_LOWAT`, push streams | [`abp/`](abp/) | Done (M2) |
| Server-initiated tasks, GOAWAY | `abp/` | Not implemented (stretch) |
| Demo agents A and B (all four demo steps) | [`agents/cmd/`](agents/cmd/) | Done |
| Network emulation: Docker image, compose file, `netem.sh`, `link.sh` | [`bench/netem/`](bench/netem/) | Done |
| Benchmark harness `abpbench`: throughput, latency and TTFB percentiles, bytes per task, TCP connections, CPU, JSONL output | [`bench/`](bench/) | Done for the unary, bulk, stream and hol (experiment 5) workloads on all protocols; the push workload (experiment 7) is still to add |
| Experiment matrix (`run_matrix.sh`) and plots (`analysis/plots.py`) | [`bench/netem/`](bench/netem/), [`analysis/`](analysis/) | Done; the full runs are next |

## Repository layout

```
spec/PROTOCOL.md        the written protocol specification
frame/                  11-byte header, HELLO, control frames, payload structs
codec/                  MessagePack and JSON payload encoding
abp/                    connection runtime: Dial, Server, Call, handlers
agents/skills/          protocol-agnostic skills shared by ABP and HTTP
agents/abpskills/       serves and calls those skills over ABP
agents/llm/             the chat skill: a real language model via Ollama (demo only)
agents/agentb/          agent B's server, shared by agent-b and demo-web
agents/chatdemo/        the two-model conversation, reported as events
agents/demolog/         the demo's log files
agents/cmd/agent-a/     ABP client agent: the live demo
agents/cmd/agent-b/     ABP server agent
agents/cmd/demo-web/    web UI for the live demo (starts agent B itself)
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

With `-llm`, agent A works on a task (default: find out why an app is slow on mobile data) by talking with agent B, each with a small language model. Agent A's model runs next to agent A; agent B's model sits behind agent B's `chat` skill, so every reply of agent B streams over ABP, one `TASK_UPDATE` per chunk the model generates. The models run in [Ollama](https://ollama.com); model output changes from run to run, so `chat` is never benchmarked.

Agent A decides two things itself, with its own model:

- **Whether and when to ask for agent B's connection log** (`client-network.log`, agent B's `file` skill). The log comes on its own stream at priority 7 while the chat goes on at priority 0; once it has arrived, agent A reads its last lines and talks about them.
- **When its task is done:** after agent A has read the log and agent B has answered about it, agent A judges each of agent B's replies; when one gives a concrete fix, agent A writes a closing note and ends the conversation.

A safety limit, 6 rounds or 3 minutes, ends the conversation if agent A does not. Agent A also cancels the first reply of agent B that runs past 40 chunks, which stops agent B's model (`CANCEL`).

Models this small cannot use native tool calling: they print the tool's schema or never call it. So each decision is one narrow question, with only the actions that make sense at that point, and Ollama constrains the answer to a JSON schema. `qwen2.5:1.5b` makes these decisions well; `llama3.2:1b` does not (it judges every reply to be a fix), so agent A should run `qwen2.5:1.5b`.

```sh
brew install ollama && ollama serve          # or the installer from ollama.com
ollama pull llama3.2:1b && ollama pull qwen2.5:1.5b
go run ./agents/cmd/agent-b -addr 127.0.0.1:7000 -llm llama3.2:1b
go run ./agents/cmd/agent-a -addr 127.0.0.1:7000 -llm qwen2.5:1.5b   # in a second terminal
```

`agent-a` takes `-task`, `-max-rounds` (the safety limit, default 6), `-interrupt` (chunks before the `CANCEL`, 0 = never) and `-file` (the log's size, 0 = no file to ask for). Both agents load their model before they start, so the first reply does not wait several seconds for it. On macOS, port 7000 is also AirPlay's: start agent B first, or use another port.

On localhost the log arrives in milliseconds, so priority is invisible. To show it, run the agents in the netem containers (bench/netem) with a 20 Mbit/s bottleneck; Ollama stays on the host, where it can use the GPU, and the containers reach it at `host.docker.internal`:

```sh
sh bench/netem/link.sh set 50 0 20
docker compose -f bench/netem/docker-compose.yml exec -d server agent-b -addr :7000 -llm llama3.2:1b -ollama http://host.docker.internal:11434
docker compose -f bench/netem/docker-compose.yml exec client agent-a -addr server:7000 -llm qwen2.5:1.5b -ollama http://host.docker.internal:11434
```

Ollama listens only on 127.0.0.1 by default; if the containers cannot reach it, start it with `OLLAMA_HOST=0.0.0.0 ollama serve`.

### Web UI for the demo

`demo-web` runs the same agent from the browser. It is agent A; for each session it starts agent B as a separate process (the same binary, `demo-web agent-b`) on a free port, so the chat still crosses a real TCP connection between two processes.

```sh
ollama serve                                  # in its own terminal, if it is not running
go run ./agents/cmd/demo-web                  # then open http://127.0.0.1:8080
```

- **Setup:** pick each agent's model from those in Ollama (agent A defaults to `qwen2.5:1.5b`, agent B to `llama3.2:1b`), agent B's system prompt, agent A's task, the safety limit in rounds, the `CANCEL` threshold, and the size of the log agent A can ask for (off, 1 MiB or 4 MiB). Sessions always use MessagePack and English.
- **Conversation:** the chat as it streams, with the handshake, each request (`TASK_REQUEST` with its stream and priority), each reply's time to first token, and agent A's decisions: the question, the options it had, its choice and its reason. The log's transfer and the lines agent A reads from it show in the chat too. Beside it, every frame on the wire, counters by type and direction, and both processes' logs.
- **Report:** at the end, how the conversation ended (agent A or the safety limit), the session's numbers (frames, bytes, streams, time to first token, `CANCEL` round trip), what agent A decided and what each protocol feature did, a timeline of every frame per stream, and per-turn and per-type tables. The transcript and the frame log can be downloaded.

The sessions are also appended to `logs/` as below. One session runs at a time; Stop ends it and its agent B.

### Demo logs

Both agents append to two files in `logs/` (git-ignored; `-log-dir` changes the directory, `-log-dir ""` turns logging off):

| File | Written by | Holds |
|---|---|---|
| `logs/abp-trace.log` | agent-a and agent-b | What ABP did: one line per frame each side sent (`->`) or received (`<-`), with its type, stream, length and decoded payload (skill and priority of a `TASK_REQUEST`, the token in a `TASK_UPDATE`, the reason of a `CANCEL`), plus each agent's own events. Lines are tagged with the agent, so both sides of the connection read as one timeline. |
| `logs/conversation.md` | agent-a, with `-llm` | What the two models said, turn by turn, each reply of agent B with its ABP stream, frame count and time to first token. |

```sh
grep -v ' DATA \| WINDOW_UPDATE ' logs/abp-trace.log   # the trace without the bulk body frames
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
