# abpbench: the benchmark harness

`abpbench` runs the same workload over ABP, HTTP/1.1 and HTTP/2 and records throughput, latency, time to first byte, bytes per task, TCP connections and CPU use as **one JSON line per run**. Plan: [IMPLEMENTATION_PLAN.md §4.6](../IMPLEMENTATION_PLAN.md).

| Path | What it is |
|---|---|
| [`cmd/abpbench/`](cmd/abpbench/) | The command: `server`, `client`, `local` |
| [`harness/`](harness/) | The server, the closed-loop client, the result schema |
| [`../internal/countconn/`](../internal/countconn/) | Counts bytes and connections on the raw TCP connection, beneath TLS |
| [`netem/`](netem/) | Docker containers and tc-netem scripts; the image includes `abpbench` |

## Use

Server and client in separate processes (in the experiments: separate containers):

```sh
abpbench server -proto h2c -addr :9000 -admin :9100
abpbench client -proto h2c -addr server:9000 -admin server:9100 \
    -workload unary -concurrency 100 -payload 1024 \
    -duration 30s -warmup 5s -out results/exp1.jsonl -tag rtt=0,loss=0
```

Quick local check with both in one process (they share the CPU, so never report these numbers):

```sh
go run ./bench/cmd/abpbench local -proto abp -workload stream -concurrency 10 -duration 5s
```

Across the emulated network (see [netem/README.md](netem/README.md)):

```sh
docker compose -f bench/netem/docker-compose.yml up -d --build
sh bench/netem/link.sh set 50 1
docker compose -f bench/netem/docker-compose.yml exec -d server abpbench server -proto abp -addr :9000 -admin :9100
docker compose -f bench/netem/docker-compose.yml exec client abpbench client -proto abp -addr server:9000 -admin server:9100 \
    -workload unary -concurrency 100 -out /tmp/exp3.jsonl -tag rtt=50,loss=1
```

`client` exits with status 1 if the run failed a check, so a script can retry or stop.

### Flags

| Flag | Default | Meaning |
|---|---|---|
| `-proto` | `abp` | `abp`, `h1`, `h2` (always TLS) or `h2c` (never TLS) |
| `-workload` | `unary` | `unary`: `echo` with `-payload` bytes each way. `bulk`: `blob` returns `-payload` bytes. `stream`: `generate` sends `-updates` tokens, the first at once, then one every `-token-delay`. `hol`: experiment 5, see below. |
| `-probe-rate`, `-bulk-streams`, `-bulk-size` | 50, 2, 1 MiB | Shape of the `hol` workload |
| `-no-priority`, `-lowat` (server, and `local`) | off, 0 | ABP only: put every stream on one priority level; set `TCP_NOTSENT_LOWAT` in bytes (0 = default 32 KiB, -1 = off). Recorded in `settings.server_priority` and `settings.server_not_sent_lowat`. |
| `-concurrency` | 10 | Closed-loop workers; each keeps one task outstanding |
| `-payload`, `-payload-kind` | 1024, `text` | Payload size and kind (`text` or `binary`; binary is base64 in JSON) |
| `-updates`, `-token-delay` | 50, 20ms | Shape of the stream workload |
| `-duration`, `-warmup` | 30s, 5s | Measurement window and the unmeasured warmup before it |
| `-codec` | msgpack for ABP, json for HTTP | HTTP supports only json until the codec-ablation endpoints exist |
| `-h1-pool` | 0 (= 6) | HTTP/1.1 pool; -1 is unbounded |
| `-tls`, `-tls-cert` | off | TLS; the client trusts the PEM the server wrote with `-cert-out`. In Docker, give the server `-cert-hosts server` so the certificate matches the name the client dials. |
| `-admin` | | The server's admin address; adds the server's CPU and byte counts to the result |
| `-out` | stdout | Append the result to this JSONL file; the raw histograms go to `<name>.hist.jsonl` |
| `-tag` | | Labels stored with the result, e.g. `rtt=50,loss=1,rate=20` |
| `-commit` | from the build, or `$ABP_COMMIT` | Git commit to record. Docker builds have no `.git`, so pass it there. |

## What a run measures

1. **Cold start** (`connect_us`): TCP + TLS + the protocol's handshake + one small `echo`, timed once.
2. **Warmup**: the workers run but nothing is measured.
3. **Window**: tasks that *finish* inside the window are counted. Latency is from the task's start to its final update; TTFB (stream only) to its first update. Both go into HDR histograms (1 µs to 10 min, 3 significant digits).
4. **Drain**: no new tasks start; tasks in flight may finish for up to 30 s, then they are cancelled and the run gets a warning.

Wire bytes are counted from the end of the cold start until the drain finishes and divided by every task that finished in that span, not just the window. Counting only inside the window would mix in parts of the tasks in flight at its edges: with 1 MB tasks and a short window, that error was 5 %.

On Windows, `time.Now` only advances every 0.5 ms, so the harness times tasks with `QueryPerformanceCounter` there; Linux uses Go's monotonic clock. The clock is recorded in `env.clock`.

### The `hol` workload (experiment 5)

Priority only matters while a queue exists (plan §4.7), so `hol` keeps one busy:

- **Background:** `-bulk-streams` workers fetch `-bulk-size` binary blobs back to back at priority 7 for the whole run. They are reported as `metrics.background`, not as tasks.
- **Probes:** a `-payload`-byte `echo` at priority 0, sent on a timer `-probe-rate` times per second whatever the load, each in its own goroutine (open loop). The probes are the measured tasks: `metrics.tasks` and `metrics.latency_us`.
- **Latency counts from when a probe was due**, not from when it actually left, and a probe is measured if it was due inside the window. A stalled probe therefore cannot hide the ones behind it (no coordinated omission).
- HTTP has no priority signal; the same workload measures h2's fair sharing and h1's pool.
- Run it across a real bottleneck: `link.sh set 50 0 20` (20 Mbit/s, queue of about 2 × BDP). On an uncapped link the transfers finish too fast to build a queue.

```sh
abpbench server -proto abp -addr :9001 -admin :9101               # priority on, lowat 32 KiB
abpbench server -proto abp -addr :9002 -admin :9102 -no-priority
abpbench server -proto abp -addr :9003 -admin :9103 -lowat -1
abpbench client -proto abp -addr server:9001 -admin server:9101 -workload hol -duration 60s -out exp5.jsonl -tag variant=prio-on
```

### Checks

| Check | Result |
|---|---|
| No task finished in the window | failure |
| Any task failed or returned the wrong amount of data | failure |
| ABP, h2 or h2c used more than 1 TCP connection; h1 more than its pool | failure |
| Fewer than 1000 latency samples (too few for a p99) | warning |
| Tasks still running 30 s after the window closed | warning |

## Result schema (`abpbench/v1`)

One JSON object per line. Times are in microseconds unless the name says otherwise; MB is 10⁶ bytes.

```json
{
  "schema": "abpbench/v1",
  "run_id": "20261205T084617Z-74bee5a3",
  "time": "2026-12-05T08:46:17.75Z",
  "ok": true, "failures": [], "warnings": [],
  "params": {"proto": "abp", "workload": "stream", "concurrency": 100, "payload": 0,
             "updates": 50, "token_delay_ms": 20, "duration_s": 10, "warmup_s": 2,
             "tls": false, "codec": "msgpack", "addr": "server:9000"},
  "tags": {"loss": "0", "rtt": "50"},
  "settings": {"proto": "abp", "max_frame_size": 16384, "stream_window": 1048576,
               "conn_window": 3145728, "max_streams": 1024, "scheduler": "priority",
               "flow_control": true, "server_priority": true, "server_not_sent_lowat": 32768, "...": "..."},
  "metrics": {
    "window_s": 10, "tasks": 1000, "errors": 0, "tasks_per_s": 100,
    "payload_bytes": 307000, "payload_mb_per_s": 0.0307,
    "latency_us": {"count": 1000, "min": 1064960, "mean": 1076708, "p50": 1072127,
                   "p95": 1125375, "p99": 1125375, "p999": 1125375, "max": 1125375},
    "ttfb_us": {"count": 1000, "p50": 50527, "p99": 101055, "...": "..."},
    "wire": {"bytes_out": 39600, "bytes_in": 1448400, "tasks": 1200, "payload_bytes": 368400,
             "bytes_per_task": 1240, "overhead_ratio": 4.04},
    "tcp_conns": 1, "connect_us": 101941,
    "client_cpu": {"user_s": 0.24, "sys_s": 0.28, "us_per_task": 524},
    "server": {"cpu": {"user_s": 0.40, "sys_s": 0.41, "us_per_task": 807},
               "bytes_in": 33000, "bytes_out": 1115108, "conns": 0, "goroutines": 111}
  },
  "env": {"go_version": "go1.24.13", "goos": "linux", "goarch": "amd64", "num_cpu": 16,
          "gomaxprocs": 16, "cpu_model": "AMD Ryzen 7 5800HS with Radeon Graphics",
          "clock": "monotonic", "commit": "..."}
}
```

| Field | Meaning |
|---|---|
| `metrics.payload_bytes` | Application data of the tasks in the window, both directions, before encoding (`echo`: 2 × payload; `blob`: payload; `generate`: the tokens) |
| `metrics.wire.bytes_per_task` | (bytes in + bytes out) / tasks, over the span described above |
| `metrics.wire.overhead_ratio` | wire bytes / payload bytes; 1.0 means no overhead |
| `metrics.server` | The change in the server's `GET /stats` between the window's start and end |
| `metrics.background` | `hol` only: the bulk load in the window (`tasks`, `errors`, `payload_bytes`, `payload_mb_per_s`) |
| `params.probe_rate`, `bulk_streams`, `bulk_size` | `hol` only |
| `settings` | Protocol settings in effect: windows, frame size, stream limit, h1 pool, TLS, codec; for ABP also `scheduler`, `flow_control`, and the server's `server_priority` and `server_not_sent_lowat` |

The `hol` fields were added on 5 December without changing the meaning of any existing field, so the schema stays `abpbench/v1`. Results recorded before that date have `"scheduler": "fifo"`: they predate the M2 runtime.

The histograms file has one line per run: `{"run_id", "unit": "us", "latency", "ttfb"}`, each histogram in HdrHistogram's V2 compressed encoding (base64). `harness.DecodeHist` reads them back, so repeats can be merged before computing percentiles.

The admin endpoint, `GET /stats` on `-admin`, returns the server's CPU time, bytes and connections counted beneath TLS, and goroutine count. It listens on its own port, so reading it never touches the measured connection.

## Not yet

- Open-loop load for the other workloads (the plan's stretch "open loop at 50 % of max throughput"); only `hol`'s probes are open loop.
- Push delivery (experiment 7): ABP push streams exist; the workload does not yet.
- `tcpi_notsent_bytes` samples on the admin endpoint. Until then, check the server's backlog by hand: `ss -tin state established '( sport = :9001 )'` inside the server container shows `notsent`.
- MessagePack over HTTP (experiment 6): needs the codec-ablation endpoints in `baseline/`.

The experiment matrix is `bench/netem/run_matrix.sh` ([netem/README.md](netem/README.md#the-experiment-matrix-run_matrixsh)); the figures come from `analysis/plots.py`.
