# Network emulation (tc-netem)

Two containers, `client` and `server`, on one Docker bridge network. `netem` runs on the egress of both, so the configured RTT is split evenly between the two directions. Plan: [IMPLEMENTATION_PLAN.md §4.8](../../IMPLEMENTATION_PLAN.md); verification on Docker Desktop: [docs/KARARLAR.md, K7](../../docs/KARARLAR.md).

## Files

| File | Runs on | Does |
|---|---|---|
| `Dockerfile` | build | Builds the ABP agents, the HTTP baseline servers and `abpbench` into an Alpine image with `tc`, `ping` and `iperf3`. |
| `docker-compose.yml` | host | Defines the `server` and `client` containers with `NET_ADMIN`. |
| `netem.sh` | container | `set <rtt_ms> <loss_pct> [rate_mbit]`, `clear`, `show` on that container's `eth0`. |
| `link.sh` | host | Runs `netem.sh` on both containers; `check` measures RTT, loss and throughput. |
| `run_matrix.sh` | host | Runs the whole experiment matrix with `abpbench`, unattended (below). |

Both containers mount `bench/results` (git-ignored) at `/results`, so results written there land on the host.

Binaries in the image (`/usr/local/bin`): `agent-a`, `agent-b`, `http-agent-b`, `abpbench`, `netem.sh`. The harness is described in [../README.md](../README.md).

## Use

```sh
docker compose -f bench/netem/docker-compose.yml up -d --build

sh bench/netem/link.sh set 50 1          # 50 ms RTT, 1 % loss per direction
sh bench/netem/link.sh set 50 0 20       # 50 ms RTT, no loss, 20 Mbit/s bottleneck (experiment 5)
sh bench/netem/link.sh check             # ping + iperf3
sh bench/netem/link.sh clear

# Run the ABP demo across the emulated link
docker compose -f bench/netem/docker-compose.yml exec -d server agent-b -addr :7000
docker compose -f bench/netem/docker-compose.yml exec client agent-a -addr server:7000

# Benchmark across the emulated link: one JSON line per run in /tmp/exp3.jsonl inside the client
docker compose -f bench/netem/docker-compose.yml exec -d server abpbench server -proto abp -addr :9000 -admin :9100
docker compose -f bench/netem/docker-compose.yml exec client abpbench client -proto abp -addr server:9000 -admin server:9100 \
    -workload unary -concurrency 100 -duration 30s -out /tmp/exp3.jsonl -tag rtt=50,loss=1

docker compose -f bench/netem/docker-compose.yml down
```

## The experiment matrix (`run_matrix.sh`)

Runs experiments 1–6 of plan §4.7 between the containers and writes `bench/results/<run>/exp<N>.jsonl`. It starts the containers, starts one `abpbench server` per protocol and ABP variant, sets netem for each cell, retries a failed run once, and prints the failures at the end.

```sh
DRY_RUN=1 sh bench/netem/run_matrix.sh            # print every command and the time estimate; run nothing
QUICK=1 sh bench/netem/run_matrix.sh              # the reduced matrix for the feature freeze (plan §7)
sh bench/netem/run_matrix.sh                      # everything
python analysis/plots.py bench/results/<run>      # figures + summary.csv in bench/results/<run>/figures
```

| Experiment | What varies | Fixed |
|---|---|---|
| 1 Concurrency | protocol × {1, 10, 100, 1000}; h1 pool 1 and unbounded at 100 and 1000 | 1 KB text echo, no netem |
| 2 Payload | protocol × {64 B, 1 KB, 16 KB, 256 KB, 1 MB} × {text, binary} | echo, concurrency 10, no netem |
| 3 Network | protocol × RTT {10, 50, 100, 200} × loss {0, 0.5, 1, 2, 5} % | 1 KB echo, concurrency 100 |
| 4 Streaming TTFB | the same grid | `generate` 50 tokens 20 ms apart, concurrency 100 |
| 5 HoL and priority | ABP {priority, LOWAT} on/off, h2c, h1 × loss {0, 1, 5} % × background {2, 8} streams; a probes-only reference row | `hol`, 50 ms RTT, 20 Mbit/s, 60 s |
| 6 Codec ablation | ABP {MessagePack, JSON}, h2c JSON × {64 B .. 256 KB} | text echo, concurrency 10 |

Settings are environment variables: `EXPERIMENTS` (default `1 2 3 4 5 6`), `REPEATS` (5), `DURATION` (30s), `HOL_DURATION` (60s), `WARMUP` (5s), `PROTOS` (`abp h1 h2c`; add `h2` for HTTP/2 over TLS), `BULK_STREAMS` (`2 8`), `QUICK=1` (experiments 3 and 4 at RTT {10, 50, 200} × loss {0, 1, 5}, experiment 4 skipped), `RUN_NAME`, `DRY_RUN=1`.

**Budget.** The full matrix is about 13.5 hours, more than one night; split it, for example `EXPERIMENTS="1 2 5 6"` (about 7 h) one night and `EXPERIMENTS="3 4"` another, each with its own `RUN_NAME`, then plot both directories together. `QUICK=1` is about 8.7 hours. Experiment 6 still lacks HTTP over MessagePack (the baseline's codec-ablation endpoints); h2c with JSON is its reference row.

Every result is tagged `exp=N,server=...,rep=...` plus the varied settings, and records the git commit (`-commit`). Keep the computer awake and other applications closed while it runs.

## Rules

- **Loss is per direction.** `set 50 1` gives about 2 % round-trip loss. State it that way in the report.
- **Queue size (`limit`):** 100 000 packets without a rate, so long delays never drop packets that were not meant to be lost; about 2 × BDP with a rate (`ceil(2 × rate × RTT / 1500 B)`, 167 packets at 20 Mbit/s and 50 ms). `netem.sh` computes it and prints it.
- **Measure throughput at the receiver.** The sender's view ends when data enters its own socket buffer and overstates the rate.
- **Reduce noise:** close other applications, pin CPUs if needed (`cpuset` in the compose file), repeat each run.

## Windows notes

- Run the scripts from Git Bash (`sh bench/netem/link.sh ...`).
- Git Bash rewrites arguments that look like absolute paths (`/usr/local/bin` becomes `C:/Program Files/Git/usr/local/bin`). When you pass a container path to `docker compose exec` (such as `-out /tmp/exp.jsonl`), prefix that command with `MSYS_NO_PATHCONV=1`. Do not export it for `link.sh`: it then cannot find the compose file.
- The scripts must have LF line endings; `.gitattributes` makes Git check them out that way.
- Quit Docker Desktop from the tray ("Quit Docker Desktop"), not by killing it: a forced stop leaves socket files behind and the next start fails with "The file cannot be accessed by the system".
