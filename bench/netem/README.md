# Network emulation (tc-netem)

Two containers, `client` and `server`, on one Docker bridge network. `netem` runs on the egress of both, so the configured RTT is split evenly between the two directions. Plan: [IMPLEMENTATION_PLAN.md §4.8](../../IMPLEMENTATION_PLAN.md); verification on Docker Desktop: [docs/KARARLAR.md, K7](../../docs/KARARLAR.md).

## Files

| File | Runs on | Does |
|---|---|---|
| `Dockerfile` | build | Builds the ABP agents, the HTTP baseline servers and `abpbench` into an Alpine image with `tc`, `ping` and `iperf3`. |
| `docker-compose.yml` | host | Defines the `server` and `client` containers with `NET_ADMIN`. |
| `netem.sh` | container | `set <rtt_ms> <loss_pct> [rate_mbit]`, `clear`, `show` on that container's `eth0`. |
| `link.sh` | host | Runs `netem.sh` on both containers; `check` measures RTT, loss and throughput. |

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
