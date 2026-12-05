#!/bin/sh
# run_matrix.sh: run the experiment matrix (IMPLEMENTATION_PLAN.md §4.7)
# between the netem containers with abpbench, unattended, overnight.
#
#   sh bench/netem/run_matrix.sh                      # everything, 5 repeats
#   QUICK=1 sh bench/netem/run_matrix.sh              # the reduced matrix (plan §7, feature freeze)
#   EXPERIMENTS="1 5" REPEATS=1 sh bench/netem/run_matrix.sh
#   DRY_RUN=1 sh bench/netem/run_matrix.sh            # print the commands, run nothing
#
# Results: bench/results/<run>/exp<N>.jsonl (+ .hist.jsonl), one JSON line
# per run, tagged exp=N plus the varied settings. analysis/plots.py reads
# them. A failed run (abpbench exit 1) is retried once, then counted and
# skipped; the summary at the end lists the failures.
#
# Settings (environment variables):
#   EXPERIMENTS   which experiments, default "1 2 3 4 5 6"
#   REPEATS       repeats of every configuration, default 5
#   DURATION      measurement window, default 30s (experiment 5: HOL_DURATION, default 60s)
#   WARMUP        unmeasured warmup, default 5s
#   PROTOS        protocols compared, default "abp h1 h2c"; add h2 for HTTP/2 over TLS
#   BULK_STREAMS  experiment 5 background streams, default "2 8"
#   QUICK=1       experiment 3 and 4 at RTT {10,50,200} x loss {0,1,5}, experiment 4 skipped
#   DRY_RUN=1     print instead of running
#
# Loss is per direction (netem.sh); RTT is split evenly between both sides.
set -u

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
compose_file="$here/docker-compose.yml"
commit=$(git -C "$root" rev-parse --short HEAD 2>/dev/null || echo unknown)
# Git Bash: docker.exe needs a Windows path, and the container paths below
# must not be rewritten, so convert once and turn the rewriting off (after
# git, which needs the conversion).
if command -v cygpath >/dev/null 2>&1; then
	compose_file=$(cygpath -m "$compose_file")
fi
export MSYS_NO_PATHCONV=1

EXPERIMENTS="${EXPERIMENTS:-1 2 3 4 5 6}"
REPEATS="${REPEATS:-5}"
DURATION="${DURATION:-30s}"
HOL_DURATION="${HOL_DURATION:-60s}"
WARMUP="${WARMUP:-5s}"
PROTOS="${PROTOS:-abp h1 h2c}"
BULK_STREAMS="${BULK_STREAMS:-2 8}"
QUICK="${QUICK:-0}"
DRY_RUN="${DRY_RUN:-0}"

run_name="${RUN_NAME:-$(date +%Y%m%d-%H%M%S)}"
out_host="$root/bench/results/$run_name"
out="/results/$run_name"

if [ "$QUICK" = 1 ]; then
	RTTS="10 50 200"
	LOSSES="0 1 5"
else
	RTTS="10 50 100 200"
	LOSSES="0 0.5 1 2 5"
fi

# Servers, one per protocol and ABP variant, started once. port+100 is the
# admin endpoint.
#   9001 abp            9002 abp -no-priority   9003 abp -lowat -1
#   9004 abp -no-priority -lowat -1             9005 abp -codec json
#   9010 h1             9011 h2c                9012 h2 (TLS)
# server_vars <server>: sets $port and $proto, without a subshell (forks are
# slow in Git Bash, and the matrix makes thousands of calls).
server_vars() {
	case "$1" in
	abp) port=9001 ;; abp-noprio) port=9002 ;; abp-nolowat) port=9003 ;;
	abp-noprio-nolowat) port=9004 ;; abp-json) port=9005 ;;
	h1) port=9010 ;; h2c) port=9011 ;; h2) port=9012 ;;
	*) echo "unknown server $1" >&2; exit 2 ;;
	esac
	case "$1" in abp*) proto=abp ;; *) proto="$1" ;; esac
}

compose() { docker compose -f "$compose_file" "$@"; }

runs=0
failures=0
failed_list=""
start_ts=$(date +%s)

start_servers() {
	if [ "$DRY_RUN" = 1 ]; then return; fi
	echo "== starting containers and servers"
	# Retry once: recreating containers right after a rebuild can fail
	# transiently. Show Docker's output if it fails twice.
	if ! compose up -d --build >/dev/null 2>&1; then
		sleep 5
		if ! up_log=$(compose up -d --build 2>&1); then
			printf '%s\n' "$up_log" | tail -20 >&2
			echo "docker compose up failed" >&2
			exit 1
		fi
	fi
	mkdir -p "$out_host"
	compose exec -T server sh -c 'pkill -f "abpbench server" 2>/dev/null; true'
	compose exec -d server abpbench server -proto abp -addr :9001 -admin :9101
	compose exec -d server abpbench server -proto abp -addr :9002 -admin :9102 -no-priority
	compose exec -d server abpbench server -proto abp -addr :9003 -admin :9103 -lowat -1
	compose exec -d server abpbench server -proto abp -addr :9004 -admin :9104 -no-priority -lowat -1
	compose exec -d server abpbench server -proto abp -addr :9005 -admin :9105 -codec json
	compose exec -d server abpbench server -proto h1 -addr :9010 -admin :9110
	compose exec -d server abpbench server -proto h2c -addr :9011 -admin :9111
	compose exec -d server abpbench server -proto h2 -addr :9012 -admin :9112 -cert-out "$out/cert.pem" -cert-hosts server
	sleep 2
}

# setnet <rtt_ms> <loss_pct> [rate_mbit]: netem on both containers; 0 0 clears it.
setnet() {
	if [ "$DRY_RUN" = count ]; then return; fi
	if [ "$DRY_RUN" = 1 ]; then
		echo "# netem rtt=$1 loss=$2 rate=${3:-none}"
		return
	fi
	for node in server client; do
		if [ "$1" = 0 ] && [ "$2" = 0 ] && [ -z "${3:-}" ]; then
			compose exec -T "$node" netem.sh clear >/dev/null
		else
			compose exec -T "$node" netem.sh set "$@" >/dev/null
		fi
	done
}

# run <exp> <server> <tags> <abpbench client flags...>
run() {
	exp="$1" server="$2" tags="$3"
	shift 3
	runs=$((runs + 1))
	if [ "$DRY_RUN" = count ]; then return; fi
	server_vars "$server"
	set -- abpbench client -proto "$proto" -addr "server:$port" -admin "server:$((port + 100))" \
		-warmup "$WARMUP" -commit "$commit" -out "$out/exp$exp.jsonl" \
		-tag "exp=$exp,server=$server,$tags" "$@"
	if [ "$proto" = h2 ]; then
		set -- "$@" -tls-cert "$out/cert.pem"
	fi
	if [ "$DRY_RUN" = 1 ]; then
		echo "$*"
		return
	fi
	printf '[%s] run %d: exp %s %s %s\n' "$(date +%H:%M:%S)" "$runs" "$exp" "$server" "$tags"
	if compose exec -T client "$@" 2>&1 | grep -v '^{' | sed 's/^/    /'; then :; fi
	# grep hides the exit code: ask the last line of the results file.
	if ! last_ok "$exp"; then
		echo "    failed; retrying once"
		compose exec -T client "$@" 2>&1 | grep -v '^{' | sed 's/^/    /'
		if ! last_ok "$exp"; then
			failures=$((failures + 1))
			failed_list="$failed_list
  exp $exp $server $tags"
		fi
	fi
}

# last_ok <exp>: whether the newest result in exp<N>.jsonl has "ok":true.
last_ok() {
	f="$out_host/exp$1.jsonl"
	[ -f "$f" ] && tail -n 1 "$f" | grep -q '"ok":true'
}

REPS=$(seq "$REPEATS")
# Experiment 5 compares ABP's variants with the HTTP protocols of PROTOS.
HTTP_PROTOS=""
for p in $PROTOS; do
	[ "$p" = abp ] || HTTP_PROTOS="$HTTP_PROTOS $p"
done

exp1() { # concurrency: protocol x {1,10,100,1000}, 1 KB text, no netem
	setnet 0 0
	for rep in $REPS; do
		for s in $PROTOS; do
			for c in 1 10 100 1000; do
				run 1 "$s" "rep=$rep,rtt=0,loss=0,c=$c" -workload unary -payload 1024 -concurrency "$c" -duration "$DURATION"
			done
		done
		# Sensitivity: h1 with one connection and with an unbounded pool.
		for pool in 1 -1; do
			for c in 100 1000; do
				run 1 h1 "rep=$rep,rtt=0,loss=0,c=$c,pool=$pool" -workload unary -payload 1024 -concurrency "$c" -h1-pool "$pool" -duration "$DURATION"
			done
		done
	done
}

exp2() { # payload size: protocol x {64 B .. 1 MiB} x {text, binary}, concurrency 10, no netem
	setnet 0 0
	for rep in $REPS; do
		for s in $PROTOS; do
			for size in 64 1024 16384 262144 1048576; do
				for kind in text binary; do
					run 2 "$s" "rep=$rep,rtt=0,loss=0,payload=$size,kind=$kind" -workload unary -payload "$size" -payload-kind "$kind" -concurrency 10 -duration "$DURATION"
				done
			done
		done
	done
}

exp3() { # network conditions: protocol x RTT x loss, concurrency 100, 1 KB
	for rtt in $RTTS; do
		for loss in $LOSSES; do
			setnet "$rtt" "$loss"
			for rep in $REPS; do
				for s in $PROTOS; do
					run 3 "$s" "rep=$rep,rtt=$rtt,loss=$loss" -workload unary -payload 1024 -concurrency 100 -duration "$DURATION"
				done
			done
		done
	done
}

exp4() { # streaming TTFB: generate, 50 tokens 20 ms apart, concurrency 100
	for rtt in $RTTS; do
		for loss in $LOSSES; do
			setnet "$rtt" "$loss"
			for rep in $REPS; do
				for s in $PROTOS; do
					run 4 "$s" "rep=$rep,rtt=$rtt,loss=$loss" -workload stream -updates 50 -token-delay 20ms -concurrency 100 -duration "$DURATION"
				done
			done
		done
	done
}

exp5() { # HoL and priority: 50 ms RTT, 20 Mbit/s, queue about 2 x BDP
	for loss in 0 1 5; do
		setnet 50 "$loss" 20
		for rep in $REPS; do
			for bulk in $BULK_STREAMS; do
				for s in abp abp-noprio abp-nolowat abp-noprio-nolowat $HTTP_PROTOS; do
					run 5 "$s" "rep=$rep,rtt=50,loss=$loss,rate=20,bulk=$bulk,variant=$s" -workload hol -bulk-streams "$bulk" -duration "$HOL_DURATION"
				done
			done
			# Reference: the probes alone, with a negligible background.
			for s in $PROTOS; do
				run 5 "$s" "rep=$rep,rtt=50,loss=$loss,rate=20,bulk=0,variant=reference" -workload hol -bulk-size 1 -duration "$DURATION"
			done
		done
	done
}

exp6() { # codec ablation, text payloads only, concurrency 10, no netem
	# ABP with both codecs. HTTP over MessagePack waits for the baseline's
	# codec-ablation endpoints; h2c with JSON is the reference row.
	setnet 0 0
	for rep in $REPS; do
		for size in 64 1024 16384 262144; do
			run 6 abp "rep=$rep,rtt=0,loss=0,payload=$size,codec=msgpack" -workload unary -payload "$size" -concurrency 10 -codec msgpack -duration "$DURATION"
			run 6 abp-json "rep=$rep,rtt=0,loss=0,payload=$size,codec=json" -workload unary -payload "$size" -concurrency 10 -codec json -duration "$DURATION"
			run 6 h2c "rep=$rep,rtt=0,loss=0,payload=$size,codec=json" -workload unary -payload "$size" -concurrency 10 -duration "$DURATION"
		done
	done
}

# Estimate the time with a silent dry pass.
secs() { case "$1" in *ms) echo 0 ;; *s) echo "${1%s}" ;; *m) echo $((${1%m} * 60)) ;; *) echo 30 ;; esac; }
estimate() {
	saved_dry="$DRY_RUN"
	DRY_RUN=count
	total=0
	for e in $EXPERIMENTS; do
		runs=0
		if [ "$e" = 4 ] && [ "$QUICK" = 1 ]; then continue; fi
		"exp$e" >/dev/null
		d=$(secs "$DURATION")
		if [ "$e" = 5 ]; then d=$(secs "$HOL_DURATION"); fi
		total=$((total + runs * (d + $(secs "$WARMUP") + 3)))
		echo "  experiment $e: $runs runs"
	done
	runs=0
	DRY_RUN="$saved_dry"
	echo "  about $((total / 3600)) h $((total % 3600 / 60)) min in total"
}

echo "== experiment matrix $run_name (commit $commit)"
echo "  experiments: $EXPERIMENTS; repeats: $REPEATS; window: $DURATION (exp 5: $HOL_DURATION); protocols: $PROTOS; quick: $QUICK"
estimate
start_servers
for e in $EXPERIMENTS; do
	if [ "$e" = 4 ] && [ "$QUICK" = 1 ]; then
		echo "== experiment 4 skipped (QUICK=1)"
		continue
	fi
	echo "== experiment $e"
	"exp$e"
done
setnet 0 0

elapsed=$(($(date +%s) - start_ts))
echo "== done: $runs runs, $failures failed after a retry, $((elapsed / 60)) min"
if [ -n "$failed_list" ]; then
	echo "failed:$failed_list"
fi
if [ "$DRY_RUN" != 1 ]; then
	echo "results: $out_host"
	echo "plots:   python analysis/plots.py $out_host"
fi
