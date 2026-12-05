#!/bin/sh
# link.sh: control the emulated link between the "client" and "server"
# containers from the host. Works in Git Bash, macOS and Linux shells.
#
#   sh bench/netem/link.sh set <rtt_ms> <loss_pct> [rate_mbit]   # on both sides
#   sh bench/netem/link.sh clear
#   sh bench/netem/link.sh show
#   sh bench/netem/link.sh check [seconds]   # measure RTT, loss and throughput
#
# Start the containers first:
#   docker compose -f bench/netem/docker-compose.yml up -d --build
set -eu

here=$(cd "$(dirname "$0")" && pwd)
compose() { docker compose -f "$here/docker-compose.yml" "$@"; }

case "${1:-}" in
set | clear | show)
	for node in server client; do
		compose exec -T "$node" netem.sh "$@"
	done
	;;
check)
	secs="${2:-5}"
	echo "== RTT and loss: 200 pings, 20 ms apart, client -> server"
	compose exec -T client ping -q -c 200 -i 0.02 server | tail -2
	echo "== Throughput: iperf3 for ${secs}s, measured at the receiver"
	compose exec -T server iperf3 -s -1 -D
	sleep 1
	compose exec -T client iperf3 -c server -t "$secs" | grep -E 'sender|receiver'
	;;
*)
	echo "usage: link.sh set <rtt_ms> <loss_pct> [rate_mbit] | clear | show | check [seconds]" >&2
	exit 2
	;;
esac
