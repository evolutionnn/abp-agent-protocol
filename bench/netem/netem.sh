#!/bin/sh
# netem.sh: emulate a network on this container's egress (IMPLEMENTATION_PLAN.md §4.8).
# Run it on BOTH containers (link.sh does that): each side adds half the RTT.
#
#   netem.sh set <rtt_ms> <loss_pct> [rate_mbit]
#   netem.sh clear
#   netem.sh show
#
# Loss is per direction: 1 % on each side is about 2 % round-trip loss.
#
# netem's queue ("limit", in packets) holds both the packets being delayed
# and, with a rate, the packets waiting for the link:
#   - without a rate, a large limit (100000) so a long delay at high
#     throughput never drops packets that were not meant to be lost;
#   - with a rate, about 2 x BDP: ceil(2 * rate * RTT / 1500 B), at least 10.
#     A huge queue would become seconds of FIFO bulk data that no sender
#     scheduler can reorder (experiment 5).
set -eu

DEV="${NETEM_DEV:-eth0}"

usage() {
	echo "usage: netem.sh set <rtt_ms> <loss_pct> [rate_mbit] | clear | show" >&2
	exit 2
}

is_number() {
	case "$1" in '' | *[!0-9.]* | *.*.*) return 1 ;; esac
}

case "${1:-}" in
set)
	[ $# -ge 3 ] || usage
	rtt="$2" loss="$3" rate="${4:-}"
	is_number "$rtt" && is_number "$loss" || usage
	[ -z "$rate" ] || is_number "$rate" || usage
	half=$(awk -v r="$rtt" 'BEGIN { printf "%g", r / 2 }')
	if [ -n "$rate" ]; then
		limit=$(awk -v r="$rate" -v t="$rtt" 'BEGIN {
			p = 2 * r * 1e6 * (t / 1000) / 8 / 1500
			l = int(p); if (l < p) l++; if (l < 10) l = 10; print l }')
		tc qdisc replace dev "$DEV" root netem delay "${half}ms" loss "${loss}%" rate "${rate}mbit" limit "$limit"
	else
		limit=100000
		tc qdisc replace dev "$DEV" root netem delay "${half}ms" loss "${loss}%" limit "$limit"
	fi
	echo "$(hostname): delay ${half}ms loss ${loss}% rate ${rate:-none} limit ${limit}"
	;;
clear)
	tc qdisc del dev "$DEV" root 2>/dev/null || true
	echo "$(hostname): netem cleared"
	;;
show)
	tc qdisc show dev "$DEV"
	;;
*)
	usage
	;;
esac
