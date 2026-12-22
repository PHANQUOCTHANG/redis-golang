#!/bin/sh
# Final benchmark (F7.2): the Go server against Redis 7.4, both in Linux
# containers on one Docker network, without and with pipelining. Run from
# the repo root (make bench-final):
#
#   docker compose up -d --build
#   docker compose run --rm -T cli sh /scripts/bench_final.sh
#
# Output: one "test,server,median rps,median p99 ms" CSV line per test.
# Each server is warmed up first, and the order rotates every round: on a
# laptop the clock speed drifts, so a fixed order favors one server.
set -eu

HOSTS=${HOSTS:-"redis-go:6380 redis-ref:6379"}
TESTS=${TESTS:-"set get incr lpush hset zadd"}
ROUNDS=${ROUNDS:-5}
C=${C:-50}          # parallel clients
N=${N:-60000}       # requests per test, no pipeline
NP=${NP:-300000}    # requests per test, pipeline of 16
KEYS=${KEYS:-100000}

run() { # host port name args...
	h=$1 p=$2 name=$3
	shift 3
	redis-benchmark -h "$h" -p "$p" -c "$C" -r "$KEYS" --csv "$@" 2>/dev/null |
		awk -F'"' -v s="$h" -v t="$name" 'NR > 1 { printf "%s,%s,%s,%s\n", t, s, $4, $14 }'
}

# median of column $1 of the lines on stdin.
median() {
	cut -d, -f"$1" | sort -n | awk '{ v[NR] = $1 } END { print (NR % 2) ? v[(NR + 1) / 2] : (v[NR / 2] + v[NR / 2 + 1]) / 2 }'
}

raw=$(mktemp)
trap 'rm -f "$raw"' EXIT

for target in $HOSTS; do
	redis-benchmark -h "${target%:*}" -p "${target#*:}" -c "$C" -n 400000 -P 16 -r "$KEYS" -t set -q >/dev/null
done

order=$HOSTS
for round in $(seq "$ROUNDS"); do
	for t in $TESTS; do
		for target in $order; do
			run "${target%:*}" "${target#*:}" "$t" -n "$N" -t "$t"
			run "${target%:*}" "${target#*:}" "${t}_P16" -n "$NP" -P 16 -t "$t"
		done
	done >>"$raw"
	# shellcheck disable=SC2086 # split on purpose
	set -- $order
	first=$1
	shift
	order="$* $first"
	echo "round $round/$ROUNDS done" >&2
done

echo "test,server,rps,p99_ms"
for suffix in "" _P16; do
	for t in $TESTS; do
		for target in $HOSTS; do
			lines=$(grep "^$t$suffix,${target%:*}," "$raw")
			echo "$t$suffix,${target%:*},$(echo "$lines" | median 3),$(echo "$lines" | median 4)"
		done
	done
done
