#!/bin/sh
# AOF benchmark (F3.2): SET and INCR throughput of the Go server and of a
# real Redis 7.4 with the AOF off, appendfsync everysec and always. Both
# run in Linux containers on one Docker network, same disk, same limits.
# Run from the repo root (needs Docker):
#
#   sh scripts/bench_aof.sh
#
# Output: one "round,server,mode,test,rps,p50_ms,p99_ms" CSV line per test.
set -eu

N=${N:-100000}
C=${C:-50}
ROUNDS=${ROUNDS:-3}
NET=redis-golang-bench

docker build -q -t redis-golang:bench . >/dev/null
docker network create "$NET" >/dev/null 2>&1 || true
trap 'docker rm -f bench-go bench-ref >/dev/null 2>&1 || true' EXIT

bench() { # host port round server mode
	docker run --rm --network "$NET" redis:7.4-alpine \
		redis-benchmark -h "$1" -p "$2" -c "$C" -n "$N" -t set,incr --csv 2>/dev/null |
		awk -F'"' -v r="$3" -v s="$4" -v m="$5" 'NR > 1 { printf "%s,%s,%s,%s,%s,%s,%s\n", r, s, m, $2, $4, $10, $14 }'
}

for round in $(seq "$ROUNDS"); do
	for mode in off everysec always; do
		if [ "$mode" = off ]; then
			go_args="" ref_args="--appendonly no"
		else
			go_args="--appendonly yes --appendfsync $mode"
			ref_args="--appendonly yes --appendfsync $mode"
		fi
		docker rm -f bench-go bench-ref >/dev/null 2>&1 || true
		# shellcheck disable=SC2086
		docker run -d --name bench-go --network "$NET" redis-golang:bench \
			--bind 0.0.0.0 --port 6380 --dir /tmp --save "" $go_args >/dev/null
		# shellcheck disable=SC2086
		docker run -d --name bench-ref --network "$NET" redis:7.4-alpine \
			redis-server --save "" $ref_args >/dev/null
		sleep 1
		bench bench-go 6380 "$round" go "$mode"
		bench bench-ref 6379 "$round" redis "$mode"
	done
done
