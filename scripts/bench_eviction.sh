#!/bin/sh
# Eviction benchmark (F5.8): the Go server and a real Redis 7.4 under a
# memory limit, in Linux containers on one Docker network. Run from the
# repo root (needs Docker):
#
#   sh scripts/bench_eviction.sh
#
# 1. Continuous writes: redis-benchmark SETs SIZE-byte values on KEYS random
#    keys, without a limit and with maxmemory MAXMEM allkeys-lru. Output:
#    "write,round,server,limit,rps,p50_ms,p99_ms,used_memory,evicted_keys,
#    dbsize,container_mem" lines.
# 2. Eviction quality: redis-cli --lru-test writes and reads keys picked by
#    a power law (a few keys are hot), so the hit ratio shows how well a
#    policy keeps the hot keys under LRU_MAXMEM. Output: "lru,server,policy,
#    hit_ratio,dbsize,evicted_keys" lines; the ratio is the mean of the
#    last 10 one-second samples of an LRU_SECONDS run.
set -eu

N=${N:-1000000}
C=${C:-50}
ROUNDS=${ROUNDS:-3}
KEYS=${KEYS:-5000000}
SIZE=${SIZE:-100}
MAXMEM=${MAXMEM:-100mb}
LRU_KEYS=${LRU_KEYS:-1000000}
LRU_MAXMEM=${LRU_MAXMEM:-20mb}
LRU_SECONDS=${LRU_SECONDS:-40}
NET=redis-golang-bench

docker build -q -t redis-golang:bench . >/dev/null
docker network create "$NET" >/dev/null 2>&1 || true
trap 'docker rm -f bench-go bench-ref bench-lru >/dev/null 2>&1 || true' EXIT

start() { # options for both servers
	docker rm -f bench-go bench-ref >/dev/null 2>&1 || true
	docker run -d --name bench-go --network "$NET" redis-golang:bench \
		--bind 0.0.0.0 --port 6380 --dir /tmp --save "" "$@" >/dev/null
	docker run -d --name bench-ref --network "$NET" redis:7.4-alpine \
		redis-server --save "" "$@" >/dev/null
	sleep 1
}

cli() { # host port args...
	host=$1 port=$2
	shift 2
	docker run --rm --network "$NET" redis:7.4-alpine redis-cli -h "$host" -p "$port" "$@"
}

field() { # host port name: one INFO field
	cli "$1" "$2" INFO | tr -d '\r' | awk -F: -v k="$3" '$1 == k { print $2 }'
}

mem() { # container: its memory use as Docker sees it
	docker stats --no-stream --format '{{.MemUsage}}' "$1" | cut -d/ -f1 | tr -d ' '
}

write_test() { # host port container round server limit
	docker run --rm --network "$NET" redis:7.4-alpine \
		redis-benchmark -h "$1" -p "$2" -c "$C" -n "$N" -r "$KEYS" -d "$SIZE" -t set --csv 2>/dev/null |
		awk -F'"' 'NR > 1 { printf "%s,%s,%s", $4, $10, $14 }' >/tmp/bench_eviction.$$
	printf 'write,%s,%s,%s,%s,%s,%s,%s,%s\n' "$4" "$5" "$6" "$(cat /tmp/bench_eviction.$$)" \
		"$(field "$1" "$2" used_memory_human)" "$(field "$1" "$2" evicted_keys)" \
		"$(cli "$1" "$2" DBSIZE)" "$(mem "$3")"
	rm -f /tmp/bench_eviction.$$
}

lru_test() { # host port server policy
	# --lru-test runs until killed, and ignores the TERM of busybox timeout:
	# run it detached for LRU_SECONDS, then read its log and remove it.
	docker run -d --name bench-lru --network "$NET" redis:7.4-alpine \
		redis-cli -h "$1" -p "$2" --lru-test "$LRU_KEYS" >/dev/null
	sleep "$LRU_SECONDS"
	ratio=$(docker logs bench-lru 2>/dev/null | grep Hits | tail -n 10 |
		sed -E 's/.*Hits: [0-9]+ \(([0-9.]+)%\).*/\1/' |
		awk '{ s += $1; n++ } END { if (n) printf "%.1f", s / n }')
	docker rm -f bench-lru >/dev/null
	printf 'lru,%s,%s,%s,%s,%s\n' "$3" "$4" "$ratio" "$(cli "$1" "$2" DBSIZE)" "$(field "$1" "$2" evicted_keys)"
}

for round in $(seq "$ROUNDS"); do
	for limit in none "$MAXMEM"; do
		if [ "$limit" = none ]; then
			start --maxmemory 0
		else
			start --maxmemory "$limit" --maxmemory-policy allkeys-lru
		fi
		write_test bench-go 6380 bench-go "$round" go "$limit"
		write_test bench-ref 6379 bench-ref "$round" redis "$limit"
	done
done

for policy in allkeys-lru allkeys-lfu allkeys-random; do
	start --maxmemory "$LRU_MAXMEM" --maxmemory-policy "$policy"
	lru_test bench-go 6380 go "$policy"
	lru_test bench-ref 6379 redis "$policy"
done
