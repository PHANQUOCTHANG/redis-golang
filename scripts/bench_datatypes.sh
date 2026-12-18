#!/bin/sh
# Data type benchmark (F2.8): the same redis-benchmark runs against the Go
# server and a real Redis 7.4, both in Linux containers on one Docker
# network. Run from the repo root:
#
#   docker compose up -d --build
#   docker compose run --rm cli sh /scripts/bench_datatypes.sh
#
# Output: one "round,server,test,rps,p50_ms,p99_ms" CSV line per test.
# The servers alternate within each round; take the median over ROUNDS,
# since one run on a laptop varies by ±30%.
set -eu

N=${N:-200000}   # requests per test
C=${C:-50}       # parallel clients
BIG=${BIG:-1000000}
ROUNDS=${ROUNDS:-3}

run() { # server port name args...
	srv=$1 port=$2 name=$3
	shift 3
	redis-benchmark -h "$srv" -p "$port" -c "$C" -n "$N" --csv "$@" 2>/dev/null |
		awk -F'"' -v r="$round" -v s="$srv" -v t="$name" 'NR > 1 { printf "%s,%s,%s,%s,%s,%s\n", r, s, t, $4, $10, $14 }'
}

# fill_bigz adds exactly BIG members, m:0 … m:<BIG-1> with score = i,
# through redis-cli --pipe (RESP written by awk).
fill_bigz() {
	seq 0 $((BIG - 1)) | awk '{ printf "*4\r\n$4\r\nZADD\r\n$4\r\nbigz\r\n$%d\r\n%s\r\n$%d\r\nm:%s\r\n", length($1), $1, length($1) + 2, $1 }' |
		redis-cli -h "$1" -p "$2" --pipe >/dev/null
}

for round in $(seq "$ROUNDS"); do
for target in redis-go:6380 redis-ref:6379; do
	srv=${target%:*} port=${target#*:}
	redis-cli -h "$srv" -p "$port" flushall >/dev/null

	# Built-in tests: push/pop at both ends of a list, ZADD/SADD/HSET.
	for t in lpush rpush lpop rpop sadd hset spop zadd; do
		run "$srv" "$port" "$t" -t "$t"
	done

	# A sorted set with BIG members, then reads on it: rank in the middle
	# (skiplist span walk), a 10-member range, a score range, a lookup.
	redis-cli -h "$srv" -p "$port" del bigz >/dev/null
	fill_bigz "$srv" "$port"
	card=$(redis-cli -h "$srv" -p "$port" zcard bigz)
	echo "$round,$srv,zcard_bigz,$card,,"
	run "$srv" "$port" "zrange_mid_10" zrange bigz 500000 500009
	run "$srv" "$port" "zrangebyscore_10" zrangebyscore bigz 400000 +inf limit 0 10
	run "$srv" "$port" "zrank_random" -r "$BIG" zrank bigz m:__rand_int__
	run "$srv" "$port" "zscore_random" -r "$BIG" zscore bigz m:__rand_int__
	run "$srv" "$port" "zadd_into_1M" -r "$BIG" zadd bigz __rand_int__ n:__rand_int__

	# Pipelined list traffic (-P 16).
	run "$srv" "$port" "lpush_P16" -P 16 -t lpush
	run "$srv" "$port" "lpop_P16" -P 16 -t lpop
done
done
