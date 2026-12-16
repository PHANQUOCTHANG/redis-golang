package compat

import (
	"fmt"
	"math"
	"math/rand/v2"
)

func init() {
	add("zadd flags",
		"ZADD z 1 a 2 b 3 c", "ZADD z 1 a", "ZADD z CH 5 a 2 b 9 d", "ZRANGE z 0 -1 WITHSCORES",
		"ZADD z NX 100 a 7 e", "ZADD z XX 100 a 7 f", "ZADD z XX CH 101 a", "ZADD z GT CH 50 a 200 b",
		"ZADD z LT CH 50 a 0 b", "ZADD z GT XX CH 999 c 1 nope", "ZRANGE z 0 -1 WITHSCORES",
		"ZADD z INCR 10 a", "ZADD z INCR 1 new", "ZADD z NX INCR 1 a", "ZADD z XX INCR 1 missing",
		"ZADD z GT INCR -1 a", "ZADD z LT INCR -1 a", "ZADD nokey XX 1 a", "ZADD nokey XX INCR 1 a",
		"EXISTS nokey", "ZADD z NX XX 1 a", "ZADD z GT LT 1 a", "ZADD z NX GT 1 a", "ZADD z NX LT 1 a",
		"ZADD z INCR 1 a 2 b", "ZADD z 1", "ZADD z", "ZADD z XX 1", "ZADD z 1 a 2", "ZADD z x a",
		"ZADD z 1 a x b", "ZADD z nan a", "ZADD z CH CH 3 a", "ZADD z xx ch gt 4 a",
		"ZADD z INCR inf a", "ZADD z INCR -inf a", "ZSCORE z a", "ZCARD z",
	)
	scores := []string{"0.1", "0.00001", "0.000001", "0.0000001", "1.5e-6", "0.000123", "123e-10",
		"1.5e20", "1e17", "1e19", "4611686018427387904", "4611686018427387905", "9223372036854775807",
		"1e21", "123.456", "0.3333333333333333", "-0", "1e300", "1.7976931348623157e308", "5e-324",
		"1234567.125", "-12345678.9", "1e16", "-1.5e-7", "3.0000000000000004", "0x10", "0x1p3", "0x1.8",
		".5", "5.", "2.5E3", "00012", "-00.5", "+1", "inf", "-INF", "+inf", "Infinity", "1e400", "1e-400",
		"0e-400", " 1", "1 ", "1_0", "1e", "", "-", "0x", "1.5e-320"}
	lines := []string{}
	for i, s := range scores {
		lines = append(lines, fmt.Sprintf("ZADD s %q m%d", s, i), fmt.Sprintf("ZSCORE s m%d", i))
	}
	lines = append(lines, "ZRANGE s 0 -1 WITHSCORES")
	add("score parse and format", lines...)

	// Random doubles of every magnitude, printed back by ZSCORE: checks the
	// shortest-digits formatting against Redis' fpconv.
	rng := rand.New(rand.NewPCG(1, 2))
	lines = nil
	for i := range 1000 {
		f := math.Float64frombits(rng.Uint64())
		if math.IsNaN(f) || math.IsInf(f, 0) {
			continue
		}
		if i%2 == 0 { // also plenty of ordinary-looking values
			f = (rng.Float64() - 0.5) * math.Pow(10, float64(rng.IntN(40)-20))
		}
		lines = append(lines, fmt.Sprintf("ZADD r %v m", f), "ZSCORE r m")
	}
	add("random score format", lines...)
	add("zincrby",
		"ZINCRBY z 1 a", "ZINCRBY z 2.5 a", "ZINCRBY z -0.5 a", "ZINCRBY z x a", "ZINCRBY z nx a",
		"ZINCRBY z inf a", "ZINCRBY z -inf a", "ZINCRBY z 1", "ZADD zz 0 a", "ZINCRBY zz -0.0 a",
		"ZSCORE zz a", "ZINCRBY z 0.1 b", "ZINCRBY z 0.2 b",
	)
	add("zscore zmscore zcard zrem",
		"ZADD z 1 a 2 b 3 c", "ZSCORE z a", "ZSCORE z nope", "ZSCORE nokey a", "ZMSCORE z a nope c",
		"ZMSCORE nokey a b", "ZCARD z", "ZCARD nokey", "ZREM z a nope a", "ZREM nokey a", "ZREM z b c",
		"EXISTS z", "ZSCORE z", "ZMSCORE z", "ZREM z", "ZCARD",
	)
	add("zrank",
		"ZADD z 1 a 2 b 3 c 3 d", "ZRANK z a", "ZRANK z d", "ZREVRANK z a", "ZREVRANK z d", "ZRANK z nope",
		"ZRANK nokey a", "ZRANK z c WITHSCORE", "ZREVRANK z a withscore", "ZRANK z nope WITHSCORE",
		"ZRANK nokey a WITHSCORE", "ZRANK z c withscores", "ZRANK z c withscore x", "ZRANK z",
	)
	add("zrange by rank",
		"ZADD z 1 a 2 b 3 c 4 d 5 e", "ZRANGE z 0 -1", "ZRANGE z 1 2 WITHSCORES", "ZRANGE z -2 -1",
		"ZRANGE z -100 100", "ZRANGE z 3 1", "ZRANGE z 5 10", "ZRANGE z -1 -2", "ZRANGE z 0 -1 REV",
		"ZRANGE z 0 1 REV WITHSCORES", "ZREVRANGE z 0 1", "ZREVRANGE z 0 -1 WITHSCORES", "ZREVRANGE z -1 -1",
		"ZRANGE nokey 0 -1", "ZRANGE z x 1", "ZRANGE nokey a b", "ZRANGE z 0 -1 LIMIT 0 1",
		"ZRANGE nokey 0 1 LIMIT 0 1", "ZRANGE z 0 1 REV REV", "ZREVRANGE z 0 1 REV", "ZRANGE z 0 1 foo",
		"ZRANGE z 0 1 LIMIT 0", "ZRANGE z 0 -9223372036854775808", "ZRANGE z -9223372036854775808 9223372036854775807",
		"ZRANGE z 0", "ZREVRANGE z 0",
	)
	add("zrange by score",
		"ZADD z 1 a 2 b 3 c 4 d 5 e", "ZRANGEBYSCORE z -inf +inf", "ZRANGEBYSCORE z (1 3", "ZRANGEBYSCORE z (1 (3",
		"ZRANGEBYSCORE z 2 2 WITHSCORES", "ZRANGEBYSCORE z (2 2", "ZRANGEBYSCORE z 3 1", `ZRANGEBYSCORE z "" ""`,
		"ZRANGEBYSCORE z ( 3", `ZRANGEBYSCORE z " 1" 3`, `ZRANGEBYSCORE z "1 " 3`, "ZRANGEBYSCORE z 1e400 inf",
		"ZRANGEBYSCORE z -1e400 2", "ZRANGEBYSCORE z nan 2", "ZRANGEBYSCORE z 0x1 0x3", "ZRANGEBYSCORE z x 1",
		"ZRANGEBYSCORE z -inf +inf LIMIT 1 2", "ZRANGEBYSCORE z -inf +inf LIMIT 1 -1", "ZRANGEBYSCORE z -inf +inf LIMIT -1 2",
		"ZRANGEBYSCORE z -inf +inf LIMIT 5 1", "ZRANGEBYSCORE z -inf +inf LIMIT 0 0", "ZRANGEBYSCORE z -inf 3 LIMIT 2 5",
		"ZRANGEBYSCORE z -inf +inf WITHSCORES LIMIT 1 2", "ZRANGEBYSCORE z -inf +inf LIMIT x 2", "ZRANGEBYSCORE z 0 1 REV",
		"ZREVRANGEBYSCORE z +inf -inf", "ZREVRANGEBYSCORE z 4 (2 WITHSCORES", "ZREVRANGEBYSCORE z -inf +inf",
		"ZREVRANGEBYSCORE z +inf -inf LIMIT 1 2", "ZRANGE z -inf +inf BYSCORE", "ZRANGE z (4 2 BYSCORE REV",
		"ZRANGE z 2 4 BYSCORE LIMIT 1 1 WITHSCORES", "ZRANGE z 0 1 BYSCORE BYLEX", "ZRANGE z 0 1 LIMIT x 1 BYSCORE",
		"ZRANGEBYSCORE nokey 0 1", "ZRANGEBYSCORE nokey x 1",
	)
	add("zrange by lex",
		"ZADD z 0 a 0 b 0 c 0 d 0 e", "ZRANGEBYLEX z - +", "ZRANGEBYLEX z [b (d", "ZRANGEBYLEX z (b [d",
		"ZRANGEBYLEX z + -", "ZRANGEBYLEX z - -", "ZRANGEBYLEX z [ (c", "ZRANGEBYLEX z (c (c", "ZRANGEBYLEX z [c [c",
		`ZRANGEBYLEX z "" +`, "ZRANGEBYLEX z -x +", "ZRANGEBYLEX z a +", "ZRANGEBYLEX z - + LIMIT 1 2",
		"ZRANGEBYLEX z - + LIMIT -1 2", "ZRANGEBYLEX z - + WITHSCORES", "ZREVRANGEBYLEX z + -",
		"ZREVRANGEBYLEX z (d - LIMIT 1 5", "ZRANGE z [b [d BYLEX", "ZRANGE z [d [b BYLEX REV",
		"ZRANGE z a b BYLEX WITHSCORES", "ZLEXCOUNT z - +", "ZLEXCOUNT z [b (d", "ZLEXCOUNT z + -",
		"ZLEXCOUNT z x +", "ZLEXCOUNT nokey - +", `ZADD z 0 "" 0 "a\x00"`, "ZRANGEBYLEX z - (b", `ZRANGEBYLEX z "[" "[a"`,
	)
	add("zcount",
		"ZADD z 1 a 2 b 3 c 4 d 5 e", "ZCOUNT z -inf +inf", "ZCOUNT z (1 3", "ZCOUNT z 3 1", "ZCOUNT z 6 10",
		"ZCOUNT z (5 +inf", "ZCOUNT z x 1", "ZCOUNT nokey 0 1", "ZCOUNT nokey x 1",
	)
	add("zrangestore",
		"ZADD z 1 a 2 b 3 c 4 d 5 e", "ZRANGESTORE d z 0 1", "ZRANGE d 0 -1 WITHSCORES",
		"ZRANGESTORE d z 2 4 BYSCORE REV", "ZRANGESTORE d z (4 2 BYSCORE REV", "ZRANGE d 0 -1 WITHSCORES",
		"ZRANGESTORE d z [b [c BYLEX", "ZRANGESTORE d z 0 1 WITHSCORES", "EXPIRE d 100", "ZRANGESTORE d z 0 0",
		"TTL d", "ZRANGESTORE d z 10 20", "EXISTS d", "SET d x", "ZRANGESTORE d nokey 0 1", "EXISTS d",
		"SET str v", "ZRANGESTORE d str 0 1", "ZRANGESTORE z z 1 2", "ZRANGE z 0 -1 WITHSCORES", "ZRANGESTORE d z",
	)
	add("zremrange",
		"ZADD z 1 a 2 b 3 c 4 d 5 e", "ZREMRANGEBYRANK z 0 0", "ZREMRANGEBYRANK z -1 -1", "ZREMRANGEBYRANK z 5 10",
		"ZREMRANGEBYRANK z 2 1", "ZRANGE z 0 -1", "ZREMRANGEBYSCORE z (2 3", "ZREMRANGEBYSCORE z 10 20", "ZRANGE z 0 -1",
		"ZADD l 0 a 0 b 0 c", "ZREMRANGEBYLEX l [a (c", "ZRANGE l 0 -1", "ZREMRANGEBYLEX l - +", "EXISTS l",
		"ZREMRANGEBYRANK z 0 -1", "EXISTS z", "ZREMRANGEBYRANK z x 1", "ZREMRANGEBYSCORE z x 1", "ZREMRANGEBYLEX z x 1",
		"ZREMRANGEBYRANK nokey 0 1", "ZREMRANGEBYSCORE nokey 0 1", "ZREMRANGEBYLEX nokey - +",
	)
	add("zpopmin zpopmax",
		"ZADD z 1 a 2 b 3 c 4 d 5 e", "ZPOPMIN z", "ZPOPMAX z", "ZPOPMIN z 2", "ZPOPMIN z 0", "ZPOPMIN z -1",
		"ZPOPMIN z x", "ZPOPMIN z 1 2", "ZPOPMIN nokey", "ZPOPMIN nokey 3", "ZPOPMAX z 100", "EXISTS z",
		"SET str v", "ZPOPMIN str", "ZPOPMIN str 0", "ZPOPMIN str -1", "ZPOPMAX",
	)
	add("zset wrong type and ttl",
		"SET s v", "ZADD s 1 a", "ZINCRBY s 1 a", "ZREM s a", "ZCARD s", "ZSCORE s a", "ZMSCORE s a", "ZRANK s a",
		"ZRANK s a WITHSCORE", "ZCOUNT s 0 1", "ZLEXCOUNT s - +", "ZRANGE s 0 1", "ZRANGEBYSCORE s 0 1",
		"ZRANGEBYLEX s - +", "ZREMRANGEBYRANK s 0 1", "ZPOPMAX s", "ZADD s x a", "ZADD s XX 1 a",
		"ZADD k 1 a", "GET k", "SADD k x", "TYPE k", "~scan TYPE zset", "EXPIRE k 100", "ZADD k 2 b", "TTL k",
		"ZADD gone 1 a", "PEXPIREAT gone 1", "ZCARD gone", "ZSCORE gone a", "ZADD gone 2 b", "TTL gone",
	)
	many := "ZADD big"
	for i := range 300 {
		many += fmt.Sprintf(" %d m%03d", i%50, i)
	}
	add("zset many members", many, "ZCARD big", "ZRANGE big 0 -1 WITHSCORES", "ZRANGE big 100 110 REV",
		"ZRANGEBYSCORE big (10 20 LIMIT 3 7", "ZREVRANGEBYSCORE big 40 (30 WITHSCORES LIMIT 2 4",
		"ZRANGEBYSCORE big -inf +inf LIMIT -1 2", "ZRANGEBYSCORE big -inf +inf LIMIT 297 -5",
		"ZRANK big m150", "ZREVRANK big m150 WITHSCORE", "ZCOUNT big 10 20", "ZREMRANGEBYSCORE big 0 (5",
		"ZREMRANGEBYRANK big 10 19", "ZPOPMAX big 3", "ZINCRBY big 100 m000", "ZRANGE big -2 -1 WITHSCORES",
		"ZRANGESTORE out big 0 9", "ZRANGE out 0 -1 WITHSCORES", "ZCARD big",
	)
}
