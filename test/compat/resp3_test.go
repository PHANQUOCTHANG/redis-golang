package compat

// RESP3 replies. Every script switches with HELLO 3 and goes back to RESP2
// at the end, so the following scripts keep RESP2.
func init() {
	add("resp3 data types",
		"~any HELLO 3",
		"HSET h f v", "HGETALL h", "HGETALL missing", "HKEYS h", "HVALS h",
		"SADD s a", "SMEMBERS s", "SMEMBERS missing", "SINTER s", "SUNION s missing", "SDIFF s", "SPOP missing 2",
		"SRANDMEMBER s 2", "SRANDMEMBER missing 2",
		"ZADD z 1.5 m 2 n 3 o", "ZSCORE z m", "ZSCORE z nope", "ZINCRBY z 1 n", "ZADD z INCR 1 m", "ZMSCORE z m nope",
		"ZRANGE z 0 -1 WITHSCORES", "ZRANGE z 0 -1", "ZRANGEBYSCORE z -inf +inf WITHSCORES", "ZREVRANGE z 0 0 WITHSCORES",
		"ZRANK z n WITHSCORE", "ZPOPMIN z", "ZPOPMAX z 1", "ZPOPMIN z 0", "ZPOPMIN missing 2",
		"GET missing", "MGET missing", "LPOP missing", "LPOP missing 2", "INCRBYFLOAT f 2.5", "HINCRBYFLOAT h n 1.5",
		"~any HELLO 2",
	)
	add("resp3 doubles",
		"~any HELLO 3",
		"ZADD z inf a -inf b 0 c 1e-5 d 123456789012345678 e 0.1 f",
		"ZSCORE z a", "ZSCORE z b", "ZSCORE z c", "ZSCORE z d", "ZSCORE z e", "ZSCORE z f",
		"ZINCRBY z inf a",
		"~any HELLO 2",
	)
	add("resp3 transactions and blocking",
		"~any HELLO 3",
		"SET k 1", "WATCH k", "SET k 2", "MULTI", "EXEC",
		"MULTI", "HSET h f v", "HGETALL h", "BLPOP q 0", "EXEC",
		"BLPOP q 0.01", "BLMOVE q d LEFT LEFT 0.01",
		"~any HELLO 2",
	)
	add("resp3 pubsub",
		"~any HELLO 3",
		"~replies=2 SUBSCRIBE a b", "PING", "SET k v", "GET k", "PUBSUB NUMSUB a b c",
		"~replies=2 UNSUBSCRIBE a b", "UNSUBSCRIBE",
		"~any HELLO 2",
	)
	add("hello and reset",
		"HELLO 3 AUTH default x SETNAME", "~any HELLO 3 AUTH default anything SETNAME app",
		"HELLO 4", "~any HELLO 2", "~any HELLO 3", "RESET", "GET missing", "RESET x",
		"MULTI", "RESET", "EXEC",
		// Command docs are not modelled: only an unknown name matches.
		"COMMAND DOCS nosuch", "~any HELLO 3", "COMMAND DOCS nosuch", "RESET",
	)
}

func init() {
	add("auth without requirepass",
		"AUTH", "AUTH pw", "AUTH default pw", "AUTH bob pw", "AUTH a b c",
	)
}
