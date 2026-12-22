package compat

// Differences found by the random comparison, as short scripts.
func init() {
	add("found at random: huge setrange offset",
		"SET k hello", "SETRANGE k 9223372036854775807 v", `SETRANGE k 9223372036854775807 ""`,
		"SETRANGE missing 9223372036854775807 v", "SETRANGE k 536870911 vv", "GET k",
	)
	add("found at random: smove does not touch a destination that has the member",
		"SADD src m x", "SADD dst m", "WATCH dst", "SMOVE src dst m", "MULTI", "EXEC",
		"SADD src m", "WATCH src", "SMOVE src dst m", "MULTI", "EXEC",
	)
	add("found at random: negative zero",
		"ZADD z INCR -0 a", "ZSCORE z a", "ZADD z -0 b", "ZADD z 1 c", "ZADD z -0 c", "ZRANGE z 0 -1 WITHSCORES",
		"ZINCRBY z -0 d", "ZINCRBY z -0 d",
	)
	add("found at random: ltrim that removes nothing is a change, lrem range",
		"RPUSH l a", "WATCH l", "LTRIM l 0 -1", "MULTI", "EXEC", "LREM l -9223372036854775808 a", "LREM l -9223372036854775807 a",
	)
	add("found at random: errors",
		"EXEC x", "MULTI", "EXEC x", "EXEC", "PUBSUB CHANNELS * *",
		`NOSUCH "a\x00b" c`, `"NO\x00SUCH" a`, `CONFIG "a\x00b"`, `NOSUCH "a\r\nb"`,
	)
}
