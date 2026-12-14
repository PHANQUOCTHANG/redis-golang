package compat

import "fmt"

func init() {
	add("sadd srem sismember",
		"SADD s a b a", "SADD s b c", "~sort SMEMBERS s", "SCARD s", "SCARD nokey", "SISMEMBER s a",
		"SISMEMBER s z", "SISMEMBER nokey a", "SMISMEMBER s a z c", "SMISMEMBER nokey a", "SREM s a z a",
		"SREM nokey a", "SMEMBERS nokey", "SREM s b c", "EXISTS s", "SADD", "SADD s", "SREM s", "SMISMEMBER s",
		"SISMEMBER s", "SCARD", `SADD bin "\x00" "a b" ""`, `SISMEMBER bin ""`, `~sort SMEMBERS bin`,
	)
	add("spop srandmember",
		"SPOP nokey", "SPOP nokey 2", "SRANDMEMBER nokey", "SRANDMEMBER nokey 5", "SRANDMEMBER nokey -5",
		"SADD s a b c", "SPOP s 0", "SPOP s -1", "SPOP s x", "SPOP s 1 2", "SRANDMEMBER s 0", "SRANDMEMBER s x",
		"SRANDMEMBER s 1 2", "SRANDMEMBER s -9223372036854775808", "~sort SRANDMEMBER s 3",
		"~sort SRANDMEMBER s 100", "~sort SRANDMEMBER s 9223372036854775807", "~any SRANDMEMBER s",
		"~any SRANDMEMBER s 2", "~any SRANDMEMBER s -4", "SCARD s", "~any SPOP s", "SCARD s",
		"~sort SPOP s 10", "EXISTS s", "SADD one x", "SPOP one", "EXISTS one", "SPOP", "SRANDMEMBER",
	)
	add("smove",
		"SADD src x y", "SMOVE src dst x", "SMOVE src dst nope", "SMOVE src src y", "SMOVE src src nope",
		"SMOVE nokey dst x", "SMOVE src dst y", "EXISTS src", "~sort SMEMBERS dst", "SET str v",
		"SMOVE dst str x", "SMOVE nokey str x", "SMOVE str dst x", "SISMEMBER dst x", "SMOVE dst dst x",
		"SADD dst x", "SMOVE dst newdst x", "TYPE newdst", "SMOVE a b",
	)
	add("sinter sunion sdiff",
		"SADD a 1 2 3 4", "SADD b 3 4 5", "SADD c 4 5 6", "~sort SINTER a b", "~sort SINTER a b c",
		"SINTER a nokey", "SINTER nokey a", "~sort SINTER a", "~sort SUNION a c nokey", "~sort SUNION nokey",
		"~sort SDIFF a b", "~sort SDIFF a b c nokey", "SDIFF nokey a", "SDIFF a a", "~sort SDIFF a nokey",
		"SET str v", "SINTER a str", "SINTER nokey str", "SUNION a str", "SDIFF a str", "SDIFF nokey str",
		"SINTER", "SUNION", "SDIFF",
	)
	add("store forms",
		"SADD a 1 2 3 4", "SADD b 3 4 5", "SINTERSTORE d a b", "~sort SMEMBERS d", "SUNIONSTORE u a b",
		"SCARD u", "SDIFFSTORE x a b", "~sort SMEMBERS x", "SET str v", "SUNIONSTORE str a", "TYPE str",
		"EXPIRE d 100", "SINTERSTORE d a b", "TTL d", "SINTERSTORE d a nokey", "EXISTS d",
		"SDIFFSTORE u a a", "EXISTS u", "SET s2 v", "SINTERSTORE d a s2", "SINTERSTORE d nokey s2",
		"SINTERSTORE d", "SUNIONSTORE d", "SDIFFSTORE d", "SINTERSTORE a a b", "~sort SMEMBERS a",
	)
	add("set wrong type and ttl",
		"SET s v", "SADD s a", "SREM s a", "SMEMBERS s", "SISMEMBER s a", "SMISMEMBER s a", "SCARD s",
		"SPOP s", "SPOP s 1", "SRANDMEMBER s", "SRANDMEMBER s -1", "SADD k a", "GET k", "LPUSH k x",
		"HSET k f v", "TYPE k", "~scan TYPE set", "EXPIRE k 100", "SADD k b", "TTL k", "SADD gone a",
		"PEXPIREAT gone 1", "SCARD gone", "SISMEMBER gone a", "SADD gone b", "TTL gone",
	)
	many := "SADD big"
	for i := range 600 {
		many += fmt.Sprintf(" m%d", i)
	}
	add("set many members", many, "SCARD big", "SISMEMBER big m599", "~sort SMEMBERS big",
		"SADD small m1 m2 nope", "~sort SINTER big small", "SINTERSTORE r small big", "~sort SDIFF small big",
		"SUNIONSTORE all big small", "SCARD all", "~sort SPOP big 1000", "EXISTS big",
	)
}
