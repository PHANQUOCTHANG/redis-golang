package compat

import "fmt"

func init() {
	add("del exists type",
		"MSET a 1 b 2 c 3", "EXISTS a", "EXISTS a a a", "EXISTS a nokey b", "DEL a a", "DEL a", "DEL b c nokey",
		"EXISTS b", "SET a 1", "UNLINK a nokey", "TYPE a", "SET a 1", "TYPE a", "TYPE nokey", "DEL", "EXISTS", "UNLINK",
		"TYPE", "TYPE a b",
	)
	add("rename",
		"SET a 1", "RENAME a b", "GET a", "GET b", "RENAME b b", "RENAMENX b b", "RENAME nokey x", "RENAMENX nokey x",
		"RENAME nokey nokey", "SET c 3", "RENAMENX b c", "GET b", "RENAME b c", "GET c", "EXISTS b",
		"SET t v EX 100", "RENAME t t2", "TTL t2", "TTL t", "SET u v", "SET w x EX 100", "RENAME u w", "TTL w",
		"SET e v PXAT 1", "RENAME e f", "RENAME", "RENAME a",
	)
	add("dbsize flush select",
		"DBSIZE", "MSET a 1 b 2", "DBSIZE", "SELECT 3", "DBSIZE", "SET a x", "GET a", "SELECT 0", "GET a",
		"FLUSHDB", "DBSIZE", "SELECT 3", "DBSIZE", "FLUSHDB ASYNC", "DBSIZE", "SET x 1", "SELECT 0", "FLUSHALL SYNC",
		"SELECT 3", "DBSIZE", "FLUSHDB foo", "FLUSHALL foo bar", "FLUSHDB a b", "FLUSHALL async", "DBSIZE x",
		"SELECT 16", "SELECT -1", "SELECT x", "SELECT 99999999999",
	)
	add("randomkey",
		"RANDOMKEY", "SET only v", "RANDOMKEY", "SET gone v PXAT 1", "SET gone2 v PXAT 1", "RANDOMKEY", "RANDOMKEY",
		"RANDOMKEY", "~any DBSIZE", "RANDOMKEY x",
	)
	add("keys and glob patterns",
		`MSET hello 1 hallo 2 hxllo 3 hllo 4 heeeello 5 "h*llo" 6 "a]" 7 "a-" 8 "]" 9 user:1:name 10 user:22:name 11 "" 12 "a\\b" 13 "x\x00y" 14`,
		"~sort KEYS *", "~sort KEYS h?llo", "~sort KEYS h*llo", "~sort KEYS h[ae]llo", "~sort KEYS h[^e]llo",
		"~sort KEYS h[a-b]llo", "~sort KEYS h[b-a]llo", `~sort KEYS h\*llo`, "~sort KEYS user:*:name", "~sort KEYS user:?:name",
		"~sort KEYS [a-]", "~sort KEYS [abc", "~sort KEYS a[", `~sort KEYS [\]]`, "~sort KEYS **", "~sort KEYS a*",
		`~sort KEYS "a\\b"`, `~sort KEYS "a\\\\b"`, `~sort KEYS "x*y"`, `~sort KEYS ""`, "~sort KEYS nomatch*",
		"SET gone v PXAT 1", "~sort KEYS g*", "KEYS",
	)
	add("scan",
		"MSET a 1 b 2 c 3 user:1 x user:2 y", "~scan", "~scan MATCH user:*", "~scan COUNT 1", "~scan MATCH * COUNT 2",
		"~scan TYPE string", "~scan TYPE STRING", "~scan TYPE list", "~scan TYPE nope", "SET gone v PXAT 1", "~scan",
		"SCAN 0 COUNT 0", "SCAN 0 COUNT -1", "SCAN 0 COUNT abc", "SCAN abc", "SCAN -1", "SCAN 18446744073709551616",
		"SCAN 0 MATCH", "SCAN 0 FOO bar", "SCAN",
	)
	many := "MSET"
	for i := range 500 {
		many += fmt.Sprintf(" key:%d %d", i, i)
	}
	add("scan many keys", many, "~scan", "~scan COUNT 7", "~scan MATCH key:1*", "~scan COUNT 1000", "DBSIZE")

	// Containers: small ones are listpacks in Redis (one reply), large ones
	// hashtables (several); here always a dict. Only the union is compared.
	bigHash, bigSet, bigZSet := "HSET bh", "SADD bs", "ZADD bz"
	for i := range 300 {
		bigHash += fmt.Sprintf(" f%d v%d", i, i)
		bigSet += fmt.Sprintf(" m%d", i)
		bigZSet += fmt.Sprintf(" %d.5 m%d", i, i)
	}
	add("hscan sscan zscan",
		"HSET h a 1 b 2 c 3 ab 4", "~scan HSCAN h 0", "~scan HSCAN h 0 MATCH a*", "~scan HSCAN h 0 NOVALUES",
		"~scan HSCAN h 0 COUNT 1 MATCH a* NOVALUES", "~scan HSCAN nokey 0",
		"SADD s x y z xy", "~scan SSCAN s 0", "~scan SSCAN s 0 MATCH x*", "~scan SSCAN s 0 COUNT 2",
		"ZADD z 1 a 2.5 b -inf c 1e20 d", "~scan ZSCAN z 0", "~scan ZSCAN z 0 MATCH [ab]",
		bigHash, bigSet, bigZSet,
		"~scan HSCAN bh 0", "~scan HSCAN bh 0 COUNT 7 MATCH f1*", "~scan HSCAN bh 0 NOVALUES",
		"~scan SSCAN bs 0", "~scan SSCAN bs 0 COUNT 3", "~scan ZSCAN bz 0", "~scan ZSCAN bz 0 MATCH m2?",
		"HSCAN h abc", "HSCAN h 0 COUNT 0", "HSCAN h 0 COUNT x", "HSCAN h 0 MATCH", "HSCAN h 0 TYPE string",
		"SSCAN s 0 NOVALUES", "ZSCAN z 0 NOVALUES", "HSCAN nokey 0 BOGUS", "HSCAN nokey abc",
		"SET str v", "HSCAN str 0", "SSCAN str 0", "ZSCAN str 0", "HSCAN h", "SSCAN s",
	)
}
