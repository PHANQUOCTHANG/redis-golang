package compat

import (
	"strconv"
	"strings"
)

// Redis stores small containers as listpacks; this server does not, so
// encodings are compared once a container passes Redis 7.4's listpack
// limits: a list over 8 KB, a hash over 512 fields, a set or sorted set
// over 128 members, or a hash, set or sorted set element over 64 bytes.
func init() {
	many := func(cmd, key string, n int, elem func(i int) string) string {
		parts := []string{cmd, key}
		for i := range n {
			parts = append(parts, elem(i))
		}
		return strings.Join(parts, " ")
	}
	long := strings.Repeat("x", 65)
	add("object encoding",
		"SET i 12345", "OBJECT ENCODING i", "SET n -9223372036854775808", "OBJECT ENCODING n",
		"SET big 9223372036854775808", "OBJECT ENCODING big", "SET lead 0123", "OBJECT ENCODING lead",
		"SET e "+strings.Repeat("a", 44), "OBJECT ENCODING e", "SET r "+strings.Repeat("a", 45), "OBJECT ENCODING r",
		many("RPUSH", "l", 1000, func(i int) string { return "element" + strconv.Itoa(i) }), "OBJECT ENCODING l",
		many("HSET", "h", 513, func(i int) string { return "f" + strconv.Itoa(i) + " v" }), "OBJECT ENCODING h",
		"HSET h2 f "+long, "OBJECT ENCODING h2",
		many("SADD", "s", 129, func(i int) string { return "m" + strconv.Itoa(i) }), "OBJECT ENCODING s",
		many("ZADD", "z", 129, func(i int) string { return strconv.Itoa(i) + " m" + strconv.Itoa(i) }), "OBJECT ENCODING z",
		"ZADD z2 1 "+long, "OBJECT ENCODING z2",
		"OBJECT ENCODING nokey", "OBJECT ENCODING", "OBJECT ENCODING a b", "OBJECT", "OBJECT FOO x",
	)
	// The reference runs with the default noeviction policy (LRU tracking).
	add("object idletime freq",
		"SET k v", "~near=1 OBJECT IDLETIME k", "OBJECT FREQ k", "OBJECT IDLETIME nokey", "OBJECT FREQ nokey",
		"OBJECT IDLETIME", "OBJECT FREQ a b", "OBJECT HELP x",
	)
}
