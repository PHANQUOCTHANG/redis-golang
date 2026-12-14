package compat

import "fmt"

func init() {
	add("list push pop",
		"RPUSH l a b c", "LPUSH l z y", "LRANGE l 0 -1", "LLEN l", "LPOP l", "RPOP l", "LPOP l 2", "RPOP l 0",
		"RPOP l 5", "EXISTS l", "LPOP l", "LPOP l 2", "RPOP l 0", "LLEN l", "LPOP l -1", "LPOP l x", "LPOP l 1 2",
		"LPUSHX l a", "RPUSHX l a", "RPUSH l a", "LPUSHX l b c", "RPUSHX l d", "LRANGE l 0 -1", "LPUSH", "LPUSH l",
		"RPUSH l", "LPOP", "LLEN",
	)
	add("list range index set",
		"RPUSH l a b c d e", "LRANGE l 0 -1", "LRANGE l -2 100", "LRANGE l -100 1", "LRANGE l 3 1", "LRANGE l 5 10",
		"LRANGE l -1 -2", "LRANGE l x 1", "LRANGE l 0 x", "LRANGE nokey 0 -1", "LRANGE nokey x 1",
		"LINDEX l 0", "LINDEX l -1", "LINDEX l 5", "LINDEX l -6", "LINDEX l x", "LINDEX nokey x", "LINDEX nokey 0",
		"LSET l 0 A", "LSET l -1 E", "LSET l 5 x", "LSET l x v", "LSET nokey 0 v", "LSET nokey x v", "LRANGE l 0 -1",
	)
	add("list insert rem trim",
		"RPUSH l a b a c a", "LINSERT l BEFORE a x", "LINSERT l after c y", "LINSERT l AFTER nope v",
		"LINSERT l MIDDLE a v", "LINSERT nokey BEFORE a v", "LINSERT nokey MIDDLE a v", "LRANGE l 0 -1",
		"LREM l -1 a", "LREM l 1 a", "LRANGE l 0 -1", "LREM l 0 a", "LREM l 0 nope", "LREM l x a", "LREM nokey 1 a",
		"LRANGE l 0 -1", "LTRIM l 1 -1", "LRANGE l 0 -1", "LTRIM l 0 0", "LRANGE l 0 -1", "LTRIM l 5 10", "EXISTS l",
		"LTRIM nokey 0 1", "LTRIM l x 1", "RPUSH m 1 2 3", "LREM m 0 1", "LREM m 0 2", "LREM m 0 3", "EXISTS m",
	)
	add("lpos",
		"RPUSH l a b a c a", "LPOS l a", "LPOS l a RANK 2", "LPOS l a RANK -1", "LPOS l a RANK -3", "LPOS l a RANK 4",
		"LPOS l a COUNT 0", "LPOS l a COUNT 2", "LPOS l a COUNT 2 RANK -1", "LPOS l a COUNT 0 MAXLEN 3",
		"LPOS l a RANK -1 MAXLEN 2", "LPOS l zz", "LPOS l zz COUNT 1", "LPOS l a RANK 0", "LPOS l a COUNT -1",
		"LPOS l a COUNT x", "LPOS l a MAXLEN -1", "LPOS l a MAXLEN x", "LPOS l a RANK x", "LPOS l a RANK",
		"LPOS l a FOO 1", "LPOS l a RANK -9223372036854775808", "LPOS l a RANK 9223372036854775807",
		"LPOS nokey a", "LPOS nokey a COUNT 0", "LPOS nokey a RANK 0",
	)
	add("lmove rpoplpush",
		"RPUSH src 1 2 3", "LMOVE src dst LEFT RIGHT", "LMOVE src src RIGHT LEFT", "LRANGE src 0 -1",
		"RPOPLPUSH src dst", "RPOPLPUSH src dst", "EXISTS src", "LRANGE dst 0 -1", "LMOVE nokey dst LEFT LEFT",
		"LMOVE dst x UP LEFT", "LMOVE dst x left right", "LRANGE x 0 -1", "SET str v",
		"LMOVE dst str LEFT LEFT", "LLEN dst", "LMOVE nokey str LEFT LEFT", "RPOPLPUSH str dst", "RPOPLPUSH",
	)
	add("list wrong type and ttl",
		"SET s v", "LPUSH s a", "RPUSH s a", "LPUSHX s a", "LPOP s", "RPOP s 1", "LLEN s", "LINDEX s 0",
		"LSET s 0 v", "LRANGE s 0 1", "LTRIM s 0 1", "LREM s 0 v", "LINSERT s BEFORE a b", "LPOS s a",
		"RPUSH l a", "GET l", "INCR l", "TYPE l", "~scan TYPE list", "EXPIRE l 100", "RPUSH l b", "TTL l",
		"RPUSH gone a", "PEXPIREAT gone 1", "LLEN gone", "LPUSHX gone x", "EXISTS gone",
	)
	many := "RPUSH big"
	for i := range 1000 {
		many += fmt.Sprintf(" %d", i)
	}
	add("list many elements", many, "LLEN big", "LINDEX big 500", "LINDEX big -129", "LRANGE big 120 140",
		"LPOS big 999", "LINSERT big BEFORE 640 x", "LINDEX big 640", "LREM big 0 x", "LTRIM big 100 899",
		"LRANGE big 0 3", "LRANGE big -3 -1", "LPOP big 130", "LLEN big", "LINDEX big 0",
	)
}
