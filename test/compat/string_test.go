package compat

func init() {
	add("get/set basics",
		"GET k", "SET k v", "GET k", `SET k ""`, "GET k", `SET k "a\r\nb\x00c"`, "GET k",
		"SET k v extra", "SET k", "GET", "GET a b",
	)
	add("set options",
		"SET k v NX", "SET k v2 NX", "GET k", "SET k v3 XX", "GET k", "SET nokey v XX", "EXISTS nokey",
		"SET k v nx xx", "SET k v XX NX", "SET k v EX 10 PX 100", "SET k v EX 10 KEEPTTL", "SET k v KEEPTTL EX 10",
		"SET k v EX 10 EX 20", "TTL k", "SET k v NX NX", "SET k v GET GET",
		"SET k v EX", "SET k v PERSIST", "SET k v FOO",
		"SET k v ex 100", "TTL k", "SET k v2", "TTL k", "SET k v ex 100", "SET k v3 keepttl", "TTL k", "GET k",
		"SET k v px 100000", "~near=50 PTTL k",
		"SET k v exat 4102444800", "EXPIRETIME k", "SET k v pxat 4102444800123", "PEXPIRETIME k",
	)
	add("set expire errors",
		"SET k v EX 0", "SET k v EX -5", "SET k v PX 0", "SET k v EX abc", "SET k v EX 1.5", "SET k v EX 01",
		"SET k v EX 9223372036854775", "SET k v PX 9223372036854775807", "SET k v EXAT 0", "SET k v PXAT -1",
		"SET k v EX 9223372036854775807", "EXISTS k",
	)
	add("set expire in the past",
		"SET k v PXAT 1", "GET k", "EXISTS k", "SET k v EXAT 1 GET", "GET k",
	)
	add("set get",
		"SET k v GET", "SET k v2 GET", "SET k v3 NX GET", "GET k", "SET k v4 XX GET", "SET nokey v XX GET", "EXISTS nokey",
	)
	add("setnx msetnx mset mget",
		"SETNX a 1", "SETNX a 2", "GET a", "MSET a 1 b 2 c 3", "MGET a b c d", "MSET a", "MSET a 1 b",
		"MSETNX x 1 y 2", "MSETNX x 9 z 3", "MGET x y z", "MSET k1 v1 k1 v2", "GET k1", "MSETNX q", "MGET",
		"SET t v EX 100", "MSET t v2", "TTL t",
	)
	add("setex psetex",
		"SETEX k 100 v", "TTL k", "GET k", "PSETEX k 100000 v", "~near=50 PTTL k", "SETEX k 0 v", "PSETEX k 0 v",
		"SETEX k -1 v", "SETEX k abc v", "SETEX k 10", "SETEX k 9223372036854775 v",
	)
	add("getdel getex",
		"SET k v", "GETDEL k", "GETDEL k", "EXISTS k",
		"SET k v", "GETEX k", "GETEX k EX 100", "TTL k", "GETEX k PERSIST", "TTL k", "GETEX k PX 100000", "~near=50 PTTL k",
		"GETEX k EXAT 4102444800", "EXPIRETIME k", "GETEX k persist ex 5", "GETEX k EX 0", "GETEX k FOO", "GETEX k KEEPTTL",
		"GETEX k NX", "GETEX k EX 10 PX 10", "GETEX k EXAT 1", "EXISTS k", "GETEX nokey EX 10", "GETEX nokey EX 0", "GETEX nokey EX abc", "GETEX nokey FOO",
	)
	add("incr decr",
		"INCR n", "INCR n", "DECR n", "DECR n", "DECR n", "INCRBY n 10", "DECRBY n 3", "INCRBY n -100", "GET n",
		"INCRBY n abc", "INCRBY n 1.5", "INCRBY n 01", "INCRBY n +1", "INCRBY n", "DECRBY n -9223372036854775808",
		"SET n 9223372036854775807", "INCR n", "INCRBY n 0", "SET n -9223372036854775808", "DECR n", "DECRBY n 1",
		"SET n 01", "INCR n", "SET n \" 1\"", "INCR n", "SET n 1.0", "INCR n", `SET n ""`, "INCR n",
		"SET n 123456789012345678901", "INCR n", "SET n 10 EX 100", "INCR n", "TTL n",
	)
	add("incrbyfloat",
		"INCRBYFLOAT f 0.1", "INCRBYFLOAT f 0.2", "INCRBYFLOAT g 10.5", "INCRBYFLOAT g 0.1", "INCRBYFLOAT h 5.0e3",
		"INCRBYFLOAT h 1e-20", "SET i 1", "INCRBYFLOAT i 1.5", "INCRBYFLOAT i -2.5", "INCRBYFLOAT i inf",
		"INCRBYFLOAT i -inf", "INCRBYFLOAT i infinity", "INCRBYFLOAT i nan", `INCRBYFLOAT i " 1"`, `INCRBYFLOAT i "1 "`,
		"INCRBYFLOAT i 0x10", "INCRBYFLOAT i 0x1p3", "INCRBYFLOAT i 1_0", "INCRBYFLOAT i 0b1", "INCRBYFLOAT i +1",
		"INCRBYFLOAT i .5", "INCRBYFLOAT i 5.", "INCRBYFLOAT i 1e", "INCRBYFLOAT i abc", `INCRBYFLOAT i ""`,
		"INCRBYFLOAT j 1e308", "INCRBYFLOAT j 1e308", "INCRBYFLOAT j 1e5000", "INCRBYFLOAT j 1e-5000",
		"INCRBYFLOAT k 3.0000000000000000001", "INCRBYFLOAT l -0.0", "INCRBYFLOAT l -1e-20",
		"INCRBYFLOAT m 1.23456789012345678901234", "INCRBYFLOAT n 100", "SET s abc", "INCRBYFLOAT s 1",
		"SET big 123456789012345678", "INCRBYFLOAT big 1", "INCRBYFLOAT big 0.5", "SET e 1e3", "INCRBYFLOAT e 1",
		"INCRBYFLOAT p 1.7976931348623157e308", "INCRBYFLOAT p 1.7976931348623157e308",
		"SET t 1 EX 100", "INCRBYFLOAT t 1", "TTL t", "INCRBYFLOAT q -3.3", "INCRBYFLOAT q 1.1",
	)
	add("append strlen",
		"APPEND a hello", "APPEND a \" world\"", "GET a", "STRLEN a", "STRLEN nokey", `APPEND a ""`, "STRLEN a",
		"SET t v EX 100", "APPEND t x", "TTL t",
	)
	add("getrange",
		`SET s "Hello World"`, "GETRANGE s 0 4", "GETRANGE s -3 -1", "GETRANGE s -1 -3", "GETRANGE s 5 3",
		"GETRANGE s 0 100", "GETRANGE s -100 -50", "GETRANGE s 0 -100", "GETRANGE s -100 100", "GETRANGE s 10 10",
		"GETRANGE s 11 20", "GETRANGE nokey 0 5", "GETRANGE s 01 2", "GETRANGE s 0 x", `SET e ""`, "GETRANGE e 0 -1",
		"GETRANGE s 0 9223372036854775807", "GETRANGE s -9223372036854775808 -1",
	)
	add("setrange",
		`SET s "Hello World"`, "SETRANGE s 6 Redis", "GET s", "SETRANGE n2 5 x", "GET n2", `SETRANGE n3 3 ""`,
		"EXISTS n3", `SETRANGE s 3 ""`, "SETRANGE s -1 x", "SETRANGE s 536870911 xx", "SETRANGE s 536870912 x",
		"SETRANGE s x y", "SETRANGE s 20 end", "GET s", "SET t v EX 100", "SETRANGE t 0 w", "TTL t",
	)
}
