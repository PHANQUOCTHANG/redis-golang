package compat

// One connection: a blocking command either finds data or times out
// (short timeouts). Waking up blocked clients is checked by the
// integration tests.
func init() {
	add("blocking pops served at once",
		"RPUSH b x y z", "BLPOP a b 0", "BRPOP a b 1", "BLPOP b 0.5", "EXISTS b",
		"RPUSH s 1 2", "BLMOVE s d LEFT RIGHT 0", "BRPOPLPUSH s d 0", "LRANGE d 0 -1", "EXISTS s",
	)
	add("blocking timeouts",
		"BLPOP q 0.01", "BRPOP q r 0.01", "BLMOVE q d LEFT LEFT 0.01", "BRPOPLPUSH q d 0.01",
	)
	add("blocking errors",
		"BLPOP q", "BLPOP q abc", "BLPOP q -1", "BLPOP q -0.5", "BLPOP q 1e300", "BLPOP q inf", "BLPOP q nan",
		"BLMOVE a b UP LEFT 0", "BLMOVE a b LEFT LEFT x", "BLMOVE a b LEFT", "BRPOPLPUSH a b", "BRPOPLPUSH a b -1",
		"SET str v", "BLPOP str 0", "RPUSH l x", "BLPOP str l 0", "BLMOVE str l LEFT LEFT 0",
		"BLMOVE l str LEFT LEFT 0", "LLEN l",
	)
	add("blocking inside multi",
		"MULTI", "BLPOP q 0", "BRPOP q 0", "BLMOVE q d LEFT LEFT 0", "BRPOPLPUSH q d 0",
		"RPUSH q x", "BLPOP q 0", "EXEC",
	)
}
