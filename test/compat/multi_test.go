package compat

// Every script must leave the transaction (EXEC or DISCARD): the next one
// starts with SELECT and FLUSHALL, which would otherwise be queued.
func init() {
	add("multi exec",
		"MULTI", "SET k 1", "INCR k", "GET k", "LPUSH k x", "INCR k", "EXEC", "GET k",
		"MULTI", "EXEC",
		"MULTI", "SELECT 3", "SET k 3", "EXEC", "GET k", "SELECT 0", "GET k",
	)
	add("multi errors",
		"EXEC", "DISCARD",
		"MULTI", "MULTI", "SET a 1", "EXEC", "GET a",
		"MULTI", "SET b 1", "DISCARD", "GET b", "DISCARD",
	)
	add("multi queuing errors abort",
		"MULTI", "SET a 1", "NOSUCH x", "GET", "SET b 2", "EXEC", "MGET a b",
		"MULTI", "SET a 1", "SET a", "EXEC", "EXISTS a",
	)
	add("multi arity of control commands",
		"MULTI a", "MULTI", "EXEC x", "DISCARD x", "EXEC",
	)
}

func init() {
	add("watch",
		"WATCH", "UNWATCH x",
		"SET k 1", "WATCH k", "SET k 2", "MULTI", "SET k 3", "EXEC", "GET k",
		"WATCH k", "MULTI", "SET k 3", "EXEC", "GET k",
		"WATCH k missing", "DEL missing", "SADD s a", "MULTI", "EXEC",
		"WATCH k", "UNWATCH", "SET k 4", "MULTI", "EXEC",
		"WATCH k", "MULTI", "DISCARD", "SET k 5", "MULTI", "EXEC",
		"MULTI", "WATCH k", "SET k 6", "EXEC", "GET k",
		"MULTI", "UNWATCH", "EXEC",
	)
	add("watch in-place changes",
		"RPUSH l a", "WATCH l", "RPUSH l b", "MULTI", "EXEC",
		"HSET h f 1", "WATCH h", "HSET h f 1", "MULTI", "EXEC",
		"SADD s m", "WATCH s", "SADD s m", "MULTI", "EXEC",
		"WATCH s", "SREM s nope", "MULTI", "EXEC",
		"WATCH s", "EXPIRE s 100", "MULTI", "EXEC",
		"WATCH h", "SELECT 1", "HSET h f 2", "SELECT 0", "MULTI", "EXEC",
	)
	add("watch flush",
		"SET k 1", "WATCH k", "FLUSHDB", "MULTI", "EXEC",
		"WATCH missing", "FLUSHALL", "MULTI", "EXEC",
	)
}
