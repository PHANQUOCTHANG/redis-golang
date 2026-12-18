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
