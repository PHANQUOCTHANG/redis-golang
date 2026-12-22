package compat

// The reference has no replica, so only what a lone master answers is
// compared; internal/core tests the protocol between two servers.
// client-output-buffer-limit is left out: this server deliberately bounds
// normal clients too (core.DefaultConfig), where Redis does not.
func init() {
	add("replication commands",
		"REPLICAOF NO ONE", "SLAVEOF no one", "REPLICAOF localhost abc", "REPLICAOF localhost", "ROLE x",
		"WAIT 0 0", "WAIT 0 10", "WAIT 1 10", "WAIT -1 0", "WAIT x 0", "WAIT 1 x", "WAIT 1 -1", "WAIT 1",
		"MULTI", "SET k v", "WAIT 1 0", "EXEC",
		"REPLCONF listening-port x", "REPLCONF foo bar", "REPLCONF listening-port", "REPLCONF capa psync2",
		"~pairs CONFIG GET masterauth repl-timeout repl-ping-replica-period repl-backlog-size replicaof",
		"MULTI", "PSYNC ? -1", "EXEC",
	)
}
