package compat

// RESET leaves the connection unauthenticated once a password is set, so
// one connection can test what is refused before AUTH. The script ends by
// authenticating and removing the password: the next scripts share the
// connection.
func init() {
	add("noauth",
		"CONFIG SET requirepass secret", "PING", "RESET",
		"PING", "GET k", "SET k v", "CONFIG GET requirepass", "INFO", "CLIENT ID", "SELECT 1", "MULTI", "EXEC",
		"GET", "NOSUCHCOMMAND", "SUBSCRIBE ch", "HELLO", "HELLO 3", "HELLO 2 AUTH default wrong",
		"AUTH wrong", "AUTH default wrong", "AUTH bob secret", "AUTH a b c", "AUTH",
		"AUTH secret", "SET k v", "GET k", "RESET", "GET k",
		"~any HELLO 2 AUTH default secret", "GET k", "RESET", "AUTH default secret",
		"MULTI", "SET k 2", "CONFIG SET requirepass other", "EXEC", "GET k",
		"RESET", "SET k 3", "AUTH other", "CONFIG SET requirepass \"\"", "RESET", "GET k",
	)
}
