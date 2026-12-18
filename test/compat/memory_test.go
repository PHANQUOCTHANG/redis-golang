package compat

// MEMORY USAGE sizes are estimates of the Go heap, so only the replies
// that do not depend on them are compared: missing keys and errors.
func init() {
	add("memory usage",
		"MEMORY USAGE nokey", "MEMORY USAGE nokey SAMPLES 0", "SET k v", "~any MEMORY USAGE k",
		"MEMORY USAGE k SAMPLES", "MEMORY USAGE k SAMPLES -1", "MEMORY USAGE k SAMPLES x", "MEMORY USAGE k FOO 1",
		"MEMORY USAGE", "MEMORY", "MEMORY FOO", "MEMORY HELP x",
	)
}
