package compat

// Scripts that change the configuration put it back at their end, since
// the servers are shared by every script.
func init() {
	add("config get",
		"~pairs CONFIG GET maxmemory maxmemory-policy maxmemory-samples lfu-log-factor lfu-decay-time",
		"~pairs CONFIG GET appendfsync dbfilename stop-writes-on-bgsave-error auto-aof-rewrite-percentage auto-aof-rewrite-min-size",
		"~pairs CONFIG GET databases requirepass appendfilename appenddirname aof-load-truncated",
		"CONFIG GET nosuchparameter", "CONFIG GET", "CONFIG", "CONFIG FOO",
	)
	add("config set errors",
		"CONFIG SET nosuch 1", "CONFIG SET maxmemory abc", "CONFIG SET maxmemory-policy nope",
		"CONFIG SET maxmemory-samples 0", "CONFIG SET maxmemory-samples 65", "CONFIG SET lfu-log-factor -1",
		"CONFIG SET maxmemory 1 maxmemory 2", "CONFIG SET databases 1", "CONFIG SET stop-writes-on-bgsave-error maybe",
		"CONFIG SET maxmemory", "CONFIG SET maxmemory 1 x", "~pairs CONFIG GET maxmemory",
	)
	add("config client-query-buffer-limit",
		"~pairs CONFIG GET client-query-buffer-limit", "CONFIG SET client-query-buffer-limit 1000",
		"CONFIG SET client-query-buffer-limit abc", "CONFIG SET client-query-buffer-limit 2mb",
		"~pairs CONFIG GET client-query-buffer-limit", "CONFIG SET client-query-buffer-limit 1gb",
	)
	add("config set maxmemory oom",
		"SET a 1", "CONFIG SET maxmemory 1", "SET b 2", "APPEND a x", "GET a", "LPOP nolist", "PING",
		"MULTI", "GET a", "EXEC", "CONFIG SET maxmemory 0", "SET b 2", "GET b",
	)
	add("config set lfu policy",
		"CONFIG SET maxmemory-policy allkeys-lfu", "SET f v", "OBJECT FREQ f", "GET f", "OBJECT FREQ f",
		"OBJECT IDLETIME f", "CONFIG SET maxmemory-policy noeviction", "~pairs CONFIG GET maxmemory-policy",
	)
}
