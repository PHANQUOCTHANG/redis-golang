package compat

func init() {
	add("info sections",
		"~any INFO", "INFO nosuchsection", "~any INFO keyspace", "~any INFO STATS memory",
	)
	add("slowlog",
		"CONFIG SET slowlog-log-slower-than -1", "SLOWLOG RESET", "SLOWLOG LEN", "SLOWLOG GET", "SLOWLOG GET 0",
		"SLOWLOG GET -1", "SLOWLOG GET -2", "SLOWLOG GET x", "SLOWLOG GET 1 2", "SLOWLOG LEN x", "SLOWLOG FOO",
		"SLOWLOG", "CONFIG SET slowlog-log-slower-than -2", "CONFIG SET slowlog-max-len -1",
		"~pairs CONFIG GET slowlog-log-slower-than slowlog-max-len", "CONFIG SET slowlog-log-slower-than 10000",
		"CONFIG RESETSTAT", "CONFIG RESETSTAT x",
	)
}
