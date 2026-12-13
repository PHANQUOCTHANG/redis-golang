package compat

func init() {
	add("connection",
		"PING", "PING hi", "PING a b", "ECHO x", `ECHO ""`, "ECHO", "ECHO a b",
		"FOO", "foo a \"b c\"", "COMMAND nope", "COMMAND DOCS x", "COMMAND COUNT x", "COMMAND GETKEYS get k",
		"COMMAND GETKEYS mset a 1 b 2", "COMMAND GETKEYS ping", "COMMAND GETKEYS nope x", "COMMAND GETKEYS get",
		"HELLO x", "HELLO 1", "HELLO 4", "HELLO 2 BOGUS", "HELLO 2 AUTH default", "HELLO 2 AUTH bob pw",
		"HELLO 2 SETNAME \"a b\"", "~any HELLO", "~any HELLO 2 SETNAME ok",
	)
}
