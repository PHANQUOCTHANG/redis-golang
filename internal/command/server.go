package command

// Server commands: COMMAND.

func registerServer(r *Registry) {
	r.Register(&Command{
		Name:  "command",
		Arity: -1,
		// Full command introspection is not implemented: plain COMMAND
		// returns an empty list.
		Handler: func(c *Client, _ [][]byte) { c.Reply.ArrayHeader(0) },
		Subcommands: map[string]*Command{
			// redis-cli 7 sends COMMAND DOCS on connect to build its hints;
			// an empty reply makes it fall back to its built-in help.
			"docs": {Name: "docs", Arity: -2, Handler: func(c *Client, _ [][]byte) { c.Reply.ArrayHeader(0) }},
			"count": {Name: "count", Arity: 2, Handler: func(c *Client, _ [][]byte) {
				c.Reply.Integer(int64(r.Len()))
			}},
			"help": {Name: "help", Arity: 2, Handler: commandHelp},
		},
	})
}

func commandHelp(c *Client, _ [][]byte) {
	lines := []string{
		"COMMAND <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
		"(no subcommand)",
		"    Return an empty list (command details are not implemented).",
		"COUNT",
		"    Return the total number of commands in this Redis server.",
		"DOCS [<command-name> ...]",
		"    Return an empty list (command docs are not implemented).",
		"HELP",
		"    Print this help.",
	}
	c.Reply.ArrayHeader(len(lines))
	for _, l := range lines {
		c.Reply.SimpleString(l)
	}
}
