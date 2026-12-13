package command

// Server commands: COMMAND.

func registerServer(r *Registry) {
	meta := Flags(FlagLoading | FlagStale)
	r.Register(&Command{
		Name: "command", Arity: -1, Flags: meta,
		Handler: func(c *Client, _ [][]byte) { commandInfo(c, r.All()) },
		Subcommands: map[string]*Command{
			"info": {Name: "info", Arity: -2, Flags: meta, Handler: func(c *Client, args [][]byte) {
				if len(args) == 2 {
					commandInfo(c, r.All())
					return
				}
				cmds := make([]*Command, len(args)-2)
				for i, name := range args[2:] {
					cmds[i] = r.Lookup(name) // nil prints as a null entry
				}
				commandInfo(c, cmds)
			}},
			// redis-cli 7 sends COMMAND DOCS on connect to build its hints;
			// an empty reply makes it fall back to its built-in help.
			"docs": {Name: "docs", Arity: -2, Flags: meta, Handler: func(c *Client, _ [][]byte) { c.Reply.ArrayHeader(0) }},
			"count": {Name: "count", Arity: 2, Flags: meta, Handler: func(c *Client, _ [][]byte) {
				c.Reply.Integer(int64(r.Len()))
			}},
			"getkeys": {Name: "getkeys", Arity: -3, Flags: meta, Handler: func(c *Client, args [][]byte) {
				commandGetKeys(c, r, args[2:])
			}},
			"help": {Name: "help", Arity: 2, Flags: meta, Handler: commandHelp},
		},
	})
}

// commandInfo writes the Redis 7 COMMAND INFO layout: name, arity, flags,
// first key, last key, step, ACL categories, tips, key specs, subcommands.
// ACL categories, tips and key specs are not modelled and are left empty.
func commandInfo(c *Client, cmds []*Command) {
	c.Reply.ArrayHeader(len(cmds))
	for _, cmd := range cmds {
		if cmd == nil {
			c.Reply.NullBulk()
			continue
		}
		writeCommandEntry(c, cmd)
	}
}

func writeCommandEntry(c *Client, cmd *Command) {
	c.Reply.ArrayHeader(10)
	c.Reply.BulkString(cmd.FullName())
	c.Reply.Integer(int64(cmd.Arity))
	names := cmd.Flags.Names()
	c.Reply.ArrayHeader(len(names))
	for _, n := range names {
		c.Reply.SimpleString(n)
	}
	c.Reply.Integer(int64(cmd.FirstKey))
	c.Reply.Integer(int64(cmd.LastKey))
	c.Reply.Integer(int64(cmd.Step))
	c.Reply.ArrayHeader(0) // ACL categories
	c.Reply.ArrayHeader(0) // tips
	c.Reply.ArrayHeader(0) // key specs
	subs := sortedSubcommands(cmd)
	c.Reply.ArrayHeader(len(subs))
	for _, sub := range subs {
		writeCommandEntry(c, sub)
	}
}

func sortedSubcommands(cmd *Command) []*Command {
	r := &Registry{cmds: cmd.Subcommands}
	return r.All()
}

// COMMAND GETKEYS command [arg ...]
func commandGetKeys(c *Client, r *Registry, args [][]byte) {
	cmd, _ := r.Resolve(args)
	if cmd == nil {
		if r.Lookup(args[0]) == nil {
			c.Reply.Error("ERR Invalid command specified")
		} else {
			c.Reply.Error("ERR Invalid number of arguments specified for command")
		}
		return
	}
	keys := cmd.Keys(args)
	if len(keys) == 0 {
		c.Reply.Error("ERR The command has no key arguments")
		return
	}
	c.Reply.ArrayHeader(len(keys))
	for _, k := range keys {
		c.Reply.Bulk(k)
	}
}

func commandHelp(c *Client, _ [][]byte) {
	lines := []string{
		"COMMAND <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
		"(no subcommand)",
		"    Return details about all commands.",
		"COUNT",
		"    Return the total number of commands in this server.",
		"DOCS [<command-name> ...]",
		"    Return an empty list (command docs are not implemented).",
		"GETKEYS <full-command>",
		"    Return the keys from a full command.",
		"INFO [<command-name> ...]",
		"    Return details about multiple commands.",
		"HELP",
		"    Print this help.",
	}
	c.Reply.ArrayHeader(len(lines))
	for _, l := range lines {
		c.Reply.SimpleString(l)
	}
}
