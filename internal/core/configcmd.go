package core

import (
	"slices"
	"strings"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/glob"
)

func (s *Server) registerConfigCommands() {
	admin := command.FlagAdmin | command.FlagNoScript | command.FlagLoading | command.FlagStale
	s.registry.Register(&command.Command{Name: "config", Arity: -2, Subcommands: map[string]*command.Command{
		"get": {Name: "get", Arity: -3, Flags: admin, Handler: s.configGet},
		"set": {Name: "set", Arity: -4, Flags: admin, Handler: s.configSet},
		"resetstat": {Name: "resetstat", Arity: 2, Flags: admin, Handler: func(c *command.Ctx, _ [][]byte) {
			s.resetStats()
			c.Reply.OK()
		}},
		"help": {Name: "help", Arity: 2, Flags: command.FlagLoading | command.FlagStale, Handler: configHelp},
	}})
}

// CONFIG GET pattern [pattern ...]: the matching parameters and their
// values, as a map (a flat array in RESP2). Patterns are glob-style and
// case-insensitive.
func (s *Server) configGet(c *command.Ctx, args [][]byte) {
	var names []string
	for _, name := range configNames() {
		for _, pat := range args[2:] {
			if glob.MatchString(strings.ToLower(string(pat)), name) {
				names = append(names, name)
				break
			}
		}
	}
	c.Reply.MapHeader(len(names))
	for _, name := range names {
		c.Reply.BulkString(name)
		c.Reply.BulkString(configTable[name].get(&s.cfg))
	}
}

// CONFIG SET name value [name value ...]: all or nothing. The values are
// parsed into a copy of the configuration; only if every one is valid
// does the copy replace the live configuration, and the server then
// follows it (a smaller maxmemory starts evicting, for instance).
func (s *Server) configSet(c *command.Ctx, args [][]byte) {
	if len(args)%2 != 0 {
		c.Reply.Error(command.ErrSyntax)
		return
	}
	next := s.cfg
	var changed []*configParam
	for i := 2; i < len(args); i += 2 {
		name := strings.ToLower(string(args[i]))
		p := configTable[name]
		if p == nil {
			c.Reply.Error("ERR Unknown option or number of arguments for CONFIG SET - '" + string(args[i]) + "'")
			return
		}
		fail := func(msg string) {
			c.Reply.Error("ERR CONFIG SET failed (possibly related to argument '" + string(args[i]) + "') - " + msg)
		}
		if !p.mutable {
			fail("can't set immutable config")
			return
		}
		if slices.Contains(changed, p) {
			fail("duplicate parameter")
			return
		}
		if err := p.set(&next, string(args[i+1])); err != nil {
			fail(err.Error())
			return
		}
		changed = append(changed, p)
	}
	s.cfg = next
	for _, p := range changed {
		if p.apply != nil {
			p.apply(s)
		}
	}
	c.Reply.OK()
}

func configHelp(c *command.Ctx, _ [][]byte) {
	lines := []string{
		"CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
		"GET <pattern>",
		"    Return parameters matching the glob-like <pattern> and their values.",
		"SET <directive> <value>",
		"    Set the configuration <directive> to <value>.",
		"RESETSTAT",
		"    Reset statistics reported by the INFO command.",
		"HELP",
		"    Print this help.",
	}
	c.Reply.ArrayHeader(len(lines))
	for _, l := range lines {
		c.Reply.SimpleString(l)
	}
}
