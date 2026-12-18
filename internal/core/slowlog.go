package core

import (
	"strconv"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
)

// SLOWLOG: the last slowlog-max-len commands that took longer than
// slowlog-log-slower-than microseconds to execute (EXEC counts as one
// command: the whole transaction). Only the execution is timed, not the network or the wait in the executor's queue, so an entry
// points at the command itself (KEYS on a large database, SUNION of big
// sets ...).

// Redis' limits on what an entry keeps of a command.
const (
	slowlogMaxArgs   = 32
	slowlogMaxArgLen = 128
)

type slowlogEntry struct {
	id       int64
	time     int64 // unix seconds
	duration int64 // microseconds
	args     []string
	addr     string
	name     string
}

type slowlog struct {
	entries []slowlogEntry // newest last
	nextID  int64
}

func (s *Server) registerSlowlogCommand() {
	admin := command.FlagAdmin | command.FlagLoading | command.FlagStale
	s.registry.Register(&command.Command{Name: "slowlog", Arity: -2, Subcommands: map[string]*command.Command{
		"get":   {Name: "get", Arity: -2, Flags: admin, Handler: s.slowlogGet},
		"len":   {Name: "len", Arity: 2, Flags: admin, Handler: func(c *command.Ctx, _ [][]byte) { c.Reply.Integer(int64(len(s.slowlog.entries))) }},
		"reset": {Name: "reset", Arity: 2, Flags: admin, Handler: func(c *command.Ctx, _ [][]byte) { s.slowlog.entries = nil; c.Reply.OK() }},
		"help":  {Name: "help", Arity: 2, Flags: command.FlagLoading | command.FlagStale, Handler: slowlogHelp},
	}})
}

// slowlogPush records the command if it was slow enough.
func (s *Server) slowlogPush(c *command.Client, cmd *command.Command, args [][]byte, d time.Duration) {
	limit := s.cfg.SlowlogLogSlowerThan
	if limit < 0 || d.Microseconds() < limit || s.cfg.SlowlogMaxLen == 0 {
		return
	}
	switch cmd.FullName() {
	case "auth", "hello":
		return // they carry passwords
	}
	n := min(len(args), slowlogMaxArgs)
	kept := make([]string, n)
	for i := range n {
		if i == slowlogMaxArgs-1 && len(args) > slowlogMaxArgs {
			kept[i] = "... (" + strconv.Itoa(len(args)-slowlogMaxArgs+1) + " more arguments)"
			break
		}
		a := args[i]
		if len(a) > slowlogMaxArgLen {
			kept[i] = string(a[:slowlogMaxArgLen]) + "... (" + strconv.Itoa(len(a)-slowlogMaxArgLen) + " more bytes)"
		} else {
			kept[i] = string(a)
		}
	}
	s.slowlog.entries = append(s.slowlog.entries, slowlogEntry{
		id: s.slowlog.nextID, time: time.Now().Unix(), duration: d.Microseconds(),
		args: kept, addr: c.Addr, name: c.Name,
	})
	s.slowlog.nextID++
	s.trimSlowlog()
}

// trimSlowlog drops the oldest entries past slowlog-max-len.
func (s *Server) trimSlowlog() {
	if over := len(s.slowlog.entries) - s.cfg.SlowlogMaxLen; over > 0 {
		s.slowlog.entries = append(s.slowlog.entries[:0], s.slowlog.entries[over:]...)
	}
}

// SLOWLOG GET [count]: the newest entries first; count -1 means all.
func (s *Server) slowlogGet(c *command.Ctx, args [][]byte) {
	count := int64(10)
	if len(args) > 3 {
		c.Reply.Error("ERR unknown subcommand or wrong number of arguments for 'GET'. Try SLOWLOG HELP.")
		return
	}
	if len(args) == 3 {
		n, ok := command.ParseInt(args[2])
		if !ok || n < -1 {
			c.Reply.Error("ERR count should be greater than or equal to -1")
			return
		}
		if n == -1 {
			n = int64(len(s.slowlog.entries))
		}
		count = n
	}
	entries := s.slowlog.entries
	n := int(min(count, int64(len(entries))))
	c.Reply.ArrayHeader(n)
	for i := len(entries) - 1; i >= len(entries)-n; i-- {
		e := entries[i]
		c.Reply.ArrayHeader(6)
		c.Reply.Integer(e.id)
		c.Reply.Integer(e.time)
		c.Reply.Integer(e.duration)
		c.Reply.ArrayHeader(len(e.args))
		for _, a := range e.args {
			c.Reply.BulkString(a)
		}
		c.Reply.BulkString(e.addr)
		c.Reply.BulkString(e.name)
	}
}

func slowlogHelp(c *command.Ctx, _ [][]byte) {
	lines := []string{
		"SLOWLOG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
		"GET [<count>]",
		"    Return top <count> entries from the slowlog (default: 10, -1 mean all).",
		"    Entries are made of:",
		"    id, timestamp, time in microseconds, arguments array, client IP and port,",
		"    client name",
		"LEN",
		"    Return the length of the slowlog.",
		"RESET",
		"    Reset the slowlog.",
		"HELP",
		"    Print this help.",
	}
	c.Reply.ArrayHeader(len(lines))
	for _, l := range lines {
		c.Reply.SimpleString(l)
	}
}
