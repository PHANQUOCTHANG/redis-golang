package core

import "github.com/PHANQUOCTHANG/redis-golang/internal/command"

// Server commands that need the server's own state (persistence, later
// replication and shutdown) are registered here rather than in the command
// package, which only knows the keyspace and the client. Their handlers
// still run on the executor.

func (s *Server) registerCommands() {
	admin := command.FlagAdmin | command.FlagNoScript
	r := s.registry
	r.Register(&command.Command{Name: "save", Arity: 1, Flags: admin, Handler: s.saveCommand})
	r.Register(&command.Command{Name: "bgsave", Arity: -1, Flags: admin, Handler: s.bgsaveCommand})
	r.Register(&command.Command{Name: "bgrewriteaof", Arity: 1, Flags: admin, Handler: s.bgrewriteaofCommand})
	r.Register(&command.Command{Name: "shutdown", Arity: -1,
		Flags: admin | command.FlagLoading | command.FlagStale, Handler: s.shutdownCommand})
	r.Register(&command.Command{Name: "lastsave", Arity: 1,
		Flags:   command.FlagLoading | command.FlagStale | command.FlagFast,
		Handler: func(c *command.Ctx, _ [][]byte) { c.Reply.Integer(s.ps.lastSave) }})
}

// SAVE: snapshot in the foreground; every client waits.
func (s *Server) saveCommand(c *command.Ctx, _ [][]byte) {
	if s.bg != nil && s.bg.kind == bgRDB {
		c.Reply.Error("ERR Background save already in progress")
		return
	}
	if err := s.saveSync(); err != nil {
		c.Reply.Error("ERR")
		return
	}
	c.Reply.OK()
}

// BGSAVE [SCHEDULE]
func (s *Server) bgsaveCommand(c *command.Ctx, args [][]byte) {
	schedule := false
	if len(args) > 1 {
		if len(args) > 2 || !equalFold(args[1], "schedule") {
			c.Reply.Error(command.ErrSyntax)
			return
		}
		schedule = true
	}
	switch {
	case s.bg != nil && s.bg.kind == bgRDB:
		c.Reply.Error("ERR Background save already in progress")
	case s.bg != nil && schedule:
		s.ps.bgsaveScheduled = true
		c.Reply.SimpleString("Background saving scheduled")
	case s.bg != nil:
		c.Reply.Error("ERR Another child process is active (AOF?): can't BGSAVE right now. " +
			"Use BGSAVE SCHEDULE in order to schedule a BGSAVE whenever possible.")
	default:
		s.startBGSave()
		c.Reply.SimpleString("Background saving started")
	}
}

// BGREWRITEAOF
func (s *Server) bgrewriteaofCommand(c *command.Ctx, _ [][]byte) {
	switch {
	case s.bg != nil && s.bg.kind == bgRewrite:
		c.Reply.Error("ERR Background append only file rewriting already in progress")
	case s.bg != nil:
		s.rewriteScheduled = true
		c.Reply.SimpleString("Background append only file rewriting scheduled")
	case s.startRewrite() != nil:
		c.Reply.Error("ERR Can't execute an AOF background rewriting. Please check the server logs for more information.")
	default:
		c.Reply.SimpleString("Background append only file rewriting started")
	}
}

// SHUTDOWN [NOSAVE | SAVE] [NOW] [FORCE]: on success the client gets no
// reply, its connection is closed with every other one.
func (s *Server) shutdownCommand(c *command.Ctx, args [][]byte) {
	opts, err := parseShutdown(args)
	if err != nil {
		c.Reply.Error(command.ErrSyntax)
		return
	}
	if err := s.prepareForShutdown(opts); err != nil {
		c.Reply.Error("ERR " + err.Error())
	}
}

func equalFold(b []byte, s string) bool {
	if len(b) != len(s) {
		return false
	}
	for i := range b {
		c := b[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != s[i] {
			return false
		}
	}
	return true
}
