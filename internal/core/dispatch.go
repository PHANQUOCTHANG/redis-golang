package core

import (
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
)

const errLoading = "LOADING Redis is loading the dataset in memory"

// call runs one command for client c, in the order Redis' processCommand
// checks things: lookup and arity, loading, persistence errors. AUTH,
// MULTI, OOM and replica checks are added by later phases.
func (s *Server) call(c *command.Client, args [][]byte) {
	cmd, errMsg := s.registry.Resolve(args)
	if cmd == nil {
		c.Reply.Error(errMsg)
		return
	}
	if s.load != nil && cmd.Flags&command.FlagLoading == 0 {
		c.Reply.Error(errLoading)
		return
	}
	if msg := s.writeRefused(cmd); msg != "" {
		c.Reply.Error(msg)
		return
	}
	s.exec(c, cmd, args)
}

// exec runs a resolved command and propagates its effects.
func (s *Server) exec(c *command.Client, cmd *command.Command, args [][]byte) {
	x := &s.ctx
	x.Client = c
	x.Keyspace = s.keyspace
	x.DB = s.keyspace.DB(c.DB)
	// The logical time of the command: read once, used by every expiration
	// check inside it.
	x.Now = time.Now().UnixMilli()
	command.Call(x, cmd, args, s.emit)
	x.Client = nil
}
