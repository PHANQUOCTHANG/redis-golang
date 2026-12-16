package core

import (
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
)

// call runs one command for client c, in the order Redis' processCommand
// checks things. Only lookup and arity exist so far; AUTH, MULTI, OOM and
// replica checks are added by later phases.
func (s *Server) call(c *command.Client, args [][]byte) {
	cmd, errMsg := s.registry.Resolve(args)
	if cmd == nil {
		c.Reply.Error(errMsg)
		return
	}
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
