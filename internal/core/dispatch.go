package core

import "github.com/PHANQUOCTHANG/redis-golang/internal/command"

// call runs one command for client c, in the order Redis' processCommand
// checks things. Only lookup and arity exist so far; AUTH, MULTI, OOM and
// propagation are added by later phases.
func (s *Server) call(c *command.Client, args [][]byte) {
	cmd, errMsg := s.registry.Resolve(args)
	if cmd == nil {
		c.Reply.Error(errMsg)
		return
	}
	cmd.Handler(c, args)
}
