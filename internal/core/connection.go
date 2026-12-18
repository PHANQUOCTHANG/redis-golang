package core

import (
	"crypto/subtle"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
)

func (s *Server) registerConnectionCommands() {
	flags := command.FlagNoScript | command.FlagLoading | command.FlagStale | command.FlagFast | command.FlagNoAuth
	s.registry.Register(&command.Command{Name: "reset", Arity: 1, Flags: flags, Handler: s.resetCommand})
	s.registry.Register(&command.Command{Name: "auth", Arity: -2, Flags: flags, Handler: s.authCommand})
}

// AUTH [username] password. Clients use it when HELLO AUTH is not
// available or failed (go-redis does). Until a client authenticates, the
// dispatcher refuses every command but AUTH, HELLO, QUIT and RESET.
func (s *Server) authCommand(c *command.Ctx, args [][]byte) {
	if len(args) > 3 {
		c.Reply.Error(command.ErrSyntax)
		return
	}
	user, pass := []byte("default"), args[1]
	if len(args) == 3 {
		user, pass = args[1], args[2]
	} else if s.cfg.RequirePass == "" {
		c.Reply.Error("ERR AUTH <password> called without any password configured for the default user. " +
			"Are you sure your configuration is correct?")
		return
	}
	if !s.authenticate(user, pass) {
		c.Reply.Error(command.ErrWrongPass)
		return
	}
	c.Authenticated = true
	c.Reply.OK()
}

// authenticate checks the credentials of HELLO AUTH. Only the "default"
// user exists; without requirepass it accepts any password, as in Redis.
func (s *Server) authenticate(user, pass []byte) bool {
	if string(user) != "default" {
		return false
	}
	if s.cfg.RequirePass == "" {
		return true
	}
	return subtle.ConstantTimeCompare(pass, []byte(s.cfg.RequirePass)) == 1
}

// RESET puts the connection back in the state of a new one: out of MULTI,
// nothing watched, no subscription, database 0, RESP2, no name, and not
// authenticated if a password is required. Connection pools use it before
// handing a connection to someone else.
func (s *Server) resetCommand(c *command.Ctx, _ [][]byte) {
	cl := c.Client
	s.discard(cl)
	s.unsubscribe(cl, nil, false, false)
	s.unsubscribe(cl, nil, true, false)
	s.updateClientClass(cl)
	c.SelectDB(0)
	cl.Reply.Proto = 2
	cl.Name = ""
	cl.Authenticated = s.cfg.RequirePass == ""
	cl.Reply.SimpleString("RESET")
}
