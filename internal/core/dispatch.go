package core

import (
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
)

const (
	errLoading = "LOADING Redis is loading the dataset in memory"
	errNoAuth  = "NOAUTH Authentication required."
)

// call runs one command for client c, in the order Redis' processCommand
// checks things: lookup and arity, authentication, maxmemory, persistence
// errors, the read-only replica, the Pub/Sub context, loading, then MULTI
// queuing.
func (s *Server) call(c *command.Client, args [][]byte) {
	cmd, errMsg := s.registry.Resolve(args)
	c.LastActive = time.Now().UnixMilli()
	if cmd != nil {
		c.LastCmd = cmd.FullName()
	}
	if cmd == nil {
		if equalFold(args[0], "exec") {
			s.abortExec(c, errMsg) // EXEC with arguments, even outside MULTI
			return
		}
		s.reject(c, errMsg)
		return
	}
	if !c.Authenticated && cmd.Flags&command.FlagNoAuth == 0 {
		// Nothing runs before AUTH: no data, no CONFIG, no INFO. Redis
		// answers EXEC with EXECABORT here even outside MULTI.
		if cmd == s.execCmd {
			s.abortExec(c, errNoAuth)
			return
		}
		s.reject(c, errNoAuth)
		return
	}
	flags := cmd.Flags
	if cmd == s.execCmd && c.Tx.Active {
		// EXEC is a write when the transaction holds one.
		flags |= c.Tx.Flags
	}
	if s.cfg.MaxMemory > 0 && s.performEvictions() == evictFail && rejectOnOOM(flags) {
		if cmd == s.execCmd && c.Tx.Active {
			s.abortExec(c, errOOM)
			return
		}
		s.reject(c, errOOM)
		return
	}
	if msg := s.writeRefused(flags); msg != "" {
		if cmd == s.execCmd && c.Tx.Active {
			s.abortExec(c, msg)
			return
		}
		s.reject(c, msg)
		return
	}
	if s.isReplica() && flags&command.FlagWrite != 0 {
		if cmd == s.execCmd && c.Tx.Active {
			s.abortExec(c, errReadOnly)
			return
		}
		s.reject(c, errReadOnly)
		return
	}
	if !allowedWhileSubscribed(c, cmd) {
		s.reject(c, pubsubContextError(cmd))
		return
	}
	if s.load != nil && cmd.Flags&command.FlagLoading == 0 {
		s.reject(c, errLoading)
		return
	}
	if c.Tx.Active && cmd.Flags&command.FlagNoMulti != 0 {
		s.reject(c, errNoMulti)
		return
	}
	if s.queues(c, cmd) {
		s.queue(c, cmd, args)
		return
	}
	start := time.Now()
	if cmd == s.execCmd {
		s.execTransaction(c)
		s.stats.commands++
	} else {
		s.exec(c, cmd, args)
	}
	s.slowlogPush(c, cmd, args, time.Since(start))
	c.ReplOffset = s.repl.offset
	if cmd != s.execCmd {
		s.afterCommand(c, cmd, args)
	}
}

// reject replies with an error before the command runs. Inside MULTI the
// transaction is marked aborted: EXEC will refuse to run any of it.
func (s *Server) reject(c *command.Client, msg string) {
	if c.Tx.Active {
		c.Tx.Aborted = true
	}
	c.Reply.Error(msg)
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
	if s.load == nil {
		s.stats.commands++ // after it ran, as Redis: INFO does not count itself
	}
	x.Client = nil
}
