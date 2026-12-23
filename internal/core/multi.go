package core

import (
	"strings"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
)

// Transactions: MULTI starts queuing, EXEC runs the queue as one unit,
// DISCARD drops it. The executor runs one command at a time, so EXEC is
// atomic for free: no other client runs between the queued commands.
//
// As in Redis there is no rollback: a command that fails at run time
// (WRONGTYPE ...) puts its error in EXEC's reply and the others still run.
// Only an error found while queuing (unknown command, wrong arity) aborts
// the whole transaction, with EXECABORT.

const (
	errExecAbort    = "EXECABORT Transaction discarded because of previous errors."
	errNestedMulti  = "ERR MULTI calls can not be nested"
	errExecNoMulti  = "ERR EXEC without MULTI"
	errDiscardMulti = "ERR DISCARD without MULTI"
)

func (s *Server) registerTransactionCommands() {
	flags := command.FlagNoScript | command.FlagLoading | command.FlagStale | command.FlagFast
	s.multiCmd = &command.Command{Name: "multi", Arity: 1, Flags: flags, Handler: multiCommand}
	// EXEC is run by the dispatcher itself (see execTransaction): it runs
	// other commands, which a handler cannot do.
	s.execCmd = &command.Command{Name: "exec", Arity: 1, Flags: command.FlagNoScript | command.FlagLoading | command.FlagStale,
		Handler: func(*command.Ctx, [][]byte) { panic("EXEC runs in the dispatcher") }}
	s.discardCmd = &command.Command{Name: "discard", Arity: 1, Flags: flags, Handler: s.discardCommand}
	s.registry.Register(s.multiCmd)
	s.registry.Register(s.execCmd)
	s.registry.Register(s.discardCmd)
}

// MULTI
func multiCommand(c *command.Ctx, _ [][]byte) {
	if c.Tx.Active {
		c.Reply.Error(errNestedMulti)
		return
	}
	c.Tx.Active = true
	c.Reply.OK()
}

// DISCARD
func (s *Server) discardCommand(c *command.Ctx, _ [][]byte) {
	if !c.Tx.Active {
		c.Reply.Error(errDiscardMulti)
		return
	}
	s.discard(c.Client)
	c.Reply.OK()
}

// discard leaves the transaction and drops the watched keys.
func (s *Server) discard(c *command.Client) {
	c.Tx.Reset()
	s.unwatchAll(c)
}

// queues reports whether cmd is queued rather than run while c is in
// MULTI. The commands that control the transaction itself run at once.
func (s *Server) queues(c *command.Client, cmd *command.Command) bool {
	if !c.Tx.Active {
		return false
	}
	switch cmd.FullName() {
	case "exec", "discard", "multi", "watch", "quit", "reset":
		return false
	}
	return true
}

func (s *Server) queue(c *command.Client, cmd *command.Command, args [][]byte) {
	c.Tx.Queue = append(c.Tx.Queue, command.Queued{Cmd: cmd, Args: args})
	c.Tx.Flags |= cmd.Flags
	c.Tx.Mem += commandMem(args)
	s.checkQueryBuffer(c, c.Tx.Mem)
	c.Reply.SimpleString("QUEUED")
}

// execTransaction is EXEC: it runs the queued commands one after the
// other, their replies in one array.
func (s *Server) execTransaction(c *command.Client) {
	if !c.Tx.Active {
		c.Reply.Error(errExecNoMulti)
		return
	}
	if c.Tx.Aborted {
		s.discard(c)
		c.Reply.Error(errExecAbort)
		return
	}
	if s.watchFailed(c) {
		s.discard(c)
		c.Reply.NullArray()
		return
	}
	// Our own writes below must not count as changes to what we watched.
	s.unwatchAll(c)
	c.Reply.ArrayHeader(len(c.Tx.Queue))
	s.runQueued(c)
}

// runQueued runs c's queued commands and leaves the transaction. Their
// effects are propagated wrapped in MULTI ... EXEC, so a replica or a
// replayed AOF applies all of them or none.
func (s *Server) runQueued(c *command.Client) {
	queue := c.Tx.Queue
	c.Tx.Active = false // the queued commands run in normal mode
	c.DenyBlocking = true
	s.beginPropagationBatch()
	for _, q := range queue {
		s.exec(c, q.Cmd, q.Args)
	}
	s.endPropagationBatch()
	c.DenyBlocking = false
	c.Tx.Reset()
}

// abortExec answers an EXEC refused before it runs (wrong arity, a write
// transaction while writes are refused): the transaction is discarded.
// Redis quotes the reason without its generic ERR code.
func (s *Server) abortExec(c *command.Client, msg string) {
	s.discard(c)
	c.Reply.Error("EXECABORT Transaction discarded because of: " + strings.TrimPrefix(msg, "ERR "))
}
