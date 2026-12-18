package command

import (
	"strconv"

	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// Ctx is what a handler sees while running one command. The executor
// reuses a single Ctx, so handlers must not keep it.
type Ctx struct {
	*Client
	Keyspace *db.Keyspace
	// DB is the client's selected database.
	DB *db.DB
	// Now is the command's logical time (unix ms), read once before the
	// command runs. Every expiration check in the command uses it.
	Now int64
	// Authenticate checks credentials (HELLO AUTH); nil accepts the
	// "default" user with any password.
	Authenticate func(user, pass []byte) bool

	// Propagation state of the running command (see Call).
	prop    [][][]byte
	rewrite bool
	force   bool
}

// SelectDB switches the client to database i.
func (c *Ctx) SelectDB(i int) {
	c.Client.DB = i
	c.DB = c.Keyspace.DB(i)
}

// Changed records n changes made in place to the value at key (pushing to
// an existing list, adding fields to an existing hash ...) and signals the
// key as modified (WATCH, blocked clients). Key-level changes (SetKey,
// Delete, SetExpire, Persist) are counted by the keyspace itself. A write
// command that records no change is not propagated, and n == 0 is no
// modification (SADD of a member already there).
func (c *Ctx) Changed(key []byte, n int) {
	if n == 0 {
		return
	}
	c.Keyspace.Dirty += int64(n)
	c.DB.Touch(key)
}

// Propagate replaces the command, in the AOF and on replicas, by argv. It
// may be called several times to propagate several commands. Handlers use
// it to make a non-deterministic command deterministic: EXPIRE becomes
// PEXPIREAT with an absolute time, SPOP becomes SREM of the popped members,
// INCRBYFLOAT becomes SET of the result.
func (c *Ctx) Propagate(argv ...[]byte) {
	c.rewrite = true
	c.prop = append(c.prop, argv)
}

// ForcePropagate propagates the command even if it changed nothing
// (FLUSHALL on an empty dataset must still reach the replicas).
func (c *Ctx) ForcePropagate() { c.force = true }

// Emitter receives the commands to propagate, in order, with the database
// they apply to. It must not keep argv.
type Emitter func(db int, argv [][]byte)

// Call runs cmd and sends its effects to emit (nil: nothing is propagated).
//
//   - A handler that called Propagate sends what it gave.
//   - Otherwise a write command that changed the dataset (it moved
//     Keyspace.Dirty) is sent as it is; a write command that changed
//     nothing (DEL of a missing key) is not.
//
// Keys deleted because they expired are not handled here: the keyspace
// reports them through its expire hook as soon as they are deleted, so
// their DEL comes before the command that found them expired.
func Call(x *Ctx, cmd *Command, args [][]byte, emit Emitter) {
	dirty := x.Keyspace.Dirty
	x.prop, x.rewrite, x.force = x.prop[:0], false, false
	cmd.Handler(x, args)
	if emit == nil {
		return
	}
	switch {
	case x.rewrite:
		for _, argv := range x.prop {
			emit(x.DB.ID, argv)
		}
	case x.force || (cmd.Flags&FlagWrite != 0 && x.Keyspace.Dirty != dirty):
		emit(x.DB.ID, args)
	}
	clear(x.prop) // do not keep the arguments alive
}

// Argument builders for Propagate.

func bulk(s string) []byte { return []byte(s) }

func bulkInt(n int64) []byte { return strconv.AppendInt(nil, n, 10) }
