package core

import "github.com/PHANQUOCTHANG/redis-golang/internal/propagate"

// Propagation: every change to the dataset leaves the executor as one
// ordered stream of deterministic commands (see command.Call), fed to each
// destination: the AOF now, replicas in phase 6. Each destination encodes
// the stream with its own propagate.Stream, which inserts SELECT when the
// database changes.

// feeder is a destination of the propagated stream.
type feeder interface {
	Feed(db int, argv [][]byte)
}

// emit sends one propagated command to every destination. Nothing is
// propagated while the dataset loads: the commands come from the AOF
// itself.
func (s *Server) emit(db int, argv [][]byte) {
	if s.keyspace.Loading {
		return
	}
	if s.propBatching {
		s.propBatch = append(s.propBatch, propOp{db: db, argv: cloneArgv(argv)})
		return
	}
	s.feed(db, argv)
}

func (s *Server) feed(db int, argv [][]byte) {
	for _, f := range s.feeds {
		f.Feed(db, argv)
	}
}

// propOp is a propagated command held back by a batch.
type propOp struct {
	db   int
	argv [][]byte
}

// beginPropagationBatch holds back what is propagated until
// endPropagationBatch, which wraps it in MULTI ... EXEC when there is more
// than one command, as Redis 7 does: the AOF and the replicas then apply
// a transaction entirely or not at all. A single command needs no wrapper.
func (s *Server) beginPropagationBatch() {
	s.propBatching = true
}

var (
	multiArgv = [][]byte{[]byte("MULTI")}
	execArgv  = [][]byte{[]byte("EXEC")}
)

func (s *Server) endPropagationBatch() {
	s.propBatching = false
	ops := s.propBatch
	if len(ops) > 1 {
		// MULTI in the database of the first command, so its SELECT comes
		// before MULTI; EXEC in the database of the last one, so it needs
		// no SELECT of its own.
		s.feed(ops[0].db, multiArgv)
	}
	for _, op := range ops {
		s.feed(op.db, op.argv)
	}
	if len(ops) > 1 {
		s.feed(ops[len(ops)-1].db, execArgv)
	}
	clear(ops)
	s.propBatch = ops[:0]
}

// cloneArgv copies argv: a batch outlives the command that propagated it,
// and emitters must not keep what they are given.
func cloneArgv(argv [][]byte) [][]byte {
	n := 0
	for _, a := range argv {
		n += len(a)
	}
	buf := make([]byte, 0, n)
	out := make([][]byte, len(argv))
	for i, a := range argv {
		buf = append(buf, a...)
		out[i] = buf[len(buf)-len(a) : len(buf) : len(buf)]
	}
	return out
}

var delCmd = []byte("DEL")

// keyExpired is the keyspace's expire hook: a key deleted because its
// time passed (lazily or by the active cycle) is propagated as DEL, so the
// AOF and replicas never decide expiration with their own clock. The
// deletion is a modification too (WATCH).
func (s *Server) keyExpired(db int, key []byte) {
	s.emit(db, [][]byte{delCmd, key})
	s.keyModified(db, key)
}

var _ feeder = (*propagate.Stream)(nil)
