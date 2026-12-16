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
	for _, f := range s.feeds {
		f.Feed(db, argv)
	}
}

var delCmd = []byte("DEL")

// propagateExpired is the keyspace's expire hook: a key deleted because its
// time passed (lazily or by the active cycle) is propagated as DEL, so the
// AOF and replicas never decide expiration with their own clock.
func (s *Server) propagateExpired(db int, key []byte) {
	s.emit(db, [][]byte{delCmd, key})
}

var _ feeder = (*propagate.Stream)(nil)
