package core

import (
	"slices"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// WATCH is optimistic locking: a client watches keys, then sends MULTI ...
// EXEC. If any watched key was modified in between, by anyone, EXEC runs
// nothing and replies with a null array; the client retries.
//
// Every modification goes through the keyspace's Modified hook (Redis'
// signalModifiedKey): key-level changes, in-place changes, expiration,
// FLUSHDB/FLUSHALL. The hook looks the key up in watched, so a server
// where nobody watches pays one map lookup per change.

// watchKey identifies a key: the same name in two databases is two keys.
type watchKey struct {
	db  int
	key string
}

func (s *Server) registerWatchCommands() {
	flags := command.FlagNoScript | command.FlagLoading | command.FlagStale | command.FlagFast
	s.registry.Register(&command.Command{Name: "watch", Arity: -2, Flags: flags,
		FirstKey: 1, LastKey: -1, Step: 1, Handler: s.watchCommand})
	s.registry.Register(&command.Command{Name: "unwatch", Arity: 1, Flags: flags,
		Handler: func(c *command.Ctx, _ [][]byte) {
			s.unwatchAll(c.Client)
			c.Reply.OK()
		}})
}

// WATCH key [key ...]
func (s *Server) watchCommand(c *command.Ctx, args [][]byte) {
	if c.Tx.Active {
		c.Reply.Error("ERR WATCH inside MULTI is not allowed")
		return
	}
	for _, key := range args[1:] {
		s.watch(c.Client, c.DB, key, c.Now)
	}
	c.Reply.OK()
}

func (s *Server) watch(c *command.Client, d *db.DB, key []byte, now int64) {
	k := watchKey{db: d.ID, key: string(key)}
	if slices.ContainsFunc(c.Watch.Keys, func(w command.WatchedKey) bool { return w.DB == k.db && w.Key == k.key }) {
		return
	}
	c.Watch.Keys = append(c.Watch.Keys, command.WatchedKey{DB: k.db, Key: k.key, Expired: d.IsExpired(key, now)})
	s.watched[k] = append(s.watched[k], c)
}

// unwatchAll forgets every key c watches and clears its dirty flag.
func (s *Server) unwatchAll(c *command.Client) {
	for _, w := range c.Watch.Keys {
		k := watchKey{db: w.DB, key: w.Key}
		clients := slices.DeleteFunc(s.watched[k], func(o *command.Client) bool { return o == c })
		if len(clients) == 0 {
			delete(s.watched, k)
		} else {
			s.watched[k] = clients
		}
	}
	clear(c.Watch.Keys)
	c.Watch = command.WatchState{Keys: c.Watch.Keys[:0]}
}

// keyModified is the keyspace's Modified hook: every client watching the
// key will fail its EXEC.
func (s *Server) keyModified(dbID int, key []byte) {
	s.signalReady(dbID, key)
	if len(s.watched) == 0 {
		return
	}
	clients := s.watched[watchKey{db: dbID, key: string(key)}]
	if len(clients) == 0 {
		return
	}
	d := s.keyspace.DB(dbID)
	for _, c := range clients {
		w := watchedEntry(c, dbID, key)
		if w.Expired {
			// The key was already expired when watched. Its deletion is
			// no change, logically: it was gone already. Any other change
			// makes it a key like the others.
			w.Expired = false
			if !d.Stored(key) {
				continue
			}
		}
		c.Watch.Dirty = true
	}
}

// dbFlushing is the keyspace's Flushing hook: the watched keys of d that
// exist are about to be deleted.
func (s *Server) dbFlushing(d *db.DB) {
	for k, clients := range s.watched {
		if k.db != d.ID || !d.Stored([]byte(k.key)) {
			continue
		}
		for _, c := range clients {
			w := watchedEntry(c, k.db, []byte(k.key))
			if w.Expired {
				w.Expired = false
				continue
			}
			c.Watch.Dirty = true
		}
	}
}

func watchedEntry(c *command.Client, dbID int, key []byte) *command.WatchedKey {
	for i := range c.Watch.Keys {
		if w := &c.Watch.Keys[i]; w.DB == dbID && w.Key == string(key) {
			return w
		}
	}
	panic("watched key not in the client's list")
}

// watchFailed reports whether c's EXEC must fail: a watched key was
// modified, or expired since it was watched (an expiration nobody has
// observed yet is still a change).
func (s *Server) watchFailed(c *command.Client) bool {
	if c.Watch.Dirty {
		return true
	}
	if len(c.Watch.Keys) == 0 {
		return false
	}
	now := time.Now().UnixMilli()
	for _, w := range c.Watch.Keys {
		if !w.Expired && s.keyspace.DB(w.DB).IsExpired([]byte(w.Key), now) {
			return true
		}
	}
	return false
}

// freeClient releases what the executor holds for a client that is gone.
func (s *Server) freeClient(c *command.Client) {
	s.unwatchAll(c)
	c.Tx.Reset()
	s.unsubscribe(c, nil, false, false)
	s.unsubscribe(c, nil, true, false)
	s.freeBlocked(c)
	s.freeReplica(c)
	delete(s.connOf, c)
}

// statsWatchedKeys counts the keys watched by at least one client.
// Tests only: it reads executor state from another goroutine, through
// the executor.
func (s *Server) statsWatchedKeys() int {
	return onExecutor(s, func() int { return len(s.watched) })
}
