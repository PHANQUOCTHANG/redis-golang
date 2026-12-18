package core

import (
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
)

// maxmemory: before every command, if the dataset's estimated size is over
// the limit, keys are evicted by the policy until it fits (Redis'
// performEvictions). A command that may grow memory (DenyOOM) is refused
// with -OOM when nothing more can be evicted: noeviction, or a volatile
// policy with no key having a TTL.
//
// An evicted key is deleted exactly like an expired one: a DEL goes to the
// AOF (and to replicas, later), so replaying the AOF never brings it back,
// and clients watching it fail their EXEC.

const errOOM = "OOM command not allowed when used memory > 'maxmemory'."

// evictionBudget bounds the time one call spends evicting, so a large
// overshoot (CONFIG SET maxmemory to a small value) does not freeze the
// server: the cron continues where it stopped, and commands meanwhile are
// not refused (Redis' EVICT_RUNNING).
const evictionBudget = time.Millisecond

// applyMemoryConfig hands the memory settings to the keyspace, which
// tracks accesses according to the policy.
func (s *Server) applyMemoryConfig() {
	lfu := s.cfg.MaxMemoryPolicy.LFU()
	if lfu != s.keyspace.LFU {
		s.keyspace.ClearEvictionPool() // scores of the other kind
	}
	s.keyspace.LFU = lfu
	s.keyspace.LFULogFactor = s.cfg.LFULogFactor
	s.keyspace.LFUDecayTime = s.cfg.LFUDecayTime
}

// overMaxMemory reports whether the dataset is over maxmemory.
func (s *Server) overMaxMemory() bool {
	return s.cfg.MaxMemory > 0 && s.keyspace.UsedMemory() > s.cfg.MaxMemory
}

type evictResult int

const (
	evictOK      evictResult = iota // under the limit (now)
	evictRunning                    // still over, out of time: the cron goes on
	evictFail                       // still over and nothing left to evict
)

// performEvictions evicts keys until the dataset fits in maxmemory.
func (s *Server) performEvictions() evictResult {
	if s.load != nil || !s.overMaxMemory() {
		return evictOK
	}
	now := time.Now()
	nowMs := now.UnixMilli()
	for n := 0; s.overMaxMemory(); n++ {
		if _, _, ok := s.keyspace.EvictOne(s.cfg.MaxMemoryPolicy, s.cfg.MaxMemorySamples, nowMs); !ok {
			return evictFail
		}
		// Reading the clock costs more than evicting a key: check it
		// every 16 keys.
		if n%16 == 15 && time.Since(now) > evictionBudget {
			return evictRunning
		}
	}
	return evictOK
}

// rejectOnOOM reports whether cmd must be refused when memory is full: a
// command that may grow memory, and anything queued in MULTI (the queue
// itself takes memory), as in Redis.
func (s *Server) rejectOnOOM(c *command.Client, cmd *command.Command, flags command.Flags) bool {
	if flags&command.FlagDenyOOM != 0 {
		return true
	}
	if !c.Tx.Active {
		return false
	}
	switch cmd.FullName() {
	case "exec", "discard", "quit", "reset":
		return false
	}
	return true
}

// keyEvicted is the keyspace's Evicted hook: propagate the deletion. The
// keyspace also reports it as a modification (WATCH).
func (s *Server) keyEvicted(db int, key []byte) {
	s.emit(db, [][]byte{delCmd, key})
}
