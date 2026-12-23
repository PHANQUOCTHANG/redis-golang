package core

import (
	"math"
	"os"
	"runtime/debug"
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
// AOF and to the replicas, so replaying the AOF never brings it back,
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
	s.applyGoMemoryLimit()
}

// maxmemory bounds the dataset's estimated size, which tracks the live
// heap. But Go's garbage collector lets the heap grow to twice the live
// data before collecting (GOGC=100), so under eviction the process took
// about 2x maxmemory (docs/BENCHMARK.md, F5.8). A soft memory limit makes
// the collector run earlier as the heap nears it: the process then stays
// close to maxmemory, for some more GC CPU. The headroom covers what is not
// in the estimate (client buffers, the runtime). A GOMEMLIMIT set by the
// user wins.
func (s *Server) applyGoMemoryLimit() {
	if !s.cfg.GoMemoryLimit || os.Getenv("GOMEMLIMIT") != "" {
		return
	}
	debug.SetMemoryLimit(goMemoryLimit(s.cfg.MaxMemory))
}

// goMemoryLimit is the runtime's limit for a maxmemory. Without one, or
// when the sum does not fit in 64 bits, it is the runtime's "no limit".
func goMemoryLimit(maxMemory int64) int64 {
	if maxMemory <= 0 || maxMemory > (math.MaxInt64-goMemoryHeadroom)/5*4 {
		return math.MaxInt64
	}
	return maxMemory + maxMemory/4 + goMemoryHeadroom
}

const goMemoryHeadroom = 16 << 20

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

// performEvictions evicts keys until the dataset fits in maxmemory. A
// replica never does (replica-ignore-maxmemory): its master decides.
func (s *Server) performEvictions() evictResult {
	if s.load != nil || s.isReplica() || !s.overMaxMemory() {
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

// rejectOnOOM reports whether a command with these flags is refused when
// memory is full: one that may grow memory (DenyOOM). Inside MULTI such a
// command is refused when queued (EXEC then aborts); others are queued, as
// in Redis 7.4. EXEC itself carries the flags of its queued commands.
func rejectOnOOM(flags command.Flags) bool {
	return flags&command.FlagDenyOOM != 0
}

// keyEvicted is the keyspace's Evicted hook: propagate the deletion. The
// keyspace also reports it as a modification (WATCH).
func (s *Server) keyEvicted(db int, key []byte) {
	s.emit(db, [][]byte{delCmd, key})
}
