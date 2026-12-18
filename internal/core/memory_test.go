package core

import (
	"bytes"
	"math"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
	"github.com/PHANQUOCTHANG/redis-golang/internal/propagate"
)

func usedMemory(s *Server) int64 {
	return onExecutor(s, func() int64 { return s.keyspace.UsedMemory() })
}

func TestNoEvictionRefusesWritesOverMaxMemory(t *testing.T) {
	s := startServer(t, func(c *Config) { c.MaxMemory = 200 << 10 })
	c := dial(t, s)
	val := strings.Repeat("x", 1000)
	i := 0
	for ; i < 1000; i++ {
		if got := c.do("SET", "k"+strconv.Itoa(i), val); got != "+OK" {
			if got != "-"+errOOM {
				t.Fatalf("SET = %s", got)
			}
			break
		}
	}
	if i == 0 || i == 1000 {
		t.Fatalf("OOM after %d writes", i)
	}
	if used := usedMemory(s); used < 190<<10 || used > 210<<10 {
		t.Fatalf("used memory %d, limit %d", used, 200<<10)
	}
	// Reads, deletions and commands that cannot grow memory still run.
	for _, cmd := range [][]string{{"GET", "k0"}, {"DEL", "k0"}, {"LPOP", "nolist"}, {"PING"}} {
		if got := c.do(cmd...); strings.HasPrefix(got, "-OOM") {
			t.Fatalf("%q refused: %s", cmd, got)
		}
	}
	// DEL k0 freed one value: fill up again.
	for j := 0; c.do("SET", "again"+strconv.Itoa(j), val) == "+OK"; j++ {
	}
	// Inside MULTI, a command that may grow memory is refused when queued,
	// and EXEC aborts; a read is queued (Redis 7.4).
	c.do("MULTI")
	if got := c.do("GET", "k1"); got != "+QUEUED" {
		t.Fatalf("GET queued while OOM = %s", got)
	}
	if got := c.do("SET", "k1", "v"); got != "-"+errOOM {
		t.Fatalf("SET queued while OOM = %s", got)
	}
	if got := c.do("EXEC"); !strings.HasPrefix(got, "-EXECABORT") {
		t.Fatalf("EXEC = %s", got)
	}
}

func TestEvictionKeepsMemoryUnderTheLimit(t *testing.T) {
	stream := &propagate.Stream{}
	s := startServer(t, func(c *Config) {
		c.MaxMemory = 500 << 10
		c.MaxMemoryPolicy = db.AllKeysLRU
	})
	onExecutor(s, func() int { s.feeds = append(s.feeds, stream); return 0 })
	c := dial(t, s)
	val := strings.Repeat("x", 1000)
	for i := range 3000 {
		if got := c.do("SET", "k"+strconv.Itoa(i), val); got != "+OK" {
			t.Fatalf("SET %d = %s", i, got)
		}
		if used := usedMemory(s); used > 500<<10+4<<10 {
			t.Fatalf("after %d writes: %d bytes, over the limit", i, used)
		}
	}
	// One look at the executor: the cron may still evict between two.
	now := time.Now().UnixMilli()
	type state struct {
		evicted int64
		digest  string
		stream  []byte
	}
	st := onExecutor(s, func() state {
		return state{s.keyspace.Stats.EvictedKeys, s.keyspace.Digest(now), bytes.Clone(stream.Buf)}
	})
	evicted, want, raw := st.evicted, st.digest, st.stream
	if evicted < 2000 {
		t.Fatalf("evicted %d keys", evicted)
	}
	// Every eviction reached the propagated stream as a DEL: replaying it
	// rebuilds exactly the keys that are left.
	if dels := bytes.Count(raw, []byte("$3\r\nDEL\r\n")); int64(dels) != evicted {
		t.Fatalf("%d evictions, %d DEL propagated", evicted, dels)
	}
	fresh := New(DefaultConfig(), quietLogger())
	replay(t, fresh, raw)
	if got := fresh.keyspace.Digest(now); got != want {
		t.Fatal("replaying the stream does not give the dataset left after eviction")
	}
}

func TestEvictionTouchesWatchedKeys(t *testing.T) {
	s := startServer(t, func(c *Config) {
		c.MaxMemory = 100 << 10
		c.MaxMemoryPolicy = db.AllKeysRandom
	})
	a, b := dial(t, s), dial(t, s)
	val := strings.Repeat("x", 1000)
	a.do("SET", "watched", val)
	a.do("WATCH", "watched")
	// Fill until the watched key is evicted.
	for i := 0; ; i++ {
		b.do("SET", "k"+strconv.Itoa(i), val)
		if b.do("EXISTS", "watched") == ":0" {
			break
		}
		if i > 10000 {
			t.Fatal("the watched key was never evicted")
		}
	}
	a.do("MULTI")
	a.do("SET", "x", "1")
	if got := a.do("EXEC"); got != "*nil" {
		t.Fatalf("EXEC after the watched key was evicted = %s", got)
	}
}

func TestVolatilePolicyWithoutTTLKeysIsOOM(t *testing.T) {
	s := startServer(t, func(c *Config) {
		c.MaxMemory = 50 << 10
		c.MaxMemoryPolicy = db.VolatileLRU
	})
	c := dial(t, s)
	val := strings.Repeat("x", 1000)
	c.do("SET", "ttl", val, "EX", "100")
	var got string
	for i := range 200 {
		if got = c.do("SET", "k"+strconv.Itoa(i), val); got != "+OK" {
			break
		}
	}
	if got != "-"+errOOM {
		t.Fatalf("SET = %s", got)
	}
	if c.do("EXISTS", "ttl") != ":0" {
		t.Fatal("the only key with a TTL should have been evicted first")
	}
}

// The DoD of maxmemory: with the AOF on, keys evicted while writing do not
// come back when the server restarts from the AOF.
func TestEvictedKeysStayDeletedAfterAOFRestart(t *testing.T) {
	dir := t.TempDir()
	s := aofServer(t, dir, func(c *Config) {
		c.MaxMemory = 300 << 10
		c.MaxMemoryPolicy = db.AllKeysLFU
		c.AppendFsync = aof.FsyncEverySec // Close flushes and fsyncs
	})
	c := dial(t, s)
	val := strings.Repeat("v", 500)
	for batch := range 20 {
		var pipe strings.Builder
		for i := batch * 100; i < (batch+1)*100; i++ {
			pipe.WriteString(encode("SELECT", strconv.Itoa(i%3)))
			pipe.WriteString(encode("SET", "k"+strconv.Itoa(i), val))
			pipe.WriteString(encode("HSET", "h"+strconv.Itoa(i%50), "f"+strconv.Itoa(i), val))
		}
		c.send(pipe.String())
		for range 300 {
			if got := c.read(); strings.HasPrefix(got, "-") {
				t.Fatal(got)
			}
		}
	}
	// The executor has stopped after Close: nothing evicts any more.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	before := s.keyspace.Digest(now)

	// Restart without a limit: the AOF alone must give the same dataset.
	r := aofServer(t, dir, func(c *Config) { c.AppendFsync = aof.FsyncEverySec })
	waitLoaded(t, r)
	after := onExecutor(r, func() string { return r.keyspace.Digest(now) })
	if after != before {
		t.Fatal("the dataset rebuilt from the AOF differs from the one before the restart")
	}
	if strings.Count(before, "\n") < 20 {
		t.Fatalf("almost nothing left:\n%s", before)
	}
}

func TestGoMemoryLimitFollowsMaxMemory(t *testing.T) {
	if os.Getenv("GOMEMLIMIT") != "" {
		t.Skip("GOMEMLIMIT set by the user wins")
	}
	before := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(before) })

	s := startServer(t, func(c *Config) { c.GoMemoryLimit = true; c.MaxMemory = 100 << 20 })
	if got, want := debug.SetMemoryLimit(-1), int64(125<<20+goMemoryHeadroom); got != want {
		t.Fatalf("limit = %d, want %d", got, want)
	}
	c := dial(t, s)
	c.do("CONFIG", "SET", "maxmemory", "0")
	if got := debug.SetMemoryLimit(-1); got != math.MaxInt64 {
		t.Fatalf("limit without maxmemory = %d", got)
	}
	// Without GoMemoryLimit (tests, embedding) the process limit is not
	// touched.
	debug.SetMemoryLimit(before)
	startServer(t, func(c *Config) { c.MaxMemory = 1 << 20 })
	if got := debug.SetMemoryLimit(-1); got != before {
		t.Fatalf("limit changed to %d", got)
	}
}
