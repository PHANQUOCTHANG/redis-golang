package core

import (
	"strings"
	"testing"
	"time"
)

// run sends each command on c and checks its reply.
func run(t *testing.T, c *testConn, steps ...[2]string) {
	t.Helper()
	for _, st := range steps {
		if got := c.do(strings.Fields(st[0])...); got != st[1] {
			t.Fatalf("%s = %s, want %s", st[0], got, st[1])
		}
	}
}

func TestWatchAbortsWhenAnotherClientWrites(t *testing.T) {
	s := startServer(t, nil)
	a, b := dial(t, s), dial(t, s)
	run(t, a, [2]string{"SET k 1", "+OK"}, [2]string{"WATCH k", "+OK"})
	run(t, b, [2]string{"SET k 2", "+OK"})
	run(t, a,
		[2]string{"MULTI", "+OK"},
		[2]string{"SET k 3", "+QUEUED"},
		[2]string{"EXEC", "*nil"},
		[2]string{"GET k", `"2"`},
	)
	// EXEC dropped the watch: the next transaction runs.
	run(t, b, [2]string{"SET k 4", "+OK"})
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"SET k 5", "+QUEUED"}, [2]string{"EXEC", "[+OK]"})
}

func TestWatchUntouchedKeyRuns(t *testing.T) {
	s := startServer(t, nil)
	a, b := dial(t, s), dial(t, s)
	run(t, a, [2]string{"WATCH k other", "+OK"})
	run(t, b, [2]string{"SET unrelated 1", "+OK"}, [2]string{"SELECT 1", "+OK"}, [2]string{"SET k 1", "+OK"})
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"SET k 2", "+QUEUED"}, [2]string{"EXEC", "[+OK]"})
}

// In-place changes (pushing to a list, adding a hash field, a TTL) count.
func TestWatchSeesEveryKindOfChange(t *testing.T) {
	s := startServer(t, nil)
	a, b := dial(t, s), dial(t, s)
	b.do("RPUSH", "l", "x")
	b.do("HSET", "h", "f", "1")
	b.do("SET", "s", "v")
	b.do("SADD", "src", "m")
	for _, change := range []string{
		"RPUSH l y", "LPOP l", "HSET h g 2", "HINCRBY h f 1", "EXPIRE s 100", "PERSIST s",
		"APPEND s x", "DEL s", "SMOVE src dst m", "ZADD z 1 a", "RENAME z z2",
	} {
		key := strings.Fields(change)[1]
		run(t, a, [2]string{"WATCH " + key, "+OK"})
		b.do(strings.Fields(change)...)
		run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"PING", "+QUEUED"})
		if got := a.do("EXEC"); got != "*nil" {
			t.Fatalf("WATCH %s then %s: EXEC = %s, want *nil", key, change, got)
		}
	}
	// SMOVE changes its destination too.
	b.do("SADD", "src", "m2")
	run(t, a, [2]string{"WATCH dst", "+OK"})
	b.do("SMOVE", "src", "dst", "m2")
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "*nil"})
}

// A command that changes nothing (DEL of a missing key, SADD of a member
// already there) is not a modification.
func TestWatchIgnoresNoOps(t *testing.T) {
	s := startServer(t, nil)
	a, b := dial(t, s), dial(t, s)
	b.do("SADD", "set", "m")
	run(t, a, [2]string{"WATCH missing set", "+OK"})
	b.do("DEL", "missing")
	b.do("SADD", "set", "m")
	b.do("LPOP", "missing")
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "[]"})
}

// SMOVE to a set that has the member already changes only the source.
func TestSmoveOfPresentMemberKeepsDestinationWatch(t *testing.T) {
	s := startServer(t, nil)
	a, b := dial(t, s), dial(t, s)
	b.do("SADD", "src", "m", "x")
	b.do("SADD", "dst", "m")
	run(t, a, [2]string{"WATCH dst", "+OK"})
	run(t, b, [2]string{"SMOVE src dst m", ":1"})
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "[]"}, [2]string{"WATCH src", "+OK"})
	b.do("SADD", "src", "m")
	run(t, a, [2]string{"UNWATCH", "+OK"}, [2]string{"WATCH src", "+OK"})
	run(t, b, [2]string{"SMOVE src dst m", ":1"})
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "*nil"})
}

// offset + length overflows int64: this used to crash the server.
func TestSetrangeHugeOffset(t *testing.T) {
	c := dial(t, startServer(t, nil))
	tooLarge := "-ERR string exceeds maximum allowed size (proto-max-bulk-len)"
	run(t, c,
		[2]string{"SET k hello", "+OK"},
		[2]string{"SETRANGE k 9223372036854775807 v", tooLarge},
		[2]string{"SETRANGE missing 9223372036854775807 v", tooLarge},
		[2]string{"SETRANGE k 536870911 vv", tooLarge},
		[2]string{"GET k", `"hello"`},
	)
}

func TestUnwatchAndDiscardDropTheWatch(t *testing.T) {
	s := startServer(t, nil)
	a, b := dial(t, s), dial(t, s)
	run(t, a, [2]string{"WATCH k", "+OK"}, [2]string{"UNWATCH", "+OK"})
	b.do("SET", "k", "1")
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "[]"})

	run(t, a, [2]string{"WATCH k", "+OK"}, [2]string{"MULTI", "+OK"}, [2]string{"DISCARD", "+OK"})
	b.do("SET", "k", "2")
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "[]"})
}

func TestWatchInsideMulti(t *testing.T) {
	s := startServer(t, nil)
	a := dial(t, s)
	run(t, a,
		[2]string{"MULTI", "+OK"},
		[2]string{"WATCH k", "-ERR WATCH inside MULTI is not allowed"},
		[2]string{"SET k 1", "+QUEUED"},
		[2]string{"EXEC", "[+OK]"},
	)
}

// A watched key whose time passes makes EXEC fail, even if nobody touched
// it (so nobody deleted it yet).
func TestWatchedKeyExpiring(t *testing.T) {
	s := startServer(t, nil)
	a := dial(t, s)
	run(t, a, [2]string{"SET k v PX 30", "+OK"}, [2]string{"WATCH k", "+OK"})
	time.Sleep(60 * time.Millisecond)
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "*nil"})
}

// A key already expired when watched is already gone: deleting it later
// is no change.
func TestWatchAlreadyExpiredKey(t *testing.T) {
	s := startServer(t, func(c *Config) { c.Hz = 1 }) // keep the active cycle away
	a, b := dial(t, s), dial(t, s)
	run(t, a, [2]string{"SET k v PX 10", "+OK"})
	time.Sleep(30 * time.Millisecond)
	run(t, a, [2]string{"WATCH k", "+OK"})
	run(t, b, [2]string{"GET k", "$nil"}) // lazy deletion
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "[]"})

	// But writing it is a change.
	run(t, a, [2]string{"SET k v PX 10", "+OK"})
	time.Sleep(30 * time.Millisecond)
	run(t, a, [2]string{"WATCH k", "+OK"})
	run(t, b, [2]string{"SET k new", "+OK"})
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "*nil"})
}

// FLUSHDB and FLUSHALL modify the watched keys that exist, only those.
func TestWatchFlush(t *testing.T) {
	s := startServer(t, nil)
	a, b := dial(t, s), dial(t, s)
	b.do("SET", "k", "1")
	run(t, a, [2]string{"WATCH missing", "+OK"})
	b.do("FLUSHDB")
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "[]"})

	b.do("SET", "k", "1")
	run(t, a, [2]string{"WATCH k", "+OK"})
	b.do("FLUSHALL")
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "*nil"})

	// FLUSHDB of another database does not touch database 0.
	b.do("SET", "k", "1")
	run(t, a, [2]string{"WATCH k", "+OK"})
	b.do("SELECT", "5")
	b.do("FLUSHDB")
	run(t, a, [2]string{"MULTI", "+OK"}, [2]string{"EXEC", "[]"})
}

// A client that disconnects while watching leaves nothing behind.
func TestWatchFreedOnDisconnect(t *testing.T) {
	s := startServer(t, nil)
	a := dial(t, s)
	run(t, a, [2]string{"WATCH k1 k2", "+OK"})
	_ = a.nc.Close()
	b := dial(t, s)
	deadline := time.Now().Add(5 * time.Second)
	for {
		b.do("PING")
		n := s.statsWatchedKeys()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d watched keys left after the client left", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
