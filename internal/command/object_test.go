package command

import (
	"strconv"
	"strings"
	"testing"
)

func TestObjectEncoding(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	run(t, r, c, "SET", "int", "12345")
	run(t, r, c, "SET", "neg", "-9223372036854775808")
	run(t, r, c, "SET", "big", "9223372036854775808")
	run(t, r, c, "SET", "lead", "0123")
	run(t, r, c, "SET", "emb", strings.Repeat("a", 44))
	run(t, r, c, "SET", "raw", strings.Repeat("a", 45))
	run(t, r, c, "RPUSH", "l", "a")
	run(t, r, c, "HSET", "h", "f", "v")
	run(t, r, c, "SADD", "s", "m")
	run(t, r, c, "ZADD", "z", "1", "m")
	for key, want := range map[string]string{
		"int": "int", "neg": "int", "big": "embstr", "lead": "embstr", "emb": "embstr", "raw": "raw",
		"l": "quicklist", "h": "hashtable", "s": "hashtable", "z": "skiplist",
	} {
		if got := run(t, r, c, "OBJECT", "ENCODING", key); got != strconv.Quote(want) {
			t.Errorf("OBJECT ENCODING %s = %s, want %s", key, got, want)
		}
	}
	for _, args := range [][]string{{"OBJECT", "ENCODING", "nokey"}, {"OBJECT", "IDLETIME", "nokey"}, {"OBJECT", "FREQ", "nokey"}} {
		if got := run(t, r, c, args...); got != "$nil" {
			t.Errorf("%q = %s", args, got)
		}
	}
	if got := run(t, r, c, "OBJECT", "ENCODING"); got != "-ERR wrong number of arguments for 'object|encoding' command" {
		t.Errorf("arity: %s", got)
	}
}

func TestObjectIdletimeAndFreq(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	run(t, r, c, "SET", "k", "v")
	c.Now += 42_000
	if got := run(t, r, c, "OBJECT", "IDLETIME", "k"); got != ":42" {
		t.Fatalf("IDLETIME = %s", got)
	}
	// OBJECT itself is not an access.
	if got := run(t, r, c, "OBJECT", "IDLETIME", "k"); got != ":42" {
		t.Fatalf("IDLETIME again = %s", got)
	}
	run(t, r, c, "GET", "k")
	if got := run(t, r, c, "OBJECT", "IDLETIME", "k"); got != ":0" {
		t.Fatalf("IDLETIME after GET = %s", got)
	}
	if got := run(t, r, c, "OBJECT", "FREQ", "k"); !strings.HasPrefix(got, "-ERR An LFU maxmemory policy is not selected") {
		t.Fatalf("FREQ under LRU = %s", got)
	}
	c.Keyspace.LFU = true
	run(t, r, c, "SET", "f", "v")
	if got := run(t, r, c, "OBJECT", "FREQ", "f"); got != ":5" {
		t.Fatalf("FREQ of a new key = %s", got)
	}
	if got := run(t, r, c, "OBJECT", "IDLETIME", "f"); !strings.HasPrefix(got, "-ERR An LFU maxmemory policy is selected, idle time not tracked") {
		t.Fatalf("IDLETIME under LFU = %s", got)
	}
}
