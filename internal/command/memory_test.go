package command

import (
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
)

// The keyspace keeps a running memory total, updated on every change. After
// any sequence of commands it must equal a count from scratch. Containers
// stay small here (fewer than the sample size), so both counts measure
// every element and must agree exactly.
func TestMemoryAccountingMatchesRecount(t *testing.T) {
	reg := Builtin()
	x := newTestCtx(1)
	rng := rand.New(rand.NewPCG(1, 2))
	key := func() string { return "k" + strconv.Itoa(rng.IntN(20)) }
	val := func() string { return string(make([]byte, rng.IntN(100))) + strconv.Itoa(rng.IntN(10)) }
	field := func() string { return "f" + strconv.Itoa(rng.IntN(8)) }
	cmds := []func() []string{
		func() []string { return []string{"SET", key(), val()} },
		func() []string { return []string{"APPEND", key(), val()} },
		func() []string { return []string{"SETRANGE", key(), strconv.Itoa(rng.IntN(50)), val()} },
		func() []string { return []string{"INCR", key()} },
		func() []string { return []string{"DEL", key()} },
		func() []string { return []string{"RENAME", key(), key()} },
		func() []string { return []string{"EXPIRE", key(), "100"} },
		func() []string { return []string{"PEXPIRE", key(), strconv.Itoa(rng.IntN(30))} },
		func() []string { return []string{"PERSIST", key()} },
		func() []string { return []string{"GET", key()} },
		func() []string { return []string{"RPUSH", key(), val()} },
		func() []string { return []string{"LPOP", key()} },
		func() []string { return []string{"LTRIM", key(), "0", "3"} },
		func() []string { return []string{"HSET", key(), field(), val()} },
		func() []string { return []string{"HDEL", key(), field()} },
		func() []string { return []string{"SADD", key(), field()} },
		func() []string { return []string{"SREM", key(), field()} },
		func() []string { return []string{"ZADD", key(), strconv.Itoa(rng.IntN(5)), field()} },
		func() []string { return []string{"ZREM", key(), field()} },
		func() []string { return []string{"LMOVE", key(), key(), "LEFT", "RIGHT"} },
		func() []string { return []string{"SMOVE", key(), key(), field()} },
		func() []string { return []string{"SELECT", strconv.Itoa(rng.IntN(3))} },
		func() []string {
			if rng.IntN(50) == 0 {
				return []string{"FLUSHDB"}
			}
			return []string{"PING"}
		},
	}
	for i := range 20000 {
		args := cmds[rng.IntN(len(cmds))]()
		argv := make([][]byte, len(args))
		for j, a := range args {
			argv[j] = []byte(a)
		}
		cmd, msg := reg.Resolve(argv)
		if cmd == nil {
			t.Fatalf("%v: %s", args, msg)
		}
		x.Now = testNow + int64(i)
		Call(x, cmd, argv, nil)
		x.Reply.Reset(0)
		if got, want := x.Keyspace.UsedMemory(), x.Keyspace.RecountMemory(); got != want {
			t.Fatalf("after command %d %q: running total %d, recount %d", i, args, got, want)
		}
	}
	if x.Keyspace.UsedMemory() <= 0 {
		t.Fatal("no memory counted")
	}
}

func TestMemoryUsageCommand(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	for _, tc := range []struct{ args, want string }{
		{"MEMORY USAGE nokey", "$nil"},
		{"MEMORY USAGE k SAMPLES", "-ERR syntax error"},
		{"MEMORY USAGE k SAMPLES -1", "-ERR syntax error"},
		{"MEMORY USAGE k SAMPLES x", "-ERR value is not an integer or out of range"},
		{"MEMORY USAGE k FOO 1", "-ERR syntax error"},
		{"MEMORY USAGE", "-ERR wrong number of arguments for 'memory|usage' command"},
		{"MEMORY FOO", "-ERR unknown subcommand 'FOO'. Try MEMORY HELP."},
	} {
		if got := run(t, r, c, strings.Fields(tc.args)...); got != tc.want {
			t.Errorf("%s = %s, want %s", tc.args, got, tc.want)
		}
	}
	size := func(args ...string) int64 {
		t.Helper()
		v := runValue(t, r, c, args...)
		if v.Int <= 0 {
			t.Fatalf("%q = %s", args, v)
		}
		return v.Int
	}
	run(t, r, c, "SET", "small", "x")
	run(t, r, c, "SET", "big", strings.Repeat("x", 10000))
	if s, b := size("MEMORY", "USAGE", "small"), size("MEMORY", "USAGE", "big"); b < s+10000 {
		t.Errorf("10000-byte value: %d, 1-byte value: %d", b, s)
	}
	// A TTL costs an entry in the expires table.
	before := size("MEMORY", "USAGE", "small")
	run(t, r, c, "EXPIRE", "small", "100")
	if after := size("MEMORY", "USAGE", "small"); after <= before {
		t.Errorf("TTL did not add memory: %d then %d", before, after)
	}
	// A container grows with its elements; sampling extrapolates.
	for i := range 1000 {
		run(t, r, c, "RPUSH", "list", strings.Repeat("e", 100)+strconv.Itoa(i))
	}
	all, sampled := size("MEMORY", "USAGE", "list", "SAMPLES", "0"), size("MEMORY", "USAGE", "list")
	if all < 1000*100 {
		t.Errorf("1000 elements of 100 bytes: %d", all)
	}
	if d := float64(sampled) / float64(all); d < 0.95 || d > 1.05 {
		t.Errorf("sampled estimate %d is far from the full count %d", sampled, all)
	}
}
