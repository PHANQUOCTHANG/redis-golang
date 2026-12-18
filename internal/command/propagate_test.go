package command

import (
	"strconv"
	"strings"
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// propRecorder runs commands like the executor does and records what they
// propagate, one "db: ARG ARG ..." line per propagated command.
type propRecorder struct {
	t   *testing.T
	reg *Registry
	x   *Ctx
	out []string
}

func newPropRecorder(t *testing.T) *propRecorder {
	p := &propRecorder{t: t, reg: Builtin(), x: newTestCtx(1)}
	p.x.Keyspace.SetHooks(db.Hooks{Expired: func(dbID int, key []byte) { p.emit(dbID, [][]byte{[]byte("DEL"), key}) }})
	return p
}

func (p *propRecorder) emit(db int, argv [][]byte) {
	parts := make([]string, len(argv))
	for i, a := range argv {
		parts[i] = string(a)
	}
	p.out = append(p.out, strconv.Itoa(db)+": "+strings.Join(parts, " "))
}

// run executes a command and returns what it propagated.
func (p *propRecorder) run(args ...string) []string {
	p.t.Helper()
	argv := make([][]byte, len(args))
	for i, a := range args {
		argv[i] = []byte(a)
	}
	cmd, errMsg := p.reg.Resolve(argv)
	if cmd == nil {
		p.t.Fatalf("%v: %s", args, errMsg)
	}
	p.out = nil
	p.x.Reply.Reset(0)
	Call(p.x, cmd, argv, p.emit)
	return p.out
}

func (p *propRecorder) reply() string { return string(p.x.Reply.Bytes()) }

func ms(offset int64) string { return strconv.FormatInt(testNow+offset, 10) }

func TestPropagationRewrites(t *testing.T) {
	tests := []struct {
		name  string
		setup [][]string
		cmd   []string
		want  []string // nil: nothing propagated
	}{
		// Relative times become absolute ones.
		{"EXPIRE", [][]string{{"SET", "k", "v"}}, []string{"EXPIRE", "k", "10"}, []string{"0: PEXPIREAT k " + ms(10000)}},
		{"PEXPIRE", [][]string{{"SET", "k", "v"}}, []string{"PEXPIRE", "k", "1500"}, []string{"0: PEXPIREAT k " + ms(1500)}},
		{"EXPIREAT", [][]string{{"SET", "k", "v"}}, []string{"EXPIREAT", "k", "1900000000"}, []string{"0: PEXPIREAT k 1900000000000"}},
		{"EXPIRE in the past deletes", [][]string{{"SET", "k", "v"}}, []string{"EXPIRE", "k", "-1"}, []string{"0: DEL k"}},
		{"EXPIRE missing key", nil, []string{"EXPIRE", "k", "10"}, nil},
		{"EXPIRE NX refused", [][]string{{"SET", "k", "v", "EX", "100"}}, []string{"EXPIRE", "k", "10", "NX"}, nil},
		{"SET EX", nil, []string{"SET", "k", "v", "EX", "10"}, []string{"0: SET k v PXAT " + ms(10000)}},
		{"SET PX GET", nil, []string{"SET", "k", "v", "PX", "50", "GET"}, []string{"0: SET k v PXAT " + ms(50)}},
		{"SET plain unchanged", nil, []string{"SET", "k", "v", "KEEPTTL"}, []string{"0: SET k v KEEPTTL"}},
		{"SET NX not applied", [][]string{{"SET", "k", "v"}}, []string{"SET", "k", "w", "NX"}, nil},
		{"SETEX", nil, []string{"SETEX", "k", "10", "v"}, []string{"0: SET k v PXAT " + ms(10000)}},
		{"PSETEX", nil, []string{"PSETEX", "k", "10", "v"}, []string{"0: SET k v PXAT " + ms(10)}},
		{"GETEX EX", [][]string{{"SET", "k", "v"}}, []string{"GETEX", "k", "EX", "5"}, []string{"0: PEXPIREAT k " + ms(5000)}},
		{"GETEX PERSIST", [][]string{{"SET", "k", "v", "EX", "5"}}, []string{"GETEX", "k", "PERSIST"}, []string{"0: PERSIST k"}},
		{"GETEX PERSIST without TTL", [][]string{{"SET", "k", "v"}}, []string{"GETEX", "k", "PERSIST"}, nil},
		{"GETEX no option is a read", [][]string{{"SET", "k", "v"}}, []string{"GETEX", "k"}, nil},
		{"GETDEL", [][]string{{"SET", "k", "v"}}, []string{"GETDEL", "k"}, []string{"0: DEL k"}},
		{"GETDEL missing", nil, []string{"GETDEL", "k"}, nil},
		// Results instead of computations.
		{"INCRBYFLOAT", [][]string{{"SET", "k", "10"}}, []string{"INCRBYFLOAT", "k", "1.5"}, []string{"0: SET k 11.5 KEEPTTL"}},
		{"HINCRBYFLOAT", [][]string{{"HSET", "h", "f", "1"}}, []string{"HINCRBYFLOAT", "h", "f", "0.25"}, []string{"0: HSET h f 1.25"}},
		{"SPOP everything", [][]string{{"SADD", "s", "a", "b"}}, []string{"SPOP", "s", "5"}, []string{"0: DEL s"}},
		{"SPOP count 0", [][]string{{"SADD", "s", "a"}}, []string{"SPOP", "s", "0"}, nil},
		// Deterministic commands go as they are, and only if they changed something.
		{"DEL", [][]string{{"SET", "a", "1"}}, []string{"DEL", "a", "b"}, []string{"0: DEL a b"}},
		{"DEL missing", nil, []string{"DEL", "a"}, nil},
		{"LPUSH", nil, []string{"LPUSH", "l", "a", "b"}, []string{"0: LPUSH l a b"}},
		{"LPUSHX missing", nil, []string{"LPUSHX", "l", "a"}, nil},
		{"LREM no match", [][]string{{"RPUSH", "l", "a"}}, []string{"LREM", "l", "0", "x"}, nil},
		{"LTRIM keeps all", [][]string{{"RPUSH", "l", "a", "b"}}, []string{"LTRIM", "l", "0", "-1"}, nil},
		{"LTRIM", [][]string{{"RPUSH", "l", "a", "b"}}, []string{"LTRIM", "l", "0", "0"}, []string{"0: LTRIM l 0 0"}},
		{"SADD existing member", [][]string{{"SADD", "s", "a"}}, []string{"SADD", "s", "a"}, nil},
		{"HDEL missing field", [][]string{{"HSET", "h", "f", "1"}}, []string{"HDEL", "h", "x"}, nil},
		{"ZADD same score", [][]string{{"ZADD", "z", "1", "a"}}, []string{"ZADD", "z", "1", "a"}, nil},
		{"ZADD update", [][]string{{"ZADD", "z", "1", "a"}}, []string{"ZADD", "z", "2", "a"}, []string{"0: ZADD z 2 a"}},
		{"ZPOPMIN", [][]string{{"ZADD", "z", "1", "a"}}, []string{"ZPOPMIN", "z"}, []string{"0: ZPOPMIN z"}},
		{"PERSIST without TTL", [][]string{{"SET", "k", "v"}}, []string{"PERSIST", "k"}, nil},
		{"APPEND", [][]string{{"SET", "k", "a"}}, []string{"APPEND", "k", "b"}, []string{"0: APPEND k b"}},
		{"SETRANGE", [][]string{{"SET", "k", "abc"}}, []string{"SETRANGE", "k", "1", "X"}, []string{"0: SETRANGE k 1 X"}},
		{"RENAME", [][]string{{"SET", "k", "a"}}, []string{"RENAME", "k", "n"}, []string{"0: RENAME k n"}},
		{"FLUSHALL on empty data", nil, []string{"FLUSHALL"}, []string{"0: FLUSHALL"}},
		// Reads never propagate.
		{"GET", [][]string{{"SET", "k", "v"}}, []string{"GET", "k"}, nil},
		{"SRANDMEMBER", [][]string{{"SADD", "s", "a"}}, []string{"SRANDMEMBER", "s"}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newPropRecorder(t)
			for _, s := range tt.setup {
				p.run(s...)
			}
			got := p.run(tt.cmd...)
			if strings.Join(got, "\n") != strings.Join(tt.want, "\n") {
				t.Fatalf("%v propagated\n  %q\nwant\n  %q\nreply %q", tt.cmd, got, tt.want, p.reply())
			}
		})
	}
}

func TestPropagateSPOPNamesThePoppedMembers(t *testing.T) {
	p := newPropRecorder(t)
	p.run("SADD", "s", "a", "b", "c", "d")
	got := p.run("SPOP", "s")
	popped := strings.TrimSuffix(p.reply()[strings.LastIndex(p.reply()[:len(p.reply())-2], "\n")+1:], "\r\n")
	if len(got) != 1 || got[0] != "0: SREM s "+popped {
		t.Fatalf("SPOP propagated %q, popped %q", got, popped)
	}

	got = p.run("SPOP", "s", "2")
	if len(got) != 1 || !strings.HasPrefix(got[0], "0: SREM s ") || len(strings.Fields(got[0])) != 5 {
		t.Fatalf("SPOP 2 propagated %q", got)
	}
	// The members named are exactly those that left the set.
	for _, m := range strings.Fields(got[0])[3:] {
		if p.run("SISMEMBER", "s", m); p.reply() != ":0\r\n" {
			t.Fatalf("%s is still in the set", m)
		}
	}
}

func TestPropagateLazyExpireBeforeTheCommand(t *testing.T) {
	p := newPropRecorder(t)
	p.run("SET", "k", "1", "PX", "10")
	p.x.Now += 100 // the key is now expired

	// A read that finds the key expired propagates only its deletion.
	if got := p.run("GET", "k"); len(got) != 1 || got[0] != "0: DEL k" {
		t.Fatalf("GET of expired key propagated %q", got)
	}

	p.run("SET", "k", "1", "PX", "10")
	p.x.Now += 100
	// A write on an expired key: the DEL comes first, then the command.
	got := p.run("INCR", "k")
	want := []string{"0: DEL k", "0: INCR k"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("INCR on expired key propagated %q, want %q", got, want)
	}
}

func TestPropagateUsesTheClientDatabase(t *testing.T) {
	p := newPropRecorder(t)
	p.run("SELECT", "7")
	if got := p.run("SET", "k", "v"); len(got) != 1 || got[0] != "7: SET k v" {
		t.Fatalf("got %q", got)
	}
}

func TestNothingExpiresWhileLoading(t *testing.T) {
	p := newPropRecorder(t)
	p.x.Keyspace.Loading = true
	// Replaying "SET k 1 PXAT <past>" then "INCR k" must keep the key and
	// its TTL: the file says the key was alive when INCR ran.
	p.run("SET", "k", "1", "PXAT", ms(-1000))
	p.run("INCR", "k")
	p.run("PEXPIREAT", "k", ms(-500))
	if p.run("GET", "k"); p.reply() != "$1\r\n2\r\n" {
		t.Fatalf("GET while loading = %q", p.reply())
	}
	p.x.Keyspace.Loading = false
	if got := p.run("GET", "k"); p.reply() != "$-1\r\n" || len(got) != 1 {
		t.Fatalf("after loading: reply %q, propagated %q", p.reply(), got)
	}
}
