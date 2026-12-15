package command

import (
	"slices"
	"testing"
)

// members returns the sorted members of an array reply.
func members(t *testing.T, r *Registry, c *Ctx, args ...string) []string {
	t.Helper()
	var out []string
	for _, e := range runValue(t, r, c, args...).Array {
		out = append(out, string(e.Str))
	}
	slices.Sort(out)
	return out
}

// Expected replies follow Redis 7.4; test/compat checks the same cases
// against a real server.
func TestSetCommands(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	steps := []struct {
		args []string
		want string
	}{
		{[]string{"SADD", "s", "a", "b", "a"}, ":2"},
		{[]string{"SADD", "s", "b", "c"}, ":1"},
		{[]string{"SCARD", "s"}, ":3"},
		{[]string{"SCARD", "nokey"}, ":0"},
		{[]string{"SISMEMBER", "s", "a"}, ":1"},
		{[]string{"SISMEMBER", "s", "z"}, ":0"},
		{[]string{"SISMEMBER", "nokey", "a"}, ":0"},
		{[]string{"SMISMEMBER", "s", "a", "z", "c"}, "[:1 :0 :1]"},
		{[]string{"SMISMEMBER", "nokey", "a"}, "[:0]"},
		{[]string{"SREM", "s", "a", "z", "a"}, ":1"},
		{[]string{"SREM", "nokey", "a"}, ":0"},
		{[]string{"SMEMBERS", "nokey"}, "[]"},
		{[]string{"SPOP", "nokey"}, "$nil"},
		{[]string{"SPOP", "nokey", "2"}, "[]"},
		{[]string{"SPOP", "s", "0"}, "[]"},
		{[]string{"SPOP", "s", "-1"}, "-" + errMustBePositive},
		{[]string{"SPOP", "s", "1", "2"}, "-" + ErrSyntax},
		{[]string{"SRANDMEMBER", "nokey"}, "$nil"},
		{[]string{"SRANDMEMBER", "nokey", "-5"}, "[]"},
		{[]string{"SRANDMEMBER", "s", "0"}, "[]"},
		{[]string{"SRANDMEMBER", "s", "x"}, "-" + ErrNotInteger},
		{[]string{"SRANDMEMBER", "s", "-9223372036854775808"}, "-ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807"},
		{[]string{"SRANDMEMBER", "s", "1", "2"}, "-" + ErrSyntax},
		{[]string{"SPOP", "s", "10"}, ""}, // checked below: returns everything
		{[]string{"EXISTS", "s"}, ":0"},
		{[]string{"SADD", "src", "x", "y"}, ":2"},
		{[]string{"SMOVE", "src", "dst", "x"}, ":1"},
		{[]string{"SMOVE", "src", "dst", "nope"}, ":0"},
		{[]string{"SMOVE", "src", "src", "y"}, ":1"},
		{[]string{"SMOVE", "src", "src", "nope"}, ":0"},
		{[]string{"SMOVE", "nokey", "dst", "x"}, ":0"},
		{[]string{"SMOVE", "src", "dst", "y"}, ":1"},
		{[]string{"EXISTS", "src"}, ":0"},
		{[]string{"SCARD", "dst"}, ":2"},
		{[]string{"SET", "str", "v"}, "+OK"},
		{[]string{"SMOVE", "dst", "str", "x"}, "-" + ErrWrongType},
		{[]string{"SMOVE", "nokey", "str", "x"}, ":0"},
		{[]string{"SISMEMBER", "dst", "x"}, ":1"}, // nothing moved on WRONGTYPE
	}
	for _, s := range steps {
		got := run(t, r, c, s.args...)
		if s.want == "" {
			if got != `["b" "c"]` && got != `["c" "b"]` {
				t.Errorf("%q = %s, want both members", s.args, got)
			}
			continue
		}
		if got != s.want {
			t.Errorf("%q = %s, want %s", s.args, got, s.want)
		}
	}
}

func TestSetAlgebra(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	run(t, r, c, "SADD", "a", "1", "2", "3", "4")
	run(t, r, c, "SADD", "b", "3", "4", "5")
	run(t, r, c, "SADD", "c", "4", "5", "6")

	tests := []struct {
		args []string
		want []string
	}{
		{[]string{"SINTER", "a", "b"}, []string{"3", "4"}},
		{[]string{"SINTER", "a", "b", "c"}, []string{"4"}},
		{[]string{"SINTER", "a", "nokey"}, nil},
		{[]string{"SINTER", "a"}, []string{"1", "2", "3", "4"}},
		{[]string{"SUNION", "a", "c", "nokey"}, []string{"1", "2", "3", "4", "5", "6"}},
		{[]string{"SDIFF", "a", "b"}, []string{"1", "2"}},
		{[]string{"SDIFF", "a", "b", "c", "nokey"}, []string{"1", "2"}},
		{[]string{"SDIFF", "nokey", "a"}, nil},
		{[]string{"SDIFF", "a", "a"}, nil},
	}
	for _, tt := range tests {
		if got := members(t, r, c, tt.args...); !slices.Equal(got, tt.want) {
			t.Errorf("%q = %q, want %q", tt.args, got, tt.want)
		}
	}

	stores := []struct {
		args []string
		want string
	}{
		{[]string{"SINTERSTORE", "d", "a", "b"}, ":2"},
		{[]string{"SUNIONSTORE", "u", "a", "c"}, ":6"},
		{[]string{"SDIFFSTORE", "x", "a", "b"}, ":2"},
		{[]string{"SET", "str", "v"}, "+OK"},
		{[]string{"SINTER", "a", "str"}, "-" + ErrWrongType},
		{[]string{"SINTER", "nokey", "str"}, "-" + ErrWrongType}, // every key is checked
		{[]string{"SUNIONSTORE", "str", "a"}, ":4"},              // destination type does not matter
		{[]string{"TYPE", "str"}, "+set"},
		{[]string{"EXPIRE", "d", "100"}, ":1"},
		{[]string{"SINTERSTORE", "d", "a", "b"}, ":2"},
		{[]string{"TTL", "d"}, ":-1"}, // storing replaces the key and its TTL
		{[]string{"SINTERSTORE", "d", "a", "nokey"}, ":0"},
		{[]string{"EXISTS", "d"}, ":0"}, // empty result deletes the destination
		{[]string{"SDIFFSTORE", "u", "a", "a"}, ":0"},
		{[]string{"EXISTS", "u"}, ":0"},
	}
	for _, s := range stores {
		if got := run(t, r, c, s.args...); got != s.want {
			t.Errorf("%q = %s, want %s", s.args, got, s.want)
		}
	}
	if got := members(t, r, c, "SMEMBERS", "x"); !slices.Equal(got, []string{"1", "2"}) {
		t.Errorf("SDIFFSTORE result = %q", got)
	}
}

func TestSetRandom(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	run(t, r, c, "SADD", "s", "a", "b", "c", "d", "e")

	if got := members(t, r, c, "SRANDMEMBER", "s", "100"); !slices.Equal(got, []string{"a", "b", "c", "d", "e"}) {
		t.Fatalf("SRANDMEMBER 100 = %q", got)
	}
	for _, n := range []string{"1", "2", "4"} {
		got := members(t, r, c, "SRANDMEMBER", "s", n)
		if len(got) != int(n[0]-'0') || len(slices.Compact(got)) != len(got) {
			t.Fatalf("SRANDMEMBER %s = %q: wrong size or duplicates", n, got)
		}
	}
	if got := members(t, r, c, "SRANDMEMBER", "s", "-20"); len(got) != 20 {
		t.Fatalf("SRANDMEMBER -20 returned %d members", len(got))
	}
	popped := members(t, r, c, "SPOP", "s", "2")
	if len(popped) != 2 {
		t.Fatalf("SPOP 2 = %q", popped)
	}
	for _, m := range popped {
		if run(t, r, c, "SISMEMBER", "s", m) != ":0" {
			t.Fatalf("popped member %s still in the set", m)
		}
	}
	if got := run(t, r, c, "SCARD", "s"); got != ":3" {
		t.Fatalf("SCARD after SPOP 2 = %s", got)
	}
}

func TestSetCommandsRejectOtherTypes(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	run(t, r, c, "SET", "s", "v")
	for _, args := range [][]string{
		{"SADD", "s", "a"}, {"SREM", "s", "a"}, {"SMEMBERS", "s"}, {"SISMEMBER", "s", "a"},
		{"SMISMEMBER", "s", "a"}, {"SCARD", "s"}, {"SPOP", "s"}, {"SPOP", "s", "1"}, {"SRANDMEMBER", "s"},
		{"SRANDMEMBER", "s", "-1"}, {"SMOVE", "s", "d", "a"}, {"SINTER", "s"}, {"SUNION", "s"}, {"SDIFF", "s"},
		{"SINTERSTORE", "d", "s"}, {"SUNIONSTORE", "d", "s"}, {"SDIFFSTORE", "d", "s"},
	} {
		if got := run(t, r, c, args...); got != "-"+ErrWrongType {
			t.Errorf("%q = %s", args, got)
		}
	}
	if got := run(t, r, c, "GET", "s"); got != `"v"` {
		t.Fatalf("a refused command modified the key: %s", got)
	}
}
