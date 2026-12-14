package command

import (
	"slices"
	"testing"
)

// Expected replies follow Redis 7.4; test/compat checks the same cases
// against a real server.
func TestHashCommands(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	steps := []struct {
		args []string
		want string
	}{
		{[]string{"HSET", "h", "a", "1", "b", "2"}, ":2"},
		{[]string{"HSET", "h", "a", "10", "c", "3"}, ":1"}, // only new fields count
		{[]string{"HSET", "h", "a"}, "-ERR wrong number of arguments for 'hset' command"},
		{[]string{"HSET", "h", "a", "1", "b"}, "-ERR wrong number of arguments for 'hset' command"},
		{[]string{"HMSET", "h", "d", "4"}, "+OK"},
		{[]string{"HMSET", "h", "d", "4", "e"}, "-ERR wrong number of arguments for 'hmset' command"},
		{[]string{"HGET", "h", "a"}, `"10"`},
		{[]string{"HGET", "h", "zz"}, "$nil"},
		{[]string{"HGET", "nokey", "a"}, "$nil"},
		{[]string{"HMGET", "h", "a", "zz", "c"}, `["10" $nil "3"]`},
		{[]string{"HMGET", "nokey", "a", "b"}, `[$nil $nil]`},
		{[]string{"HLEN", "h"}, ":4"},
		{[]string{"HLEN", "nokey"}, ":0"},
		{[]string{"HSTRLEN", "h", "a"}, ":2"},
		{[]string{"HSTRLEN", "h", "zz"}, ":0"},
		{[]string{"HEXISTS", "h", "b"}, ":1"},
		{[]string{"HEXISTS", "h", "zz"}, ":0"},
		{[]string{"HSETNX", "h", "a", "x"}, ":0"},
		{[]string{"HSETNX", "h", "n", "x"}, ":1"},
		{[]string{"HDEL", "h", "n", "zz", "n"}, ":1"},
		{[]string{"HDEL", "nokey", "a"}, ":0"},
		{[]string{"HINCRBY", "h", "a", "5"}, ":15"},
		{[]string{"HINCRBY", "h", "new", "-3"}, ":-3"},
		{[]string{"HINCRBY", "h", "a", "x"}, "-" + ErrNotInteger},
		{[]string{"HSET", "h", "s", "abc"}, ":1"},
		{[]string{"HINCRBY", "h", "s", "1"}, "-ERR hash value is not an integer"},
		{[]string{"HSET", "h", "max", "9223372036854775807"}, ":1"},
		{[]string{"HINCRBY", "h", "max", "1"}, "-ERR increment or decrement would overflow"},
		{[]string{"HINCRBYFLOAT", "h", "f", "10.5"}, `"10.5"`},
		{[]string{"HINCRBYFLOAT", "h", "f", "0.1"}, `"10.6"`},
		{[]string{"HINCRBYFLOAT", "h", "f", "x"}, "-" + ErrNotFloat},
		{[]string{"HINCRBYFLOAT", "h", "f", "inf"}, "-ERR value is NaN or Infinity"},
		{[]string{"HINCRBYFLOAT", "h", "s", "1"}, "-ERR hash value is not a float"},
		{[]string{"HINCRBYFLOAT", "h", "a", "1"}, `"16"`},
		{[]string{"HGET", "h", "a"}, `"16"`},
		{[]string{"HDEL", "h", "a", "b", "c", "d", "new", "s", "max", "f"}, ":8"},
		{[]string{"EXISTS", "h"}, ":0"}, // emptied hash is deleted
		{[]string{"HGETALL", "nokey"}, "[]"},
	}
	for _, s := range steps {
		if got := run(t, r, c, s.args...); got != s.want {
			t.Errorf("%q = %s, want %s", s.args, got, s.want)
		}
	}
}

func TestHashGetAll(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	run(t, r, c, "HSET", "h", "a", "1", "b", "2", "c", "3")

	v := runValue(t, r, c, "HGETALL", "h")
	pairs := map[string]string{}
	for i := 0; i+1 < len(v.Array); i += 2 {
		pairs[string(v.Array[i].Str)] = string(v.Array[i+1].Str)
	}
	if len(v.Array) != 6 || pairs["a"] != "1" || pairs["b"] != "2" || pairs["c"] != "3" {
		t.Fatalf("HGETALL = %s", v)
	}
	sorted := func(args ...string) []string {
		var out []string
		for _, e := range runValue(t, r, c, args...).Array {
			out = append(out, string(e.Str))
		}
		slices.Sort(out)
		return out
	}
	if got := sorted("HKEYS", "h"); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("HKEYS = %q", got)
	}
	if got := sorted("HVALS", "h"); !slices.Equal(got, []string{"1", "2", "3"}) {
		t.Fatalf("HVALS = %q", got)
	}
}

func TestHashCommandsRejectOtherTypes(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	run(t, r, c, "SET", "s", "v")
	for _, args := range [][]string{
		{"HSET", "s", "f", "v"}, {"HMSET", "s", "f", "v"}, {"HSETNX", "s", "f", "v"}, {"HGET", "s", "f"},
		{"HMGET", "s", "f"}, {"HDEL", "s", "f"}, {"HLEN", "s"}, {"HSTRLEN", "s", "f"}, {"HEXISTS", "s", "f"},
		{"HGETALL", "s"}, {"HKEYS", "s"}, {"HVALS", "s"}, {"HINCRBY", "s", "f", "1"},
		{"HINCRBYFLOAT", "s", "f", "1"},
	} {
		if got := run(t, r, c, args...); got != "-"+ErrWrongType {
			t.Errorf("%q = %s", args, got)
		}
	}
	if got := run(t, r, c, "GET", "s"); got != `"v"` {
		t.Fatalf("a refused command modified the key: %s", got)
	}
}
