package command

import "testing"

// Expected replies follow Redis 7.4; test/compat checks the same cases
// against a real server.
func TestListCommands(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	steps := []struct {
		args []string
		want string
	}{
		{[]string{"RPUSH", "l", "a", "b", "c"}, ":3"},
		{[]string{"LPUSH", "l", "z", "y"}, ":5"},
		{[]string{"LRANGE", "l", "0", "-1"}, `["y" "z" "a" "b" "c"]`},
		{[]string{"LRANGE", "l", "-2", "100"}, `["b" "c"]`},
		{[]string{"LRANGE", "l", "-100", "1"}, `["y" "z"]`},
		{[]string{"LRANGE", "l", "3", "1"}, `[]`},
		{[]string{"LRANGE", "l", "5", "10"}, `[]`},
		{[]string{"LRANGE", "l", "x", "1"}, "-" + ErrNotInteger},
		{[]string{"LRANGE", "nokey", "0", "-1"}, `[]`},
		{[]string{"LLEN", "l"}, ":5"},
		{[]string{"LLEN", "nokey"}, ":0"},
		{[]string{"LINDEX", "l", "0"}, `"y"`},
		{[]string{"LINDEX", "l", "-1"}, `"c"`},
		{[]string{"LINDEX", "l", "5"}, "$nil"},
		{[]string{"LINDEX", "l", "x"}, "-" + ErrNotInteger},
		{[]string{"LINDEX", "nokey", "x"}, "$nil"}, // key checked before the index
		{[]string{"LSET", "l", "-1", "C"}, "+OK"},
		{[]string{"LSET", "l", "9", "C"}, "-" + errIndexRange},
		{[]string{"LSET", "nokey", "0", "v"}, "-" + ErrNoSuchKey},
		{[]string{"LINSERT", "l", "BEFORE", "a", "x"}, ":6"},
		{[]string{"LINSERT", "l", "after", "C", "end"}, ":7"},
		{[]string{"LINSERT", "l", "AFTER", "missing", "v"}, ":-1"},
		{[]string{"LINSERT", "l", "MIDDLE", "a", "v"}, "-" + ErrSyntax},
		{[]string{"LINSERT", "nokey", "BEFORE", "a", "v"}, ":0"},
		{[]string{"LRANGE", "l", "0", "-1"}, `["y" "z" "x" "a" "b" "C" "end"]`},
		{[]string{"LPOP", "l"}, `"y"`},
		{[]string{"RPOP", "l", "2"}, `["end" "C"]`},
		{[]string{"LPOP", "l", "0"}, `[]`},
		{[]string{"LPOP", "l", "-1"}, "-" + errMustBePositive},
		{[]string{"LPOP", "l", "x"}, "-" + errMustBePositive},
		{[]string{"LPOP", "l", "1", "2"}, "-ERR wrong number of arguments for 'lpop' command"},
		{[]string{"LPOP", "nokey"}, "$nil"},
		{[]string{"LPOP", "nokey", "2"}, "*nil"},
		{[]string{"LPOP", "l", "10"}, `["z" "x" "a" "b"]`},
		{[]string{"EXISTS", "l"}, ":0"}, // emptied list is deleted
		{[]string{"LPUSHX", "l", "a"}, ":0"},
		{[]string{"RPUSH", "l", "a", "b", "a", "c", "a"}, ":5"},
		{[]string{"RPUSHX", "l", "d"}, ":6"},
		{[]string{"LPOS", "l", "a"}, ":0"},
		{[]string{"LPOS", "l", "a", "RANK", "2"}, ":2"},
		{[]string{"LPOS", "l", "a", "RANK", "-1"}, ":4"},
		{[]string{"LPOS", "l", "a", "COUNT", "0"}, "[:0 :2 :4]"},
		{[]string{"LPOS", "l", "a", "COUNT", "2", "RANK", "-1"}, "[:4 :2]"},
		{[]string{"LPOS", "l", "a", "COUNT", "0", "MAXLEN", "3"}, "[:0 :2]"},
		{[]string{"LPOS", "l", "a", "RANK", "4"}, "$nil"},
		{[]string{"LPOS", "l", "zz", "COUNT", "1"}, "[]"},
		{[]string{"LPOS", "l", "a", "RANK", "0"}, "-ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list"},
		{[]string{"LPOS", "l", "a", "COUNT", "-1"}, "-ERR COUNT can't be negative"},
		{[]string{"LPOS", "l", "a", "MAXLEN", "x"}, "-ERR MAXLEN can't be negative"},
		{[]string{"LPOS", "l", "a", "RANK"}, "-" + ErrSyntax},
		{[]string{"LPOS", "nokey", "a"}, "$nil"},
		{[]string{"LPOS", "nokey", "a", "COUNT", "0"}, "[]"},
		{[]string{"LREM", "l", "-1", "a"}, ":1"},
		{[]string{"LRANGE", "l", "0", "-1"}, `["a" "b" "a" "c" "d"]`},
		{[]string{"LREM", "l", "0", "a"}, ":2"},
		{[]string{"LREM", "l", "1", "zz"}, ":0"},
		{[]string{"LREM", "l", "x", "a"}, "-" + ErrNotInteger},
		{[]string{"LTRIM", "l", "1", "-1"}, "+OK"},
		{[]string{"LRANGE", "l", "0", "-1"}, `["c" "d"]`},
		{[]string{"LTRIM", "l", "5", "10"}, "+OK"},
		{[]string{"EXISTS", "l"}, ":0"},
		{[]string{"LTRIM", "nokey", "0", "1"}, "+OK"},
		{[]string{"RPUSH", "src", "1", "2", "3"}, ":3"},
		{[]string{"LMOVE", "src", "dst", "LEFT", "RIGHT"}, `"1"`},
		{[]string{"LMOVE", "src", "src", "RIGHT", "LEFT"}, `"3"`},
		{[]string{"LRANGE", "src", "0", "-1"}, `["3" "2"]`},
		{[]string{"RPOPLPUSH", "src", "dst"}, `"2"`},
		{[]string{"RPOPLPUSH", "src", "dst"}, `"3"`},
		{[]string{"EXISTS", "src"}, ":0"},
		{[]string{"LRANGE", "dst", "0", "-1"}, `["3" "2" "1"]`},
		{[]string{"LMOVE", "nokey", "dst", "LEFT", "LEFT"}, "$nil"},
		{[]string{"LMOVE", "dst", "x", "UP", "LEFT"}, "-" + ErrSyntax},
		{[]string{"SET", "str", "v"}, "+OK"},
		{[]string{"LMOVE", "dst", "str", "LEFT", "LEFT"}, "-" + ErrWrongType},
		{[]string{"LLEN", "dst"}, ":3"}, // nothing popped on WRONGTYPE
		{[]string{"LMOVE", "nokey", "str", "LEFT", "LEFT"}, "$nil"},
	}
	for _, s := range steps {
		if got := run(t, r, c, s.args...); got != s.want {
			t.Errorf("%q = %s, want %s", s.args, got, s.want)
		}
	}
}

func TestListCommandsRejectOtherTypes(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	run(t, r, c, "SET", "s", "v")
	for _, args := range [][]string{
		{"LPUSH", "s", "a"}, {"RPUSH", "s", "a"}, {"LPUSHX", "s", "a"}, {"RPUSHX", "s", "a"},
		{"LPOP", "s"}, {"RPOP", "s", "1"}, {"LLEN", "s"}, {"LINDEX", "s", "0"}, {"LSET", "s", "0", "v"},
		{"LRANGE", "s", "0", "1"}, {"LTRIM", "s", "0", "1"}, {"LREM", "s", "0", "v"},
		{"LINSERT", "s", "BEFORE", "a", "b"}, {"LPOS", "s", "a"}, {"LMOVE", "s", "d", "LEFT", "LEFT"},
		{"RPOPLPUSH", "s", "d"},
	} {
		if got := run(t, r, c, args...); got != "-"+ErrWrongType {
			t.Errorf("%q = %s", args, got)
		}
	}
	if got := run(t, r, c, "GET", "s"); got != `"v"` {
		t.Fatalf("a refused command modified the key: %s", got)
	}
}

// A list spanning many quicklist nodes, through the commands.
func TestListLarge(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	for i := range 1000 {
		run(t, r, c, "RPUSH", "big", itoa(i))
	}
	if got := run(t, r, c, "LINDEX", "big", "777"); got != `"777"` {
		t.Fatalf("LINDEX = %s", got)
	}
	if got := run(t, r, c, "LRANGE", "big", "998", "-1"); got != `["998" "999"]` {
		t.Fatalf("LRANGE = %s", got)
	}
	if got := run(t, r, c, "LPOS", "big", "500"); got != ":500" {
		t.Fatalf("LPOS = %s", got)
	}
	run(t, r, c, "LTRIM", "big", "100", "199")
	if got := run(t, r, c, "LLEN", "big"); got != ":100" {
		t.Fatalf("LLEN after LTRIM = %s", got)
	}
	if got := run(t, r, c, "LINDEX", "big", "0"); got != `"100"` {
		t.Fatalf("LINDEX after LTRIM = %s", got)
	}
}

func itoa(i int) string {
	var b [20]byte
	n := len(b)
	if i == 0 {
		return "0"
	}
	for ; i > 0; i /= 10 {
		n--
		b[n] = byte('0' + i%10)
	}
	return string(b[n:])
}
