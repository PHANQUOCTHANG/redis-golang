package command

import (
	"math"
	"testing"
)

// Expected replies were captured from Redis 7.4; test/compat checks the
// same and many more cases against a real server.
func TestZSetCommands(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	steps := []struct {
		args []string
		want string
	}{
		{[]string{"ZADD", "z", "1", "a", "2", "b", "3", "c"}, ":3"},
		{[]string{"ZADD", "z", "CH", "5", "a", "2", "b", "9", "d"}, ":2"},
		{[]string{"ZADD", "z", "NX", "100", "a", "7", "e"}, ":1"},
		{[]string{"ZADD", "z", "XX", "CH", "100", "a", "7", "f"}, ":1"},
		{[]string{"ZADD", "z", "GT", "CH", "50", "a", "200", "b"}, ":1"},
		{[]string{"ZADD", "z", "INCR", "1", "a"}, `"101"`},
		{[]string{"ZADD", "z", "GT", "INCR", "-1", "a"}, "$nil"},
		{[]string{"ZADD", "nokey", "XX", "INCR", "1", "a"}, "$nil"},
		{[]string{"ZADD", "nokey", "XX", "1", "a"}, ":0"},
		{[]string{"EXISTS", "nokey"}, ":0"},
		{[]string{"ZADD", "z", "NX", "XX", "1", "a"}, "-ERR XX and NX options at the same time are not compatible"},
		{[]string{"ZADD", "z", "GT", "LT", "1", "a"}, "-ERR GT, LT, and/or NX options at the same time are not compatible"},
		{[]string{"ZADD", "z", "INCR", "1", "a", "2", "b"}, "-ERR INCR option supports a single increment-element pair"},
		{[]string{"ZADD", "z", "XX", "1"}, "-" + ErrSyntax},
		{[]string{"ZADD", "z", "x", "a"}, "-" + ErrNotFloat},
		{[]string{"ZADD", "z", "nan", "a"}, "-" + ErrNotFloat},
		{[]string{"ZINCRBY", "z", "nx", "a"}, "-" + ErrSyntax},
		{[]string{"ZINCRBY", "z", "inf", "e"}, `"inf"`},
		{[]string{"ZINCRBY", "z", "-inf", "e"}, "-" + errZNaN},
		{[]string{"ZINCRBY", "z", "0.1", "f"}, `"0.1"`},
		{[]string{"ZINCRBY", "z", "0.2", "f"}, `"0.30000000000000004"`},
		{[]string{"ZREM", "z", "f", "e", "nope"}, ":2"},
		{[]string{"ZRANGE", "z", "0", "-1", "WITHSCORES"}, `["c" "3" "d" "9" "a" "101" "b" "200"]`},
		{[]string{"ZCARD", "z"}, ":4"},
		{[]string{"ZSCORE", "z", "d"}, `"9"`},
		{[]string{"ZSCORE", "z", "nope"}, "$nil"},
		{[]string{"ZMSCORE", "z", "c", "nope"}, `["3" $nil]`},
		{[]string{"ZMSCORE", "nokey", "c"}, `[$nil]`},
		{[]string{"ZRANK", "z", "b"}, ":3"},
		{[]string{"ZREVRANK", "z", "a", "WITHSCORE"}, `[:1 "101"]`},
		{[]string{"ZRANK", "z", "nope", "WITHSCORE"}, "*nil"},
		{[]string{"ZRANK", "z", "b", "withscores"}, "-" + ErrSyntax},
		{[]string{"ZRANK", "z", "b", "withscore", "x"}, "-ERR wrong number of arguments for 'zrank' command"},
		{[]string{"ZCOUNT", "z", "(3", "200"}, ":3"},
		{[]string{"ZCOUNT", "z", "x", "1"}, "-" + errZScoreRange},
		{[]string{"ZRANGEBYSCORE", "z", "-inf", "+inf", "LIMIT", "1", "2"}, `["d" "a"]`},
		{[]string{"ZRANGEBYSCORE", "z", "-inf", "+inf", "LIMIT", "-1", "2"}, `[]`},
		{[]string{"ZREVRANGEBYSCORE", "z", "200", "(3", "WITHSCORES"}, `["b" "200" "a" "101" "d" "9"]`},
		{[]string{"ZRANGE", "z", "(9", "+inf", "BYSCORE"}, `["a" "b"]`},
		{[]string{"ZRANGE", "z", "0", "1", "REV"}, `["b" "a"]`},
		{[]string{"ZREVRANGE", "z", "-1", "-1"}, `["c"]`},
		{[]string{"ZRANGE", "z", "0", "-1", "LIMIT", "0", "1"}, "-ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX"},
		{[]string{"ZRANGE", "z", "a", "b", "BYLEX", "WITHSCORES"}, "-ERR syntax error, WITHSCORES not supported in combination with BYLEX"},
		{[]string{"ZRANGE", "z", "0", "1", "REV", "REV"}, "-" + ErrSyntax},
		{[]string{"ZRANGEBYSCORE", "z", "0", "1", "REV"}, "-" + ErrSyntax},
		{[]string{"ZPOPMIN", "z"}, `["c" "3"]`},
		{[]string{"ZPOPMAX", "z", "2"}, `["b" "200" "a" "101"]`},
		{[]string{"ZPOPMIN", "z", "-1"}, "-" + errMustBePositive},
		{[]string{"ZPOPMIN", "z", "0"}, "[]"},
		{[]string{"ZPOPMIN", "z", "5"}, `["d" "9"]`},
		{[]string{"EXISTS", "z"}, ":0"},
		{[]string{"ZADD", "l", "0", "a", "0", "b", "0", "c", "0", "d"}, ":4"},
		{[]string{"ZRANGEBYLEX", "l", "[b", "(d"}, `["b" "c"]`},
		{[]string{"ZREVRANGEBYLEX", "l", "+", "-", "LIMIT", "1", "2"}, `["c" "b"]`},
		{[]string{"ZRANGEBYLEX", "l", "a", "+"}, "-" + errZLexRange},
		{[]string{"ZLEXCOUNT", "l", "(a", "+"}, ":3"},
		{[]string{"ZRANGESTORE", "dst", "l", "1", "2"}, ":2"},
		{[]string{"ZRANGE", "dst", "0", "-1", "WITHSCORES"}, `["b" "0" "c" "0"]`},
		{[]string{"ZRANGESTORE", "dst", "nokey", "0", "-1"}, ":0"},
		{[]string{"EXISTS", "dst"}, ":0"},
		{[]string{"ZREMRANGEBYLEX", "l", "-", "(b"}, ":1"},
		{[]string{"ZREMRANGEBYRANK", "l", "-1", "-1"}, ":1"},
		{[]string{"ZREMRANGEBYSCORE", "l", "-inf", "+inf"}, ":2"},
		{[]string{"EXISTS", "l"}, ":0"},
		{[]string{"SET", "s", "v"}, "+OK"},
		{[]string{"ZADD", "s", "1", "a"}, "-" + ErrWrongType},
		{[]string{"ZPOPMIN", "s", "0"}, "-" + ErrWrongType},
		{[]string{"ZRANGE", "s", "0", "1"}, "-" + ErrWrongType},
		{[]string{"ZADD", "s", "x", "a"}, "-" + ErrNotFloat}, // scores are parsed before the type check
	}
	for _, s := range steps {
		if got := run(t, r, c, s.args...); got != s.want {
			t.Fatalf("%q = %s, want %s", s.args, got, s.want)
		}
	}
}

func TestParseDouble(t *testing.T) {
	ok := map[string]float64{
		"1": 1, "-2.5": -2.5, "+1": 1, ".5": .5, "5.": 5, "2.5E3": 2500, "00012": 12, "0x10": 16,
		"0x1p3": 8, "inf": math.Inf(1), "-INF": math.Inf(-1), "Infinity": math.Inf(1), "5e-324": 5e-324,
		"0e-400": 0,
	}
	for s, want := range ok {
		if got, valid := parseDouble([]byte(s)); !valid || got != want {
			t.Errorf("parseDouble(%q) = %v, %v; want %v", s, got, valid, want)
		}
	}
	for _, s := range []string{"", " 1", "1 ", "1_0", "1e", "nan", "1e400", "-1e400", "1e-400", "0x", "-", "(1"} {
		if got, valid := parseDouble([]byte(s)); valid {
			t.Errorf("parseDouble(%q) = %v, want an error", s, got)
		}
	}

	// Range bounds use strtod without its error checks.
	rangeOK := map[string]float64{"": 0, " 1": 1, "1e400": math.Inf(1), "-1e400": math.Inf(-1), "1e-400": 0}
	for s, want := range rangeOK {
		if got, valid := parseRangeDouble(s); !valid || got != want {
			t.Errorf("parseRangeDouble(%q) = %v, %v; want %v", s, got, valid, want)
		}
	}
	for _, s := range []string{" ", "1 ", "nan", "x"} {
		if _, valid := parseRangeDouble(s); valid {
			t.Errorf("parseRangeDouble(%q) accepted", s)
		}
	}
}

func TestAppendDouble(t *testing.T) {
	cases := map[float64]string{
		0: "0", math.Copysign(0, -1): "-0", 1: "1", -3: "-3", 1e17: "100000000000000000",
		1 << 62: "4611686018427387904", 1e19: "1e+19", 0.1: "0.1", 1e-7: "1e-7",
		math.Inf(1): "inf", math.Inf(-1): "-inf",
	}
	for f, want := range cases {
		if got := string(appendDouble(nil, f)); got != want {
			t.Errorf("appendDouble(%v) = %q, want %q", f, got, want)
		}
	}
}
