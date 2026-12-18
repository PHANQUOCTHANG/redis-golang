package core

import (
	"strings"
	"testing"
)

func TestRESP3Replies(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	c.do("HELLO", "3")
	c.do("HSET", "h", "f", "v")
	c.do("SADD", "s", "a")
	c.do("ZADD", "z", "1.5", "m", "2", "n")
	c.do("SET", "str", "x")
	for _, tc := range []struct{ cmd, want string }{
		{"GET missing", "_"},
		{"HGETALL h", `%["f" "v"]`},
		{"HGETALL missing", "%[]"},
		{"HKEYS h", `["f"]`},
		{"SMEMBERS s", `~["a"]`},
		{"SMEMBERS missing", "~[]"},
		{"SINTER s", `~["a"]`},
		{"SRANDMEMBER s 5", `["a"]`},
		{"ZSCORE z m", ",1.5"},
		{"ZSCORE z missing", "_"},
		{"ZINCRBY z 1 n", ",3"},
		{"ZMSCORE z m nope", "[,1.5 _]"},
		{"ZRANGE z 0 -1 WITHSCORES", `[["m" ,1.5] ["n" ,3]]`},
		{"ZRANGE z 0 -1", `["m" "n"]`},
		{"ZRANK z n WITHSCORE", "[:1 ,3]"},
		{"LPOP missing", "_"},
		{"MGET str missing", `["x" _]`},
		{"INCRBYFLOAT f 1.5", `"1.5"`},
		{"ZPOPMIN z", `["m" ,1.5]`},
		{"ZPOPMAX z 1", `[["n" ,3]]`},
		{"PUBSUB NUMSUB a", `%["a" :0]`},
	} {
		if got := c.do(strings.Fields(tc.cmd)...); got != tc.want {
			t.Errorf("%s = %s, want %s", tc.cmd, got, tc.want)
		}
	}
	// WATCH failure and blocking timeouts are the RESP3 null too.
	c.do("WATCH", "str")
	dial(t, s).do("SET", "str", "y")
	c.do("MULTI")
	if got := c.do("EXEC"); got != "_" {
		t.Errorf("failed EXEC = %s", got)
	}
	if got := c.do("BLPOP", "q", "0.01"); got != "_" {
		t.Errorf("BLPOP timeout = %s", got)
	}
}

// RESP3 tells pushes from replies: a subscribed client gets messages as
// pushes and may run any command.
func TestRESP3PubSub(t *testing.T) {
	s := startServer(t, nil)
	sub, pub := dial(t, s), dial(t, s)
	sub.do("HELLO", "3")
	sub.send(encode("SUBSCRIBE", "c"))
	if got := sub.read(); got != `>["subscribe" "c" :1]` {
		t.Fatalf("SUBSCRIBE = %s", got)
	}
	if got := sub.do("SET", "k", "v"); got != "+OK" {
		t.Fatalf("SET while subscribed = %s", got)
	}
	if got := sub.do("PING"); got != "+PONG" {
		t.Fatalf("PING while subscribed = %s", got)
	}
	pub.do("PUBLISH", "c", "hi")
	if got := sub.read(); got != `>["message" "c" "hi"]` {
		t.Fatalf("message = %s", got)
	}
}

func TestReset(t *testing.T) {
	s := startServer(t, nil)
	c, other := dial(t, s), dial(t, s)
	c.do("HELLO", "3", "SETNAME", "app")
	c.do("SELECT", "4")
	c.do("WATCH", "k")
	c.send(encode("SUBSCRIBE", "ch"))
	c.read()
	c.do("MULTI")
	if got := c.do("RESET"); got != "+RESET" {
		t.Fatalf("RESET = %s", got)
	}
	// Database 0, RESP2, no transaction, no watch, no subscription.
	if got := c.do("GET", "missing"); got != "$nil" {
		t.Fatalf("GET after RESET = %s (want RESP2 null)", got)
	}
	c.do("SET", "where", "db0")
	if got := other.do("GET", "where"); got != `"db0"` {
		t.Fatalf("RESET did not select database 0: %s", got)
	}
	if got := other.do("PUBLISH", "ch", "x"); got != ":0" {
		t.Fatalf("PUBLISH after RESET = %s", got)
	}
	other.do("SELECT", "4")
	other.do("SET", "k", "changed")
	c.do("MULTI")
	if got := c.do("EXEC"); got != "[]" {
		t.Fatalf("EXEC after RESET = %s: the watch survived", got)
	}
	if got := c.do("EXEC"); got != "-ERR EXEC without MULTI" {
		t.Fatalf("EXEC = %s", got)
	}
}

func TestHelloAuthWithRequirePass(t *testing.T) {
	s := startServer(t, func(c *Config) { c.RequirePass = "secret" })
	c := dial(t, s)
	if got := c.do("HELLO", "3"); !strings.HasPrefix(got, "-NOAUTH HELLO must be called") {
		t.Fatalf("HELLO without AUTH = %s", got)
	}
	if got := c.do("HELLO", "3", "AUTH", "default", "wrong"); got != "-"+"WRONGPASS invalid username-password pair or user is disabled." {
		t.Fatalf("wrong password = %s", got)
	}
	if got := c.do("HELLO", "3", "AUTH", "default", "secret"); !strings.Contains(got, `"proto" :3`) {
		t.Fatalf("right password = %s", got)
	}
	// Authenticated now: HELLO without AUTH works, and RESET forgets it.
	if got := c.do("HELLO", "2"); !strings.Contains(got, `"proto" :2`) {
		t.Fatalf("HELLO 2 = %s", got)
	}
	c.do("RESET")
	if got := c.do("HELLO"); !strings.HasPrefix(got, "-NOAUTH") {
		t.Fatalf("HELLO after RESET = %s", got)
	}
	// AUTH, the command clients fall back to.
	for _, st := range [][2]string{
		{"AUTH wrong", "-" + "WRONGPASS invalid username-password pair or user is disabled."},
		{"AUTH bob secret", "-" + "WRONGPASS invalid username-password pair or user is disabled."},
		{"AUTH secret", "+OK"},
		{"AUTH default secret", "+OK"},
	} {
		if got := c.do(strings.Fields(st[0])...); got != st[1] {
			t.Fatalf("%s = %s, want %s", st[0], got, st[1])
		}
	}
	if got := c.do("HELLO"); strings.HasPrefix(got, "-") {
		t.Fatalf("HELLO after AUTH = %s", got)
	}
}
