package core

import (
	"strings"
	"testing"
)

func TestNoAuth(t *testing.T) {
	cfg := DefaultConfig()
	// requirepass from the command line, as redis-server --requirepass.
	if err := LoadConfig(&cfg, []string{"--requirepass", "secret"}); err != nil {
		t.Fatal(err)
	}
	s := startServer(t, func(c *Config) { c.RequirePass = cfg.RequirePass })
	c := dial(t, s)
	const noauth = "-NOAUTH Authentication required."
	for _, cmd := range [][]string{
		{"PING"}, {"SET", "k", "v"}, {"GET", "k"}, {"CONFIG", "GET", "requirepass"},
		{"INFO"}, {"CLIENT", "LIST"}, {"MULTI"}, {"SUBSCRIBE", "ch"}, {"SELECT", "1"},
	} {
		if got := c.do(cmd...); got != noauth {
			t.Errorf("%v before AUTH = %s", cmd, got)
		}
	}
	// Lookup and arity are checked first; EXEC is refused as a transaction.
	if got := c.do("GET"); !strings.HasPrefix(got, "-ERR wrong number of arguments") {
		t.Errorf("GET without key = %s", got)
	}
	if got := c.do("EXEC"); got != "-EXECABORT Transaction discarded because of: "+noauth[1:] {
		t.Errorf("EXEC = %s", got)
	}
	if got := c.do("AUTH", "wrong"); !strings.HasPrefix(got, "-WRONGPASS") {
		t.Fatalf("AUTH wrong = %s", got)
	}
	if got := c.do("AUTH", "secret"); got != "+OK" {
		t.Fatalf("AUTH = %s", got)
	}
	if got := c.do("SET", "k", "v"); got != "+OK" {
		t.Fatalf("SET after AUTH = %s", got)
	}
	// RESET forgets the authentication; QUIT needs none.
	c.do("RESET")
	if got := c.do("GET", "k"); got != noauth {
		t.Fatalf("GET after RESET = %s", got)
	}
	if got := c.do("QUIT"); got != "+OK" {
		t.Fatalf("QUIT = %s", got)
	}
	c.expectClosed()

	// HELLO AUTH authenticates in the handshake.
	h := dial(t, s)
	if got := h.do("HELLO", "3", "AUTH", "default", "secret"); !strings.HasPrefix(got, `%["server" "redis"`) {
		t.Fatalf("HELLO AUTH = %s", got)
	}
	if got := h.do("GET", "k"); got != `"v"` {
		t.Fatalf("GET after HELLO AUTH = %s", got)
	}
	// Removing the password: new clients need no AUTH.
	h.do("CONFIG", "SET", "requirepass", "")
	if got := dial(t, s).do("GET", "k"); got != `"v"` {
		t.Fatalf("GET without a password set = %s", got)
	}
}
