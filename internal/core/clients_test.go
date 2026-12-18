package core

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// clientFields parses one CLIENT LIST / CLIENT INFO line.
func clientFields(t *testing.T, line string) map[string]string {
	t.Helper()
	m := map[string]string{}
	for _, kv := range strings.Fields(line) {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			t.Fatalf("bad field %q in %q", kv, line)
		}
		m[k] = v
	}
	return m
}

// clientLines reads a CLIENT LIST reply (a bulk string in RESP2) into
// its lines.
func clientLines(t *testing.T, reply string) []map[string]string {
	t.Helper()
	text, err := strconv.Unquote(reply)
	if err != nil {
		t.Fatalf("CLIENT LIST reply %s: %v", reply, err)
	}
	var out []map[string]string
	for _, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		if line != "" {
			out = append(out, clientFields(t, line))
		}
	}
	return out
}

func TestClientNameAndInfo(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	id := c.do("CLIENT", "ID")
	if got := c.do("CLIENT", "GETNAME"); got != "$nil" {
		t.Fatalf("GETNAME = %s", got)
	}
	for _, cmd := range [][]string{
		{"CLIENT", "SETNAME", "worker-1"},
		{"CLIENT", "SETINFO", "LIB-NAME", "mylib"},
		{"CLIENT", "SETINFO", "lib-ver", "1.2"},
	} {
		if got := c.do(cmd...); got != "+OK" {
			t.Fatalf("%v = %s", cmd, got)
		}
	}
	if got := c.do("CLIENT", "SETNAME", "a b"); !strings.Contains(got, "cannot contain spaces") {
		t.Fatalf("SETNAME with a space = %s", got)
	}
	if got := c.do("CLIENT", "SETINFO", "foo", "x"); got != "-ERR Unrecognized option 'foo'" {
		t.Fatalf("SETINFO foo = %s", got)
	}
	if got := c.do("CLIENT", "GETNAME"); got != `"worker-1"` {
		t.Fatalf("GETNAME = %s", got)
	}
	c.do("SELECT", "2")
	c.do("MULTI")
	c.do("SET", "k", "v")
	// Inside MULTI CLIENT INFO is queued too: look from another client.
	info := clientLines(t, dial(t, s).do("CLIENT", "LIST", "ID", strings.TrimPrefix(id, ":")))
	if len(info) != 1 {
		t.Fatalf("CLIENT INFO: %v", info)
	}
	f := info[0]
	want := map[string]string{
		"id": strings.TrimPrefix(id, ":"), "name": "worker-1", "db": "2", "flags": "x", "multi": "1",
		"cmd": "set", "user": "default", "resp": "2", "lib-name": "mylib", "lib-ver": "1.2",
		"laddr": s.Addr().String(),
	}
	for k, v := range want {
		if f[k] != v {
			t.Errorf("%s = %q, want %q (line %v)", k, f[k], v, f)
		}
	}
	c.do("DISCARD")
	if got := c.do("CLIENT", "SETNAME", ""); got != "+OK" {
		t.Fatal(got)
	}
	if got := c.do("CLIENT", "GETNAME"); got != "$nil" {
		t.Fatalf("GETNAME after clearing = %s", got)
	}
}

func TestClientList(t *testing.T) {
	s := startServer(t, nil)
	a, b := dial(t, s), dial(t, s)
	b.do("SUBSCRIBE", "news")
	list := clientLines(t, a.do("CLIENT", "LIST"))
	if len(list) != 2 || atoi(list[0]["id"]) >= atoi(list[1]["id"]) {
		t.Fatalf("CLIENT LIST, oldest first: %v", list)
	}
	if list[1]["flags"] != "P" || list[1]["sub"] != "1" || list[0]["flags"] != "N" {
		t.Fatalf("flags: %v", list)
	}
	pubsub := clientLines(t, a.do("CLIENT", "LIST", "TYPE", "pubsub"))
	if len(pubsub) != 1 || pubsub[0]["id"] != list[1]["id"] {
		t.Fatalf("TYPE pubsub: %v", pubsub)
	}
	if got := a.do("CLIENT", "LIST", "TYPE", "replica"); got != `""` {
		t.Fatalf("TYPE replica = %s", got)
	}
	byID := clientLines(t, a.do("CLIENT", "LIST", "ID", list[0]["id"], "999"))
	if len(byID) != 1 || byID[0]["id"] != list[0]["id"] {
		t.Fatalf("ID filter: %v", byID)
	}
	for args, want := range map[string]string{
		"TYPE foo":   "-ERR Unknown client type 'foo'",
		"ID 0":       `""`,
		"ID x":       "-ERR Invalid client ID",
		"foo":        "-ERR syntax error",
		"TYPE a b c": "-ERR syntax error",
	} {
		if got := a.do(append([]string{"CLIENT", "LIST"}, strings.Fields(args)...)...); got != want {
			t.Errorf("CLIENT LIST %s = %s, want %s", args, got, want)
		}
	}
	// RESP3: a verbatim string.
	a.do("HELLO", "3")
	if got := a.do("CLIENT", "INFO"); !strings.HasPrefix(got, `="txt:id=`) {
		t.Fatalf("CLIENT INFO in RESP3 = %s", got)
	}
}

func TestClientKill(t *testing.T) {
	s := startServer(t, nil)
	admin := dial(t, s)
	victim, sub, blocked := dial(t, s), dial(t, s), dial(t, s)
	victimID := strings.TrimPrefix(victim.do("CLIENT", "ID"), ":")
	victim.do("WATCH", "k")
	sub.do("SUBSCRIBE", "news")
	blocked.send(encode("BLPOP", "list", "0"))
	waitFor(t, func() bool { return s.statsBlocked() == 1 })

	if got := admin.do("CLIENT", "KILL", "ID", victimID); got != ":1" {
		t.Fatalf("KILL ID = %s", got)
	}
	victim.expectClosed()
	// Its state is gone at once: nothing watched any more.
	if n := s.statsWatchedKeys(); n != 0 {
		t.Fatalf("watched keys after kill: %d", n)
	}

	// Subscribers and blocked clients are freed too.
	if got := admin.do("CLIENT", "KILL", "TYPE", "pubsub"); got != ":1" {
		t.Fatalf("KILL TYPE pubsub = %s", got)
	}
	sub.expectClosed()
	if got := admin.do("PUBLISH", "news", "x"); got != ":0" {
		t.Fatalf("PUBLISH after the subscriber was killed = %s", got)
	}
	blockedAddr := clientLines(t, admin.do("CLIENT", "LIST", "ID", strconv.Itoa(int(s.blockedID()))))[0]["addr"]
	if got := admin.do("CLIENT", "KILL", blockedAddr); got != "+OK" {
		t.Fatalf("KILL addr = %s", got)
	}
	blocked.expectClosed()
	if n := s.statsBlocked(); n != 0 {
		t.Fatalf("blocked clients after kill: %d", n)
	}
	admin.do("RPUSH", "list", "a") // nobody is served
	if got := admin.do("LLEN", "list"); got != ":1" {
		t.Fatalf("LLEN = %s", got)
	}

	// The new form skips the caller by default and counts what it killed.
	if got := admin.do("CLIENT", "KILL", "TYPE", "normal"); got != ":0" {
		t.Fatalf("KILL TYPE normal (only me) = %s", got)
	}
	if got := admin.do("CLIENT", "KILL", "1.2.3.4:5"); got != "-ERR No such client" {
		t.Fatalf("KILL unknown addr = %s", got)
	}
	for args, want := range map[string]string{
		"ID 0":          "-ERR client-id should be greater than 0",
		"TYPE foo":      "-ERR Unknown client type 'foo'",
		"USER bob":      "-ERR No such user 'bob'",
		"SKIPME maybe":  "-ERR syntax error",
		"MAXAGE x":      "-ERR maxage is not an integer or out of range",
		"ID 1 SKIPME":   "-ERR syntax error",
		"FOO bar":       "-ERR syntax error",
		"MAXAGE 100000": ":0",
	} {
		if got := admin.do(append([]string{"CLIENT", "KILL"}, strings.Fields(args)...)...); got != want {
			t.Errorf("CLIENT KILL %s = %s, want %s", args, got, want)
		}
	}
	// Killing itself: the reply still arrives, then the connection closes.
	if got := admin.do("CLIENT", "KILL", "SKIPME", "no", "USER", "default"); got != ":1" {
		t.Fatalf("KILL SKIPME no = %s", got)
	}
	admin.expectClosed()
}

func TestMaxClients(t *testing.T) {
	s := startServer(t, func(c *Config) { c.MaxClients = 2 })
	a := dial(t, s)
	dial(t, s).do("PING")
	extra := dial(t, s)
	if got := extra.read(); got != "-ERR max number of clients reached" {
		t.Fatalf("third client got %s", got)
	}
	extra.expectClosed()
	st := parseInfo(t, a.do("INFO", "stats"))["stats"]
	if st["rejected_connections"] != "1" {
		t.Fatalf("rejected_connections = %s", st["rejected_connections"])
	}
	if got := parseInfo(t, a.do("INFO", "clients"))["clients"]["maxclients"]; got != "2" {
		t.Fatalf("maxclients = %s", got)
	}
	// Raising the limit admits new clients.
	a.do("CONFIG", "SET", "maxclients", "3")
	if got := dial(t, s).do("PING"); got != "+PONG" {
		t.Fatal(got)
	}
}

func TestIdleTimeout(t *testing.T) {
	s := startServer(t, func(c *Config) { c.Hz = 50 })
	idle, sub, blocked, admin := dial(t, s), dial(t, s), dial(t, s), dial(t, s)
	idle.do("PING")
	sub.do("SUBSCRIBE", "news")
	blocked.send(encode("BLPOP", "list", "0"))
	waitFor(t, func() bool { return s.statsBlocked() == 1 })
	admin.do("CONFIG", "SET", "timeout", "1")

	// admin keeps talking, so only idle goes.
	start := time.Now()
	waitFor(t, func() bool {
		admin.do("PING")
		time.Sleep(50 * time.Millisecond)
		return s.statsClients() == 3
	})
	if d := time.Since(start); d < time.Second || d > 3*time.Second {
		t.Fatalf("idle client closed after %v", d)
	}
	idle.expectClosed()
	// Subscribers and blocked clients stay.
	if got := admin.do("PUBLISH", "news", "hi"); got != ":1" {
		t.Fatalf("PUBLISH = %s", got)
	}
	admin.do("RPUSH", "list", "a")
	if got := blocked.read(); got != `["list" "a"]` {
		t.Fatalf("blocked client got %s", got)
	}
}

func atoi(s string) int {
	n, _ := strconv.Atoi(s)
	return n
}

func (s *Server) statsClients() int {
	return onExecutor(s, func() int { return len(s.clients) })
}

func (s *Server) statsBlocked() int {
	return onExecutor(s, func() int { return len(s.blocking.clients) })
}

// blockedID is the id of the one blocked client (tests only).
func (s *Server) blockedID() uint64 {
	return onExecutor(s, func() uint64 {
		for c := range s.blocking.clients {
			return c.ID
		}
		return 0
	})
}

// waitFor polls cond until it holds, for up to 5 seconds.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
