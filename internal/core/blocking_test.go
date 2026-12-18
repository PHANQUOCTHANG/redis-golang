package core

import (
	"strings"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/propagate"
)

// waitBlocked waits until n clients are blocked.
func waitBlocked(t *testing.T, s *Server, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := onExecutor(s, func() int { return len(s.blocking.clients) })
		if got == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d blocked clients, want %d", got, n)
		}
		time.Sleep(time.Millisecond)
	}
}

// block sends a blocking command on a new connection and waits until the
// server has parked it, so the order of blocked clients is known.
func block(t *testing.T, s *Server, n int, args ...string) *testConn {
	t.Helper()
	c := dial(t, s)
	c.send(encode(args...))
	waitBlocked(t, s, n)
	return c
}

func TestBLPOPServedImmediately(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	c.do("RPUSH", "b", "x", "y")
	if got := c.do("BLPOP", "a", "b", "0"); got != `["b" "x"]` {
		t.Fatalf("BLPOP = %s", got)
	}
	if got := c.do("BRPOP", "b", "0"); got != `["b" "y"]` {
		t.Fatalf("BRPOP = %s", got)
	}
	if got := c.do("EXISTS", "b"); got != ":0" {
		t.Fatal("emptied list still exists")
	}
}

func TestBLPOPWaitsForPush(t *testing.T) {
	s := startServer(t, nil)
	waiter := block(t, s, 1, "BLPOP", "a", "q", "0")
	pusher := dial(t, s)
	if got := pusher.do("RPUSH", "q", "job"); got != ":1" {
		t.Fatalf("RPUSH = %s", got)
	}
	if got := waiter.read(); got != `["q" "job"]` {
		t.Fatalf("BLPOP = %s", got)
	}
	if got := pusher.do("LLEN", "q"); got != ":0" {
		t.Fatalf("LLEN = %s: the element was not handed to the waiter", got)
	}
	waitBlocked(t, s, 0)
}

// Clients blocked on one key are served in the order they blocked.
func TestBlockedClientsAreServedFIFO(t *testing.T) {
	s := startServer(t, nil)
	w1 := block(t, s, 1, "BLPOP", "q", "0")
	w2 := block(t, s, 2, "BRPOP", "q", "0")
	w3 := block(t, s, 3, "BLPOP", "q", "0")
	p := dial(t, s)
	if got := p.do("RPUSH", "q", "1", "2"); got != ":2" {
		t.Fatalf("RPUSH = %s", got)
	}
	if got := w1.read(); got != `["q" "1"]` {
		t.Fatalf("first waiter = %s", got)
	}
	if got := w2.read(); got != `["q" "2"]` {
		t.Fatalf("second waiter = %s", got)
	}
	waitBlocked(t, s, 1)
	p.do("RPUSH", "q", "3")
	if got := w3.read(); got != `["q" "3"]` {
		t.Fatalf("third waiter = %s", got)
	}
}

// The blocked client is served right after the command that pushed, before
// the pusher's next command.
func TestBlockedClientServedBeforeNextCommand(t *testing.T) {
	s := startServer(t, nil)
	w := block(t, s, 1, "BLPOP", "q", "0")
	p := dial(t, s)
	p.send(encode("RPUSH", "q", "x") + encode("LLEN", "q"))
	if got := p.read(); got != ":1" {
		t.Fatalf("RPUSH = %s", got)
	}
	if got := p.read(); got != ":0" {
		t.Fatalf("LLEN right after RPUSH = %s, want 0", got)
	}
	w.read()
}

func TestBlockingTimeout(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"BLPOP", "q", "0.1"}, "*nil"},
		{[]string{"BRPOP", "q", "r", "0.1"}, "*nil"},
		// A null array even for the commands that reply with a bulk.
		{[]string{"BLMOVE", "q", "d", "LEFT", "RIGHT", "0.1"}, "*nil"},
		{[]string{"BRPOPLPUSH", "q", "d", "0.1"}, "*nil"},
	} {
		start := time.Now()
		got := c.do(tc.args...)
		elapsed := time.Since(start)
		if got != tc.want {
			t.Fatalf("%v = %s, want %s", tc.args, got, tc.want)
		}
		// The deadline counts from the command's time, read in whole ms.
		if elapsed < 95*time.Millisecond || elapsed > 2*time.Second {
			t.Fatalf("%v returned after %v, want about 100ms", tc.args, elapsed)
		}
	}
	waitBlocked(t, s, 0)
}

// Commands pipelined after a blocking command wait for it.
func TestPipelineAfterBlockingCommandWaits(t *testing.T) {
	s := startServer(t, nil)
	w := dial(t, s)
	w.send(encode("BLPOP", "q", "0") + encode("SET", "after", "1") + encode("GET", "after"))
	waitBlocked(t, s, 1)
	p := dial(t, s)
	if got := p.do("GET", "after"); got != "$nil" {
		t.Fatalf("SET after BLPOP ran while BLPOP was blocked: GET = %s", got)
	}
	p.do("RPUSH", "q", "x")
	for _, want := range []string{`["q" "x"]`, "+OK", `"1"`} {
		if got := w.read(); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
}

// A pipelined command after a blocking one may block too.
func TestPipelineOfBlockingCommands(t *testing.T) {
	s := startServer(t, nil)
	w := dial(t, s)
	w.send(encode("BLPOP", "q", "0") + encode("BLPOP", "q", "0") + encode("PING"))
	waitBlocked(t, s, 1)
	p := dial(t, s)
	p.do("RPUSH", "q", "1")
	if got := w.read(); got != `["q" "1"]` {
		t.Fatal(got)
	}
	waitBlocked(t, s, 1) // the second BLPOP
	p.do("RPUSH", "q", "2")
	for _, want := range []string{`["q" "2"]`, "+PONG"} {
		if got := w.read(); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
}

// A client that disconnects while blocked takes nothing.
func TestBlockedClientDisconnects(t *testing.T) {
	s := startServer(t, nil)
	w := block(t, s, 1, "BLPOP", "q", "0")
	_ = w.nc.Close()
	waitBlocked(t, s, 0)
	p := dial(t, s)
	p.do("RPUSH", "q", "x")
	if got := p.do("LLEN", "q"); got != ":1" {
		t.Fatalf("LLEN = %s", got)
	}
}

// Inside MULTI a blocking command never blocks: it times out at once.
func TestBlockingInsideMulti(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	run(t, c,
		[2]string{"MULTI", "+OK"},
		[2]string{"BLPOP q 0", "+QUEUED"},
		[2]string{"BLMOVE q d LEFT LEFT 0", "+QUEUED"},
		[2]string{"RPUSH q x", "+QUEUED"},
		[2]string{"BLPOP q 0", "+QUEUED"},
		[2]string{"EXEC", `[*nil $nil :1 ["q" "x"]]`},
	)
}

// A transaction that pushes serves the blocked clients after EXEC.
func TestBlockedClientServedAfterExec(t *testing.T) {
	s := startServer(t, nil)
	w := block(t, s, 1, "BLPOP", "q", "0")
	p := dial(t, s)
	run(t, p,
		[2]string{"MULTI", "+OK"},
		[2]string{"RPUSH q a", "+QUEUED"},
		[2]string{"RPUSH q b", "+QUEUED"},
		[2]string{"EXEC", "[:1 :2]"},
	)
	if got := w.read(); got != `["q" "a"]` {
		t.Fatal(got)
	}
	if got := p.do("LRANGE", "q", "0", "-1"); got != `["b"]` {
		t.Fatal(got)
	}
}

// BLMOVE moves to a key another client waits on: that client is served
// in turn.
func TestBLMOVEChain(t *testing.T) {
	s := startServer(t, nil)
	mover := block(t, s, 1, "BLMOVE", "a", "b", "LEFT", "RIGHT", "0")
	popper := block(t, s, 2, "BLPOP", "b", "0")
	p := dial(t, s)
	p.do("RPUSH", "a", "x")
	if got := mover.read(); got != `"x"` {
		t.Fatalf("BLMOVE = %s", got)
	}
	if got := popper.read(); got != `["b" "x"]` {
		t.Fatalf("BLPOP = %s", got)
	}
	if got := p.do("EXISTS", "a", "b"); got != ":0" {
		t.Fatalf("EXISTS = %s", got)
	}
}

// A key of another type does not serve; the client keeps waiting.
func TestBlockedKeyChangesType(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	c.do("SET", "str", "v")
	if got := c.do("BLPOP", "str", "0"); !strings.HasPrefix(got, "-WRONGTYPE") {
		t.Fatalf("BLPOP on a string = %s", got)
	}
	w := block(t, s, 1, "BLPOP", "q", "0")
	c.do("SET", "q", "v")
	c.do("DEL", "q")
	waitBlocked(t, s, 1)
	c.do("LPUSH", "q", "x")
	if got := w.read(); got != `["q" "x"]` {
		t.Fatal(got)
	}
}

func TestBlockingTimeoutErrors(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	for _, tc := range []struct{ timeout, want string }{
		{"abc", "-ERR timeout is not a float or out of range"},
		{"-1", "-ERR timeout is negative"},
		{"-0.001", "-ERR timeout is negative"},
		{"1e300", "-ERR timeout is out of range"},
		{"inf", "-ERR timeout is out of range"},
		{"nan", "-ERR timeout is not a float or out of range"},
	} {
		if got := c.do("BLPOP", "q", tc.timeout); got != tc.want {
			t.Errorf("BLPOP q %s = %s, want %s", tc.timeout, got, tc.want)
		}
	}
	if got := c.do("BLMOVE", "a", "b", "UP", "LEFT", "0"); got != "-ERR syntax error" {
		t.Errorf("BLMOVE bad side = %s", got)
	}
}

// What is propagated is the non-blocking twin: LPOP, LMOVE.
func TestBlockingPropagation(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 0
	s := New(cfg, quietLogger())
	stream := &propagate.Stream{}
	s.feeds = append(s.feeds, stream)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w := block(t, s, 1, "BLPOP", "q", "0")
	m := block(t, s, 2, "BLMOVE", "src", "dst", "RIGHT", "LEFT", "0")
	p := dial(t, s)
	p.do("RPUSH", "q", "x")
	w.read()
	p.do("RPUSH", "src", "y")
	m.read()
	p.do("BRPOP", "dst", "0") // served at once

	var want strings.Builder
	for _, cmd := range [][]string{
		{"SELECT", "0"},
		{"RPUSH", "q", "x"}, {"LPOP", "q"},
		{"RPUSH", "src", "y"}, {"LMOVE", "src", "dst", "RIGHT", "LEFT"},
		{"RPOP", "dst"},
	} {
		want.WriteString(encode(cmd...))
	}
	got := onExecutor(s, func() string { return string(stream.Buf) })
	if got != want.String() {
		t.Fatalf("stream:\n%q\nwant:\n%q", got, want.String())
	}
}
