package core

import (
	"os"
	"strings"
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/propagate"
)

func TestMultiExecRunsQueuedCommands(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	steps := []struct{ cmd, want string }{
		{"MULTI", "+OK"},
		{"SET k 1", "+QUEUED"},
		{"INCR k", "+QUEUED"},
		{"GET k", "+QUEUED"},
		{"EXEC", `[+OK :2 "2"]`},
		{"GET k", `"2"`},
	}
	for _, st := range steps {
		if got := c.do(strings.Fields(st.cmd)...); got != st.want {
			t.Fatalf("%s = %s, want %s", st.cmd, got, st.want)
		}
	}
}

// A command that fails at run time does not stop the others, and nothing
// is rolled back.
func TestExecRuntimeErrorDoesNotRollBack(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	c.do("SET", "s", "x")
	c.do("MULTI")
	c.do("INCR", "s")
	c.do("SET", "t", "1")
	got := c.do("EXEC")
	want := `[-ERR value is not an integer or out of range +OK]`
	if got != want {
		t.Fatalf("EXEC = %s, want %s", got, want)
	}
	if got := c.do("GET", "t"); got != `"1"` {
		t.Fatalf("GET t = %s", got)
	}
}

// An error while queuing aborts the whole transaction.
func TestQueuingErrorAbortsExec(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	c.do("MULTI")
	c.do("SET", "k", "1")
	if got := c.do("NOSUCH"); !strings.HasPrefix(got, "-ERR unknown command") {
		t.Fatalf("NOSUCH = %s", got)
	}
	if got := c.do("GET"); !strings.HasPrefix(got, "-ERR wrong number") {
		t.Fatalf("GET = %s", got)
	}
	if got := c.do("EXEC"); got != "-"+errExecAbort {
		t.Fatalf("EXEC = %s", got)
	}
	if got := c.do("EXISTS", "k"); got != ":0" {
		t.Fatalf("k was set by an aborted transaction")
	}
	// The client is out of MULTI again.
	if got := c.do("SET", "k", "1"); got != "+OK" {
		t.Fatalf("SET after EXECABORT = %s", got)
	}
}

func TestMultiErrors(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	for _, st := range []struct{ cmd, want string }{
		{"EXEC", "-" + errExecNoMulti},
		{"DISCARD", "-" + errDiscardMulti},
		{"MULTI", "+OK"},
		{"MULTI", "-" + errNestedMulti},
		{"SET k v", "+QUEUED"},
		{"DISCARD", "+OK"},
		{"EXISTS k", ":0"},
		{"MULTI", "+OK"},
		{"EXEC", "[]"},
		// EXEC refused as a command ends the transaction.
		{"MULTI", "+OK"},
		{"SET k v", "+QUEUED"},
		{"EXEC x", "-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command"},
		{"EXEC", "-" + errExecNoMulti},
	} {
		if got := c.do(strings.Fields(st.cmd)...); got != st.want {
			t.Fatalf("%s = %s, want %s", st.cmd, got, st.want)
		}
	}
}

// Other clients never see the middle of a transaction: EXEC runs the
// queue without anyone else in between.
func TestExecIsAtomic(t *testing.T) {
	s := startServer(t, nil)
	a, b := dial(t, s), dial(t, s)
	a.do("MULTI")
	a.do("SET", "k", "a")
	// b writes while a is queuing; a's queued SET has not run yet.
	if got := b.do("SET", "k", "b"); got != "+OK" {
		t.Fatal(got)
	}
	if got := a.do("GET", "k"); got != "+QUEUED" {
		t.Fatal(got)
	}
	if got := a.do("EXEC"); got != `[+OK "a"]` {
		t.Fatalf("EXEC = %s", got)
	}
}

// The propagated stream wraps a transaction with several effects in
// MULTI ... EXEC; a transaction with a single effect needs no wrapper.
func TestTransactionPropagatesAsMultiExec(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 0
	s := New(cfg, quietLogger())
	stream := &propagate.Stream{}
	s.feeds = append(s.feeds, stream)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c := dial(t, s)
	c.do("SELECT", "2")
	c.do("MULTI")
	c.do("SET", "a", "1")
	c.do("GET", "a")
	c.do("SELECT", "3")
	c.do("RPUSH", "l", "x")
	c.do("EXEC")
	c.do("MULTI")
	c.do("GET", "a")
	c.do("INCR", "n")
	c.do("EXEC")
	c.do("MULTI")
	c.do("GET", "a")
	c.do("EXEC")
	c.do("PING") // the executor has handled everything above

	var want strings.Builder
	want.WriteString(encode("SELECT", "2"))
	want.WriteString(encode("MULTI"))
	want.WriteString(encode("SET", "a", "1"))
	want.WriteString(encode("SELECT", "3"))
	want.WriteString(encode("RPUSH", "l", "x"))
	want.WriteString(encode("EXEC"))
	want.WriteString(encode("INCR", "n"))
	got := string(stream.Buf)
	if got != want.String() {
		t.Fatalf("stream:\n%q\nwant:\n%q", got, want.String())
	}
}

// A transaction is written to the AOF and replayed at startup.
func TestAOFReplaysTransaction(t *testing.T) {
	dir := t.TempDir()
	s := aofServer(t, dir, nil)
	c := dial(t, s)
	c.do("MULTI")
	c.do("SET", "a", "1")
	c.do("RPUSH", "l", "x", "y")
	c.do("INCR", "a")
	c.do("EXEC")
	_ = s.Close()

	s = aofServer(t, dir, nil)
	waitLoaded(t, s)
	c = dial(t, s)
	if got := c.do("GET", "a"); got != `"2"` {
		t.Fatalf("GET a = %s", got)
	}
	if got := c.do("LRANGE", "l", "0", "-1"); got != `["x" "y"]` {
		t.Fatalf("LRANGE l = %s", got)
	}
}

// The server died while writing a transaction: the file ends after MULTI
// and part of the commands. None of them may be applied, and the
// unfinished transaction is cut off so that later writes do not land
// inside it.
func TestAOFCutsUnfinishedTransaction(t *testing.T) {
	for _, tail := range []string{
		encode("MULTI") + encode("SET", "b", "2"),              // EXEC missing
		encode("MULTI") + encode("SET", "b", "2") + "*3\r\n$3", // torn command too
	} {
		dir := t.TempDir()
		s := aofServer(t, dir, nil)
		dial(t, s).do("SET", "a", "1")
		_ = s.Close()

		f, err := os.OpenFile(incrFile(dir), os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		before, _ := f.Seek(0, 2)
		_, _ = f.WriteString(tail)
		_ = f.Close()

		s = aofServer(t, dir, nil)
		waitLoaded(t, s)
		c := dial(t, s)
		if got := c.do("MGET", "a", "b"); got != `["1" $nil]` {
			t.Fatalf("MGET = %s, want only a", got)
		}
		st, err := os.Stat(incrFile(dir))
		if err != nil {
			t.Fatal(err)
		}
		if st.Size() != before {
			t.Fatalf("AOF size %d after load, want %d (cut before MULTI)", st.Size(), before)
		}
		// Writes after the cut replay normally.
		c.do("SET", "c", "3")
		_ = s.Close()
		s = aofServer(t, dir, nil)
		waitLoaded(t, s)
		if got := dial(t, s).do("MGET", "a", "b", "c"); got != `["1" $nil "3"]` {
			t.Fatalf("after restart MGET = %s", got)
		}
		_ = s.Close()
	}
}

// With aof-load-truncated no an unfinished transaction stops the start.
func TestAOFUnfinishedTransactionIsFatalWithoutTruncation(t *testing.T) {
	dir := t.TempDir()
	s := aofServer(t, dir, nil)
	dial(t, s).do("SET", "a", "1")
	_ = s.Close()
	f, err := os.OpenFile(incrFile(dir), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(encode("MULTI") + encode("SET", "b", "2"))
	_ = f.Close()

	s = aofServer(t, dir, func(c *Config) { c.AOFLoadTruncated = false })
	<-s.Done()
	if s.Err() == nil || !strings.Contains(s.Err().Error(), "MULTI/EXEC") {
		t.Fatalf("Err = %v, want an incomplete transaction error", s.Err())
	}
}
