package core

import (
	"io"
	"strings"
	"testing"
	"time"
)

func queryLimitServer(t *testing.T) *Server {
	t.Helper()
	return startServer(t, func(c *Config) { c.QueryBufferLimit = 1 << 20 })
}

// flood sends cmd on c until the server disconnects it, or fails the test
// after 32 MB.
func flood(t *testing.T, c *testConn, cmd string) {
	t.Helper()
	go io.Copy(io.Discard, c.nc) // the replies (QUEUED) are not the point
	chunk := strings.Repeat(cmd, 1+(64<<10)/len(cmd))
	for sent := 0; sent < 32<<20; sent += len(chunk) {
		if _, err := io.WriteString(c.nc, chunk); err != nil {
			return
		}
	}
	t.Fatal("32 MB of waiting commands accepted with a limit of 1 MB")
}

// A client that goes on sending while it is blocked is disconnected at the
// limit. The others do not notice, and its commands never run.
func TestBlockedClientQueryBufferLimit(t *testing.T) {
	for _, tt := range []struct{ name, cmd string }{
		{"large commands", encode("SET", "k", strings.Repeat("v", 100<<10))},
		{"small commands", encode("INCR", "k")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := queryLimitServer(t)
			other := dial(t, s)
			second := block(t, s, 1, "BLPOP", "q", "0")
			c := block(t, s, 2, "BLPOP", "q", "0")
			flood(t, c, tt.cmd)
			waitClients(t, s, 2)
			waitBlocked(t, s, 1)
			if got := other.do("RPUSH", "q", "x"); got != ":1" {
				t.Fatalf("RPUSH = %s", got)
			}
			if got := second.read(); got != `["q" "x"]` {
				t.Fatalf("BLPOP of the other client = %s", got)
			}
			if got := other.do("EXISTS", "k"); got != ":0" {
				t.Fatalf("a command of the disconnected client ran: EXISTS k = %s", got)
			}
			if got := other.do("INFO", "stats"); !strings.Contains(got, "client_query_buffer_limit_disconnections:1") {
				t.Fatalf("INFO stats = %s", got)
			}
		})
	}
}

// The commands queued in MULTI count, too: none of them runs.
func TestMultiQueryBufferLimit(t *testing.T) {
	s := queryLimitServer(t)
	other, c := dial(t, s), dial(t, s)
	c.do("MULTI")
	flood(t, c, encode("INCR", "k"))
	waitClients(t, s, 1)
	if got := other.do("EXISTS", "k"); got != ":0" {
		t.Fatalf("EXISTS k = %s", got)
	}
}

// Under the limit nothing changes, and what was counted is given back: a
// client may use it again and again.
func TestQueryBufferLimitIsGivenBack(t *testing.T) {
	s := queryLimitServer(t)
	pusher, c := dial(t, s), dial(t, s)
	_ = c.nc.SetDeadline(time.Now().Add(20 * time.Second))
	big := strings.Repeat("v", 600<<10)
	for range 4 {
		// Two blocking commands in one pipeline: the commands left after
		// the first one wait again behind the second.
		c.send(encode("BLPOP", "q", "0") + encode("BLPOP", "q", "0") + encode("SET", "k", big))
		waitBlocked(t, s, 1)
		pusher.do("RPUSH", "q", "a")
		if got := c.read(); got != `["q" "a"]` {
			t.Fatal(got)
		}
		pusher.do("RPUSH", "q", "b")
		if got := c.read(); got != `["q" "b"]` {
			t.Fatal(got)
		}
		if got := c.read(); got != "+OK" {
			t.Fatal(got)
		}
		for _, end := range []string{"EXEC", "DISCARD"} {
			c.do("MULTI")
			if got := c.do("SET", "k", big); got != "+QUEUED" {
				t.Fatal(got)
			}
			c.do(end)
		}
	}
	// A larger command is fine when it does not have to wait.
	if got := c.do("SET", "k", strings.Repeat("v", 2<<20)); got != "+OK" {
		t.Fatal(got)
	}
}
