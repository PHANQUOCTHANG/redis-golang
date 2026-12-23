package core

import (
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

const (
	tooManyArgs = "-ERR Protocol error: unauthenticated multibulk length"
	tooLongArg  = "-ERR Protocol error: unauthenticated bulk length"
)

func startWithPassword(t *testing.T) *Server {
	t.Helper()
	return startServer(t, func(c *Config) { c.RequirePass = "secret" })
}

// Before AUTH a command has at most 10 arguments of 16 KB each. Only the
// announced lengths are sent: they are refused before any payload.
func TestUnauthenticatedCommandLimits(t *testing.T) {
	s := startWithPassword(t)
	for _, tt := range []struct{ name, raw, want string }{
		{"arguments", "*11\r\n", tooManyArgs},
		{"huge count", "*1000000\r\n", tooManyArgs},
		{"argument length", "*2\r\n$4\r\nAUTH\r\n$16385\r\n", tooLongArg},
		{"huge argument", "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$536870912\r\n", tooLongArg},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := dial(t, s)
			c.send(tt.raw)
			if got := c.read(); got != tt.want {
				t.Fatalf("got %s, want %s", got, tt.want)
			}
			c.expectClosed()
		})
	}

	// The largest command allowed gets the usual answer.
	args := []string{"SET"}
	for range 9 {
		args = append(args, strings.Repeat("x", 16<<10))
	}
	c := dial(t, s)
	if got := c.do(args...); got != "-NOAUTH Authentication required." {
		t.Fatalf("command at the limits = %s", got)
	}
	// The commands before the refused one are answered first, in order.
	c.send(encode("PING") + encode("AUTH", "wrong") + "*11\r\n")
	for _, want := range []string{"-NOAUTH", "-WRONGPASS", tooManyArgs} {
		if got := c.read(); !strings.HasPrefix(got, want) {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
	c.expectClosed()
}

// The reader parses ahead of the executor. A large command sent right
// after AUTH, without waiting for its reply, must still be accepted.
func TestLargeCommandPipelinedAfterAuth(t *testing.T) {
	s := startWithPassword(t)
	big := strings.Repeat("v", 1<<20)
	many := []string{"RPUSH", "l"}
	for i := range 100 {
		many = append(many, fmt.Sprint(i))
	}
	for i := range 50 {
		for _, auth := range [][]string{{"AUTH", "secret"}, {"HELLO", "2", "AUTH", "default", "secret"}} {
			c := dial(t, s)
			c.send(encode(auth...) + encode("DEL", "l") + encode(many...) + encode("SET", "k", big) + encode("STRLEN", "k"))
			if got := c.read(); strings.HasPrefix(got, "-") {
				t.Fatalf("run %d: %v = %s", i, auth, got)
			}
			c.read() // DEL
			for _, want := range []string{":100", "+OK", ":1048576"} {
				if got := c.read(); got != want {
					t.Fatalf("run %d after %v: got %s, want %s", i, auth, got, want)
				}
			}
			_ = c.nc.Close()
		}
	}
}

// RESET forgets the authentication, and the limits apply again. The
// replies queued before it are still delivered in full.
func TestResetRestoresUnauthenticatedLimits(t *testing.T) {
	s := startWithPassword(t)
	c := dial(t, s)
	c.do("AUTH", "secret")
	c.do("SET", "k", strings.Repeat("v", 5<<20))
	c.send(encode("GET", "k") + encode("RESET"))
	v, err := c.r.ReadValue()
	if err != nil || len(v.Str) != 5<<20 {
		t.Fatalf("GET before RESET: %d bytes, %v", len(v.Str), err)
	}
	if got := c.read(); got != "+RESET" {
		t.Fatalf("RESET = %s", got)
	}
	c.send("*11\r\n")
	if got := c.read(); got != tooManyArgs {
		t.Fatalf("after RESET: %s", got)
	}
	c.expectClosed()
}

// Without a password every client is authenticated: no limit applies.
func TestNoPasswordNoUnauthenticatedLimits(t *testing.T) {
	s := startServer(t, nil)
	if got := dial(t, s).do("SET", "k", strings.Repeat("v", 1<<20)); got != "+OK" {
		t.Fatalf("SET = %s", got)
	}
}

// A client that never authenticates and never reads its replies is
// disconnected long before the limit of normal clients (256 MB). RESET,
// allowed before AUTH, must not lift that.
func TestUnauthenticatedOutputLimit(t *testing.T) {
	s := startWithPassword(t)
	c := dial(t, s)
	if err := c.nc.(*net.TCPConn).SetReadBuffer(4 << 10); err != nil {
		t.Fatal(err)
	}
	c.send(encode("RESET"))
	_ = c.nc.SetDeadline(time.Now().Add(20 * time.Second))
	batch := strings.Repeat(encode("PING"), 10_000) // 330 KB of replies
	for range 200 {
		if _, err := io.WriteString(c.nc, batch); err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				t.Fatal("the server stopped reading but did not disconnect the client")
			}
			return // disconnected
		}
	}
	t.Fatal("66 MB of replies left unread by an unauthenticated client, and it is still connected")
}
