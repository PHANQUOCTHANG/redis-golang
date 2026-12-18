package core

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func startServer(t testing.TB, mutate func(*Config)) *Server {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Port = 0
	if mutate != nil {
		mutate(&cfg)
	}
	s := New(cfg, quietLogger())
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

type testConn struct {
	t  testing.TB
	nc net.Conn
	r  *resp.Reader
}

func dial(t testing.TB, s *Server) *testConn {
	t.Helper()
	nc, err := net.Dial("tcp", s.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nc.Close() })
	_ = nc.SetDeadline(time.Now().Add(10 * time.Second))
	return &testConn{t: t, nc: nc, r: resp.NewReader(nc)}
}

func encode(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return b.String()
}

func (c *testConn) send(raw string) {
	c.t.Helper()
	if _, err := io.WriteString(c.nc, raw); err != nil {
		c.t.Fatal(err)
	}
}

func (c *testConn) read() string {
	c.t.Helper()
	v, err := c.r.ReadValue()
	if err != nil {
		c.t.Fatalf("read reply: %v", err)
	}
	return v.String()
}

func (c *testConn) do(args ...string) string {
	c.t.Helper()
	c.send(encode(args...))
	return c.read()
}

func (c *testConn) expectClosed() {
	c.t.Helper()
	if v, err := c.r.ReadValue(); err != io.EOF {
		c.t.Fatalf("want connection closed, got %v, %v", v, err)
	}
}

func TestPing(t *testing.T) {
	c := dial(t, startServer(t, nil))
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"PING"}, "+PONG"},
		{[]string{"ping"}, "+PONG"},
		{[]string{"PING", "hello world"}, `"hello world"`},
		{[]string{"PING", "a", "b"}, "-ERR wrong number of arguments for 'ping' command"},
	}
	for _, tc := range cases {
		if got := c.do(tc.args...); got != tc.want {
			t.Errorf("%v = %s, want %s", tc.args, got, tc.want)
		}
	}
}

func TestUnknownCommand(t *testing.T) {
	c := dial(t, startServer(t, nil))
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"FOO"}, "-ERR unknown command 'FOO', with args beginning with: "},
		{[]string{"foo", "a", "b c"}, "-ERR unknown command 'foo', with args beginning with: 'a' 'b c' "},
		{[]string{"foo", strings.Repeat("x", 200)}, "-ERR unknown command 'foo', with args beginning with: '" + strings.Repeat("x", 128) + "' "},
		{[]string{"foo", "a\r\nb"}, "-ERR unknown command 'foo', with args beginning with: 'a  b' "},
	}
	for _, tc := range cases {
		if got := c.do(tc.args...); got != tc.want {
			t.Errorf("%q = %q, want %q", tc.args, got, tc.want)
		}
	}
}

func TestInlineCommand(t *testing.T) {
	c := dial(t, startServer(t, nil))
	c.send("PING\r\nPING \"a b\"\n")
	if got := c.read(); got != "+PONG" {
		t.Fatalf("got %s", got)
	}
	if got := c.read(); got != `"a b"` {
		t.Fatalf("got %s", got)
	}
}

// Pipelined commands arrive in one packet and must be answered in order.
func TestPipelineOrder(t *testing.T) {
	c := dial(t, startServer(t, nil))
	const n = 10_000
	var b strings.Builder
	for i := range n {
		b.WriteString(encode("PING", strconv.Itoa(i)))
	}
	c.send(b.String())
	for i := range n {
		if got, want := c.read(), strconv.Quote(strconv.Itoa(i)); got != want {
			t.Fatalf("reply %d = %s, want %s", i, got, want)
		}
	}
}

// Many clients pipelining at once: each one sees only its own replies, in order.
func TestConcurrentClients(t *testing.T) {
	s := startServer(t, nil)
	const clients, perClient = 50, 500
	var wg sync.WaitGroup
	errs := make(chan error, clients)
	for id := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			nc, err := net.Dial("tcp", s.Addr().String())
			if err != nil {
				errs <- err
				return
			}
			defer nc.Close()
			_ = nc.SetDeadline(time.Now().Add(20 * time.Second))
			var b strings.Builder
			for i := range perClient {
				b.WriteString(encode("PING", fmt.Sprintf("%d-%d", id, i)))
			}
			go io.WriteString(nc, b.String())
			r := resp.NewReader(nc)
			for i := range perClient {
				v, err := r.ReadValue()
				if err != nil {
					errs <- err
					return
				}
				if got, want := string(v.Str), fmt.Sprintf("%d-%d", id, i); got != want {
					errs <- fmt.Errorf("client %d reply %d = %q, want %q", id, i, got, want)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// Commands before a protocol error are answered, then the error is sent and
// the connection is closed.
func TestProtocolErrorClosesConnection(t *testing.T) {
	c := dial(t, startServer(t, nil))
	c.send(encode("PING") + "*1\r\n$x\r\n" + encode("PING"))
	if got := c.read(); got != "+PONG" {
		t.Fatalf("got %s", got)
	}
	if got := c.read(); got != "-ERR Protocol error: invalid bulk length" {
		t.Fatalf("got %s", got)
	}
	c.expectClosed()
}

// QUIT replies OK and closes; commands pipelined after it are not run.
func TestQuitStopsPipeline(t *testing.T) {
	c := dial(t, startServer(t, nil))
	c.send(encode("ECHO", "before") + encode("QUIT") + encode("ECHO", "after"))
	if got := c.read(); got != `"before"` {
		t.Fatalf("got %s", got)
	}
	if got := c.read(); got != "+OK" {
		t.Fatalf("got %s", got)
	}
	c.expectClosed()
}

// The handshake real clients send on connect.
func TestClientHandshake(t *testing.T) {
	c := dial(t, startServer(t, nil))
	// go-redis v9: HELLO 3, then everything in RESP3.
	if got := c.do("HELLO", "3"); !strings.HasPrefix(got, `%["server" "redis"`) || !strings.Contains(got, `"proto" :3`) {
		t.Fatalf("HELLO 3 = %s", got)
	}
	// redis-cli 7: COMMAND DOCS for its hints (a map in RESP3).
	if got := c.do("COMMAND", "DOCS"); got != "%[]" {
		t.Fatalf("COMMAND DOCS = %s", got)
	}
	if got := c.do("PING"); got != "+PONG" {
		t.Fatalf("PING = %s", got)
	}
}

// A client that sends and then half-closes still gets its replies.
func TestHalfCloseStillReplies(t *testing.T) {
	c := dial(t, startServer(t, nil))
	c.send("PING\r\n")
	if err := c.nc.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if got := c.read(); got != "+PONG" {
		t.Fatalf("got %s", got)
	}
	c.expectClosed()
}

// A client that never reads is disconnected once its queued replies pass the
// limit; the executor does not wait for it and other clients keep working.
func TestOutputLimitDisconnectsSlowClient(t *testing.T) {
	s := startServer(t, func(c *Config) { c.OutputLimitNormal.Hard = 1 << 20 })
	slow := dial(t, s)
	if err := slow.nc.(*net.TCPConn).SetReadBuffer(4 << 10); err != nil {
		t.Fatal(err)
	}

	// 64KB replies, never read: socket buffers fill up, then the queue.
	payload := strings.Repeat("x", 64<<10)
	cmd := encode("PING", payload)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 2000 {
			if _, err := io.WriteString(slow.nc, cmd); err != nil {
				return // server closed the connection: expected
			}
		}
	}()

	fast := dial(t, s)
	if got := fast.do("PING"); got != "+PONG" {
		t.Fatalf("other client: got %s", got)
	}

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("slow client was never disconnected")
	}
	if got := fast.do("PING"); got != "+PONG" {
		t.Fatalf("other client after disconnect: got %s", got)
	}
}

// Closing the server must not leave goroutines behind.
func TestNoGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()

	cfg := DefaultConfig()
	cfg.Port = 0
	s := New(cfg, quietLogger())
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	var conns []net.Conn
	for range 20 {
		nc, err := net.Dial("tcp", s.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(nc, "PING\r\n"); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 7)
		if _, err := io.ReadFull(nc, buf); err != nil {
			t.Fatal(err)
		}
		conns = append(conns, nc)
	}
	// Half of the clients leave on their own, the rest are cut by Close.
	for _, nc := range conns[:10] {
		_ = nc.Close()
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for _, nc := range conns[10:] {
		_ = nc.Close()
	}

	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			t.Fatalf("goroutines: before %d, after %d\n%s", before, runtime.NumGoroutine(), buf[:n])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func BenchmarkPingPipelined(b *testing.B) {
	s := startServer(b, nil)
	c := dial(b, s)
	_ = c.nc.SetDeadline(time.Time{})
	const depth = 16
	batch := strings.Repeat(encode("PING"), depth)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i += depth {
		c.send(batch)
		for range depth {
			if _, err := c.r.ReadValue(); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkPingNoPipeline(b *testing.B) {
	s := startServer(b, nil)
	c := dial(b, s)
	_ = c.nc.SetDeadline(time.Time{})
	cmd := encode("PING")
	b.ReportAllocs()
	for b.Loop() {
		c.send(cmd)
		if _, err := c.r.ReadValue(); err != nil {
			b.Fatal(err)
		}
	}
}
