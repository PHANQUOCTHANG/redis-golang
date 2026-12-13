package integration

import (
	"testing"

	"github.com/redis/go-redis/v9"
)

// go-redis connects with its default settings: it tries HELLO 3, falls
// back to RESP2 and works.
func TestClientConnects(t *testing.T) {
	t.Parallel()
	rdb := client(t)
	if got, err := rdb.Ping(ctx).Result(); err != nil || got != "PONG" {
		t.Fatalf("PING = %q, %v", got, err)
	}
	if got, err := rdb.Echo(ctx, "xin chào").Result(); err != nil || got != "xin chào" {
		t.Fatalf("ECHO = %q, %v", got, err)
	}
}

// Options.DB makes go-redis send SELECT on every new connection.
func TestClientSelectsDatabase(t *testing.T) {
	t.Parallel()
	rdb := redis.NewClient(&redis.Options{Addr: sharedAddr, DB: 7})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if got := errText(rdb.Do(ctx, "SELECT", 16).Err()); got != "ERR DB index is out of range" {
		t.Fatalf("SELECT 16: %q", got)
	}
}

func TestUnknownCommandError(t *testing.T) {
	t.Parallel()
	err := client(t).Do(ctx, "NOSUCHCMD", "a").Err()
	if got, want := errText(err), "ERR unknown command 'NOSUCHCMD', with args beginning with: 'a' "; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// Many pipelined commands come back in order.
func TestPipeline(t *testing.T) {
	t.Parallel()
	pipe := client(t).Pipeline()
	var cmds []*redis.StringCmd
	for i := range 1000 {
		cmds = append(cmds, pipe.Echo(ctx, i))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	for i, c := range cmds {
		if got := c.Val(); got != itoa(i) {
			t.Fatalf("reply %d = %q", i, got)
		}
	}
}
