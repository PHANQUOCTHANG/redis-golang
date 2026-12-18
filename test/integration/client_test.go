package integration

import (
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
	"github.com/redis/go-redis/v9"
)

func TestClientCommandsWithGoRedis(t *testing.T) {
	t.Parallel()
	srv, err := startServer()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	// go-redis names its connections and announces its library with
	// CLIENT SETNAME and CLIENT SETINFO when it connects.
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr().String(), ClientName: "app-1"})
	t.Cleanup(func() { _ = rdb.Close() })

	info, err := rdb.ClientInfo(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	if info.Name != "app-1" || info.LibName == "" || info.User != "default" || info.Resp != 3 || info.ID < 1 {
		t.Fatalf("CLIENT INFO = %+v", info)
	}
	if name, err := rdb.ClientGetName(ctx).Result(); err != nil || name != "app-1" {
		t.Fatalf("CLIENT GETNAME = %q, %v", name, err)
	}

	// A second connection, killed by id from the first.
	other := newClient(t, srv.Addr().String())
	conn := other.Conn()
	t.Cleanup(func() { _ = conn.Close() })
	id, err := conn.ClientID(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	if n, err := rdb.ClientKillByFilter(ctx, "ID", itoa(int(id))).Result(); err != nil || n != 1 {
		t.Fatalf("CLIENT KILL ID = %d, %v", n, err)
	}
	if err := conn.Ping(ctx).Err(); err == nil {
		t.Fatal("killed connection still answers")
	}
}

func TestMaxClientsWithGoRedis(t *testing.T) {
	t.Parallel()
	rdb := configuredClient(t, func(c *core.Config) { c.MaxClients = 1 })
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	// The pooled connection works; a second one is refused.
	conn1, conn2 := rdb.Conn(), rdb.Conn()
	defer conn1.Close()
	defer conn2.Close()
	if err := conn1.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if err := conn2.Ping(ctx).Err(); err == nil {
		t.Fatal("second connection accepted over maxclients 1")
	} else {
		t.Logf("refused: %v", err)
	}
}

func TestIdleTimeoutWithGoRedis(t *testing.T) {
	t.Parallel()
	rdb := configuredClient(t, func(c *core.Config) { c.Timeout = 1; c.Hz = 50 })
	conn := rdb.Conn()
	defer conn.Close()
	if err := conn.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2500 * time.Millisecond)
	if err := conn.Ping(ctx).Err(); err == nil {
		t.Fatal("idle connection was not closed")
	}
	// The pool replaces closed connections.
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
}
