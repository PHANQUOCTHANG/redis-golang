package integration

import (
	"strings"
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
	"github.com/redis/go-redis/v9"
)

func TestRequirePassWithGoRedis(t *testing.T) {
	t.Parallel()
	srv, err := startServerWith(func(c *core.Config) { c.RequirePass = "secret" })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	addr := srv.Addr().String()

	// Without a password go-redis connects, and every command is refused.
	anon := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = anon.Close() })
	if err := anon.Set(ctx, "k", "v", 0).Err(); err == nil || !strings.HasPrefix(err.Error(), "NOAUTH") {
		t.Fatalf("SET without password: %v", err)
	}
	// A wrong password fails the handshake.
	bad := redis.NewClient(&redis.Options{Addr: addr, Password: "wrong"})
	t.Cleanup(func() { _ = bad.Close() })
	if err := bad.Ping(ctx).Err(); err == nil || !strings.HasPrefix(err.Error(), "WRONGPASS") {
		t.Fatalf("PING with a wrong password: %v", err)
	}
	// The right one (sent with HELLO 3 AUTH) works.
	good := redis.NewClient(&redis.Options{Addr: addr, Password: "secret"})
	t.Cleanup(func() { _ = good.Close() })
	if err := good.Set(ctx, "k", "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if v, err := good.Get(ctx, "k").Result(); err != nil || v != "v" {
		t.Fatalf("GET = %q, %v", v, err)
	}
}
