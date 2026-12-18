// Package integration runs the server in-process and talks to it with a
// real client (go-redis), the way applications will.
//
// One shared server serves most tests; they run in parallel and stay out of
// each other's way by prefixing keys with the test name (see key). Tests
// that look at a whole database (DBSIZE, KEYS, FLUSHDB ...) start their own
// server with isolatedClient.
package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
)

var sharedAddr string

func TestMain(m *testing.M) {
	srv, err := startServer()
	if err != nil {
		fmt.Fprintln(os.Stderr, "start server:", err)
		os.Exit(1)
	}
	sharedAddr = srv.Addr().String()
	code := m.Run()
	_ = srv.Close()
	os.Exit(code)
}

func startServer() (*core.Server, error) { return startServerWith(nil) }

// startServerWith starts a server whose configuration is changed by
// configure first (nil: the defaults).
func startServerWith(configure func(*core.Config)) (*core.Server, error) {
	cfg := core.DefaultConfig()
	cfg.Port = 0
	if configure != nil {
		configure(&cfg)
	}
	srv := core.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := srv.Start(); err != nil {
		return nil, err
	}
	return srv, nil
}

func newClient(t testing.TB, addr string) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{
		Addr:        addr,
		DialTimeout: 2 * time.Second,
		ReadTimeout: 5 * time.Second,
	})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// client returns a go-redis client of the shared server. Use key() for
// every key so parallel tests do not collide.
func client(t testing.TB) *redis.Client {
	return newClient(t, sharedAddr)
}

// isolatedClient starts a private server for a test that needs a whole
// database to itself.
func isolatedClient(t testing.TB) *redis.Client { return configuredClient(t, nil) }

// configuredClient starts a private server with its own configuration.
func configuredClient(t testing.TB, configure func(*core.Config)) *redis.Client {
	t.Helper()
	srv, err := startServerWith(configure)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return newClient(t, srv.Addr().String())
}

// key namespaces a key by test name.
func key(t testing.TB, name string) string {
	return t.Name() + ":" + name
}

var ctx = context.Background()

// errText returns the error message of a command, "" when it succeeded.
func errText(err error) string {
	if err == nil || err == redis.Nil {
		return ""
	}
	return err.Error()
}

func itoa(i int) string { return fmt.Sprint(i) }
