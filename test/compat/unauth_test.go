package compat

import (
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
)

// The limits on what a client may send before AUTH. Each case needs its
// own connections, because going over a limit closes them.
func TestUnauthenticatedLimits(t *testing.T) {
	refAddr := os.Getenv("REDIS_REF_ADDR")
	if refAddr == "" {
		t.Skip("REDIS_REF_ADDR not set: no reference Redis to compare with")
	}
	cfg := core.DefaultConfig()
	cfg.Port = 0
	srv := core.New(cfg, nil)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	addrs := []string{refAddr, srv.Addr().String()}
	for _, addr := range addrs {
		admin := dial(t, addr)
		if got := admin.do("CONFIG", "SET", "requirepass", "secret"); got != "+OK" {
			t.Fatalf("CONFIG SET requirepass on %s = %s", addr, got)
		}
		// The other tests share the reference and expect no password.
		defer admin.do("CONFIG", "SET", "requirepass", "")
	}

	arg := "$16384\r\n" + strings.Repeat("x", 16384) + "\r\n"
	const auth = "*2\r\n$4\r\nAUTH\r\n$6\r\nsecret\r\n"
	const quit = "*1\r\n$4\r\nQUIT\r\n"
	for _, tt := range []struct{ name, raw string }{
		{"11 arguments", "*11\r\n"},
		{"invalid count", "*4294967296\r\n"},
		{"long argument", "*2\r\n$4\r\nECHO\r\n$16385\r\n"},
		{"invalid length", "*2\r\n$4\r\nECHO\r\n$4294967296\r\n"},
		{"at the limits", "*10\r\n$3\r\nSET\r\n" + strings.Repeat(arg, 9) + quit},
		{"after other commands", "*1\r\n$4\r\nPING\r\n*11\r\n"},
		{"after a wrong password", "*2\r\n$4\r\nAUTH\r\n$1\r\nx\r\n*11\r\n"},
		{"after AUTH", auth + "*2\r\n$4\r\nECHO\r\n$16385\r\n" + strings.Repeat("x", 16385) + "\r\n" +
			"*11\r\n$3\r\nDEL\r\n" + strings.Repeat("$1\r\nk\r\n", 10) + quit},
		{"after RESET", auth + "*1\r\n$5\r\nRESET\r\n*11\r\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var out [2]string
			for i, addr := range addrs {
				c := dial(t, addr)
				_ = c.nc.SetDeadline(time.Now().Add(10 * time.Second))
				if _, err := io.WriteString(c.nc, tt.raw); err != nil {
					t.Fatal(err)
				}
				b, err := io.ReadAll(c.nc)
				if err != nil {
					t.Fatalf("%s: %v (after %.200q)", addr, err, b)
				}
				out[i] = string(b)
			}
			if out[0] != out[1] {
				t.Errorf("\n  redis: %.300q\n  ours:  %.300q", out[0], out[1])
			}
		})
	}
}
