package integration

import (
	"strings"
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

func TestObjectEncodingAndIdletime(t *testing.T) {
	t.Parallel()
	rdb := client(t)
	n, s := key(t, "n"), key(t, "s")
	rdb.Set(ctx, n, 42, 0)
	rdb.Set(ctx, s, "hello", 0)
	if e := rdb.ObjectEncoding(ctx, n).Val(); e != "int" {
		t.Fatalf("ENCODING of 42 = %q", e)
	}
	if e := rdb.ObjectEncoding(ctx, s).Val(); e != "embstr" {
		t.Fatalf("ENCODING of hello = %q", e)
	}
	if d, err := rdb.ObjectIdleTime(ctx, n).Result(); err != nil || d > 2e9 {
		t.Fatalf("IDLETIME = %v, %v", d, err)
	}
	if err := rdb.ObjectFreq(ctx, n).Err(); err == nil || !strings.Contains(err.Error(), "LFU maxmemory policy is not selected") {
		t.Fatalf("FREQ under noeviction: %v", err)
	}
}

func TestObjectFreqUnderLFU(t *testing.T) {
	t.Parallel()
	rdb := configuredClient(t, func(c *core.Config) { c.MaxMemoryPolicy = db.AllKeysLFU })
	rdb.Set(ctx, "hot", "v", 0)
	rdb.Set(ctx, "cold", "v", 0)
	for range 2000 {
		rdb.Get(ctx, "hot")
	}
	hot, cold := rdb.ObjectFreq(ctx, "hot").Val(), rdb.ObjectFreq(ctx, "cold").Val()
	if cold != 5 || hot <= 10 {
		t.Fatalf("FREQ hot %d, cold %d", hot, cold)
	}
	if err := rdb.ObjectIdleTime(ctx, "hot").Err(); err == nil {
		t.Fatal("IDLETIME under an LFU policy must fail")
	}
}
