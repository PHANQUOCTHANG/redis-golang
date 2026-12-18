package integration

import (
	"strings"
	"testing"
)

func TestMemoryUsage(t *testing.T) {
	t.Parallel()
	rdb := client(t)
	small, big := key(t, "small"), key(t, "big")
	rdb.Set(ctx, small, "x", 0)
	rdb.Set(ctx, big, strings.Repeat("x", 100000), 0)
	s, err := rdb.MemoryUsage(ctx, small).Result()
	if err != nil {
		t.Fatal(err)
	}
	b := rdb.MemoryUsage(ctx, big).Val()
	if s <= 0 || b < s+100000 {
		t.Fatalf("MEMORY USAGE: 1-byte value %d, 100000-byte value %d", s, b)
	}
	if n := rdb.MemoryUsage(ctx, key(t, "missing"), 0).Val(); n != 0 {
		t.Fatalf("missing key: %d", n)
	}
}
