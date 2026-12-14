package integration

import (
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"
)

func TestHashSetGet(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "h")

	if n := rdb.HSet(ctx, k, "a", "1", "b", "2").Val(); n != 2 {
		t.Fatalf("HSET = %d", n)
	}
	if n := rdb.HSet(ctx, k, map[string]any{"a": "10", "c": "3"}).Val(); n != 1 {
		t.Fatalf("HSET existing+new = %d", n)
	}
	if got := rdb.HGet(ctx, k, "a").Val(); got != "10" {
		t.Fatalf("HGET = %q", got)
	}
	if got := rdb.HMGet(ctx, k, "a", "zz").Val(); len(got) != 2 || got[0] != "10" || got[1] != nil {
		t.Fatalf("HMGET = %v", got)
	}
	want := map[string]string{"a": "10", "b": "2", "c": "3"}
	if got := rdb.HGetAll(ctx, k).Val(); !maps.Equal(got, want) {
		t.Fatalf("HGETALL = %v", got)
	}
	keys := rdb.HKeys(ctx, k).Val()
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"a", "b", "c"}) {
		t.Fatalf("HKEYS = %q", keys)
	}
	if n := rdb.HLen(ctx, k).Val(); n != 3 {
		t.Fatalf("HLEN = %d", n)
	}
	if ok := rdb.HSetNX(ctx, k, "a", "x").Val(); ok {
		t.Fatal("HSETNX overwrote a field")
	}
	if ok := rdb.HExists(ctx, k, "b").Val(); !ok {
		t.Fatal("HEXISTS = false")
	}
	if n := rdb.HDel(ctx, k, "a", "b", "c", "zz").Val(); n != 3 {
		t.Fatalf("HDEL = %d", n)
	}
	if n := rdb.Exists(ctx, k).Val(); n != 0 {
		t.Fatal("empty hash still exists")
	}
}

func TestHashIncr(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "h")

	if n := rdb.HIncrBy(ctx, k, "n", 5).Val(); n != 5 {
		t.Fatalf("HINCRBY = %d", n)
	}
	if f := rdb.HIncrByFloat(ctx, k, "f", 10.5).Val(); f != 10.5 {
		t.Fatalf("HINCRBYFLOAT = %v", f)
	}
	rdb.HSet(ctx, k, "s", "abc")
	if got := errText(rdb.HIncrBy(ctx, k, "s", 1).Err()); got != "ERR hash value is not an integer" {
		t.Fatalf("HINCRBY on text: %q", got)
	}
}

func TestHashTTLKept(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "h")
	rdb.HSet(ctx, k, "a", "1")
	rdb.PExpire(ctx, k, time.Minute)
	rdb.HSet(ctx, k, "b", "2")
	if ttl := rdb.PTTL(ctx, k).Val(); ttl <= 0 {
		t.Fatalf("PTTL after HSET = %v", ttl)
	}
	if got := rdb.Type(ctx, k).Val(); got != "hash" {
		t.Fatalf("TYPE = %q", got)
	}
}

func TestHashLarge(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "big")
	const n = 5_000
	fields := make(map[string]any, n)
	for i := range n {
		fields["f"+strconv.Itoa(i)] = strconv.Itoa(i)
	}
	if got := rdb.HSet(ctx, k, fields).Val(); got != n {
		t.Fatalf("HSET = %d", got)
	}
	all := rdb.HGetAll(ctx, k).Val()
	if len(all) != n || all["f4321"] != "4321" {
		t.Fatalf("HGETALL returned %d fields", len(all))
	}
}
