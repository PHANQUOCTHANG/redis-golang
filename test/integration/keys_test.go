package integration

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestDelExistsType(t *testing.T) {
	t.Parallel()
	rdb := client(t)
	a, b, missing := key(t, "a"), key(t, "b"), key(t, "missing")
	rdb.MSet(ctx, a, "1", b, "2")

	if n := rdb.Exists(ctx, a, a, missing).Val(); n != 2 {
		t.Fatalf("EXISTS counts duplicates: got %d", n)
	}
	if got := rdb.Type(ctx, a).Val(); got != "string" {
		t.Fatalf("TYPE = %q", got)
	}
	if got := rdb.Type(ctx, missing).Val(); got != "none" {
		t.Fatalf("TYPE missing = %q", got)
	}
	if n := rdb.Del(ctx, a, missing).Val(); n != 1 {
		t.Fatalf("DEL = %d", n)
	}
	if n := rdb.Unlink(ctx, b).Val(); n != 1 {
		t.Fatalf("UNLINK = %d", n)
	}
}

func TestRenameKeepsTTL(t *testing.T) {
	t.Parallel()
	rdb := client(t)
	a, b := key(t, "a"), key(t, "b")
	rdb.Set(ctx, a, "v", time.Minute)
	if err := rdb.Rename(ctx, a, b).Err(); err != nil {
		t.Fatal(err)
	}
	if d := rdb.TTL(ctx, b).Val(); d != time.Minute {
		t.Fatalf("TTL after RENAME = %v", d)
	}
	if got := errText(rdb.Rename(ctx, a, b).Err()); got != "ERR no such key" {
		t.Fatalf("RENAME missing: %q", got)
	}
	rdb.Set(ctx, a, "x", 0)
	if ok := rdb.RenameNX(ctx, a, b).Val(); ok {
		t.Fatal("RENAMENX onto an existing key succeeded")
	}
}

// Whole-database commands get a private server.
func TestDatabaseCommands(t *testing.T) {
	t.Parallel()
	rdb := isolatedClient(t)
	if _, err := rdb.RandomKey(ctx).Result(); err != redis.Nil {
		t.Fatalf("RANDOMKEY on empty db: %v", err)
	}
	for i := range 20 {
		rdb.Set(ctx, fmt.Sprintf("user:%d", i), "v", 0)
	}
	rdb.Set(ctx, "other", "v", 0)
	if n := rdb.DBSize(ctx).Val(); n != 21 {
		t.Fatalf("DBSIZE = %d", n)
	}
	keys := rdb.Keys(ctx, "user:1*").Val()
	slices.Sort(keys)
	want := []string{"user:1", "user:10", "user:11", "user:12", "user:13", "user:14", "user:15", "user:16", "user:17", "user:18", "user:19"}
	if !slices.Equal(keys, want) {
		t.Fatalf("KEYS = %v", keys)
	}
	if k := rdb.RandomKey(ctx).Val(); k == "" {
		t.Fatal("RANDOMKEY returned nothing")
	}

	var scanned []string
	iter := rdb.Scan(ctx, 0, "user:*", 3).Iterator()
	for iter.Next(ctx) {
		scanned = append(scanned, iter.Val())
	}
	if err := iter.Err(); err != nil || len(scanned) != 20 {
		t.Fatalf("SCAN found %d keys, err %v", len(scanned), err)
	}

	rdb.Do(ctx, "SELECT", 1)
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.FlushAll(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if n := rdb.DBSize(ctx).Val(); n != 0 {
		t.Fatalf("DBSIZE after FLUSHALL = %d", n)
	}
}

// Databases are separate: the same key in DB 0 and DB 5.
func TestSelectSeparatesDatabases(t *testing.T) {
	t.Parallel()
	addr := sharedAddr
	db0 := redis.NewClient(&redis.Options{Addr: addr, DB: 0})
	db5 := redis.NewClient(&redis.Options{Addr: addr, DB: 5})
	t.Cleanup(func() { db0.Close(); db5.Close() })
	k := key(t, "k")
	db0.Set(ctx, k, "zero", 0)
	db5.Set(ctx, k, "five", 0)
	if got := db0.Get(ctx, k).Val(); got != "zero" {
		t.Fatalf("db0 = %q", got)
	}
	if got := db5.Get(ctx, k).Val(); got != "five" {
		t.Fatalf("db5 = %q", got)
	}
}

// F1.6: a million keys with a short TTL that nobody reads are deleted by
// the cron alone, while the server keeps answering quickly.
func TestActiveExpireUnderLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("writes 1M keys")
	}
	t.Parallel()
	rdb := isolatedClient(t)
	const n = 1_000_000
	const ttl = 500 * time.Millisecond

	for start := 0; start < n; start += 10_000 {
		pipe := rdb.Pipeline()
		for i := start; i < start+10_000; i++ {
			pipe.Set(ctx, fmt.Sprintf("k:%d", i), "v", ttl)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			t.Fatal(err)
		}
	}
	rdb.Set(ctx, "keep", "v", 0)

	// Measure PING latency while the keys expire; never touch them.
	var lat []time.Duration
	deadline := time.Now().Add(60 * time.Second)
	for {
		start := time.Now()
		if err := rdb.Ping(ctx).Err(); err != nil {
			t.Fatal(err)
		}
		lat = append(lat, time.Since(start))
		if len(lat)%50 == 0 && rdb.DBSize(ctx).Val() == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d keys still present after 60s", rdb.DBSize(ctx).Val()-1)
		}
		time.Sleep(2 * time.Millisecond)
	}
	slices.Sort(lat)
	p50, p99, worst := lat[len(lat)/2], lat[len(lat)*99/100], lat[len(lat)-1]
	t.Logf("all expired; PING over %d samples: p50 %v, p99 %v, max %v", len(lat), p50, p99, worst)
	// A cycle is capped at 25ms, so a PING waits at most about that long.
	if p99 > 50*time.Millisecond {
		t.Fatalf("p99 PING latency %v while expiring", p99)
	}
	if rdb.Get(ctx, "keep").Val() != "v" {
		t.Fatal("key without TTL was deleted")
	}
}
