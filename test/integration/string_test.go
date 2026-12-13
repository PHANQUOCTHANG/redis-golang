package integration

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestSetGet(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "k")

	if _, err := rdb.Get(ctx, k).Result(); err != redis.Nil {
		t.Fatalf("GET missing key: %v", err)
	}
	if err := rdb.Set(ctx, k, "v\x00\r\nbinary", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if got := rdb.Get(ctx, k).Val(); got != "v\x00\r\nbinary" {
		t.Fatalf("GET = %q", got)
	}
	if got := rdb.SetNX(ctx, k, "x", 0).Val(); got {
		t.Fatal("SETNX on existing key succeeded")
	}
	if got := rdb.SetXX(ctx, key(t, "missing"), "x", 0).Val(); got {
		t.Fatal("SET XX on missing key succeeded")
	}
}

func TestSetArgs(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "k")

	if err := rdb.SetArgs(ctx, k, "v1", redis.SetArgs{Mode: "NX", TTL: time.Minute}).Err(); err != nil {
		t.Fatal(err)
	}
	old, err := rdb.SetArgs(ctx, k, "v2", redis.SetArgs{Get: true, KeepTTL: true}).Result()
	if err != nil || old != "v1" {
		t.Fatalf("SET GET = %q, %v", old, err)
	}
	if _, err := rdb.SetArgs(ctx, k, "v3", redis.SetArgs{Mode: "NX", Get: true}).Result(); err != nil {
		t.Fatalf("SET NX GET on existing key: %v", err)
	}
	if got := rdb.Get(ctx, k).Val(); got != "v2" {
		t.Fatalf("NX must not overwrite: %q", got)
	}
	err = rdb.Do(ctx, "SET", k, "v", "EX", 0).Err()
	if got := errText(err); got != "ERR invalid expire time in 'set' command" {
		t.Fatalf("EX 0: %q", got)
	}
	if got := errText(rdb.Do(ctx, "SET", k, "v", "NX", "XX").Err()); got != "ERR syntax error" {
		t.Fatalf("NX XX: %q", got)
	}
}

func TestSetExpireHidesKey(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "k")
	if err := rdb.Set(ctx, k, "v", 50*time.Millisecond).Err(); err != nil {
		t.Fatal(err)
	}
	if rdb.Get(ctx, k).Val() != "v" {
		t.Fatal("key gone too early")
	}
	time.Sleep(100 * time.Millisecond)
	if _, err := rdb.Get(ctx, k).Result(); err != redis.Nil {
		t.Fatalf("expired key still readable: %v", err)
	}
}

func TestMultiKeyStrings(t *testing.T) {
	t.Parallel()
	rdb := client(t)
	a, b, c := key(t, "a"), key(t, "b"), key(t, "c")

	if err := rdb.MSet(ctx, a, "1", b, "2").Err(); err != nil {
		t.Fatal(err)
	}
	got, err := rdb.MGet(ctx, a, b, c).Result()
	if err != nil || got[0] != "1" || got[1] != "2" || got[2] != nil {
		t.Fatalf("MGET = %v, %v", got, err)
	}
	if ok := rdb.MSetNX(ctx, c, "3", a, "x").Val(); ok {
		t.Fatal("MSETNX must fail when one key exists")
	}
	if _, err := rdb.Get(ctx, c).Result(); err != redis.Nil {
		t.Fatal("failed MSETNX must set nothing")
	}
}

func TestCounters(t *testing.T) {
	t.Parallel()
	rdb, n := client(t), key(t, "n")

	if v := rdb.Incr(ctx, n).Val(); v != 1 {
		t.Fatalf("INCR = %d", v)
	}
	if v := rdb.IncrBy(ctx, n, 41).Val(); v != 42 {
		t.Fatalf("INCRBY = %d", v)
	}
	if v := rdb.DecrBy(ctx, n, 2).Val(); v != 40 {
		t.Fatalf("DECRBY = %d", v)
	}
	if v := rdb.Decr(ctx, n).Val(); v != 39 {
		t.Fatalf("DECR = %d", v)
	}
	f := key(t, "f")
	if v := rdb.IncrByFloat(ctx, f, 0.1).Val(); v != 0.1 {
		t.Fatalf("INCRBYFLOAT = %v", v)
	}
	if v := rdb.IncrByFloat(ctx, f, 0.2).Val(); v != 0.3 {
		t.Fatalf("INCRBYFLOAT = %v (must be 0.3, as Redis computes in long double)", v)
	}

	s := key(t, "s")
	rdb.Set(ctx, s, "abc", 0)
	if got := errText(rdb.Incr(ctx, s).Err()); got != "ERR value is not an integer or out of range" {
		t.Fatalf("INCR on text: %q", got)
	}
	rdb.Set(ctx, s, "9223372036854775807", 0)
	if got := errText(rdb.Incr(ctx, s).Err()); got != "ERR increment or decrement would overflow" {
		t.Fatalf("INCR overflow: %q", got)
	}
}

func TestStringRanges(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "k")

	if n := rdb.Append(ctx, k, "Hello").Val(); n != 5 {
		t.Fatalf("APPEND = %d", n)
	}
	if n := rdb.Append(ctx, k, " World").Val(); n != 11 {
		t.Fatalf("APPEND = %d", n)
	}
	if got := rdb.GetRange(ctx, k, -5, -1).Val(); got != "World" {
		t.Fatalf("GETRANGE = %q", got)
	}
	if n := rdb.SetRange(ctx, k, 6, "Redis").Val(); n != 11 {
		t.Fatalf("SETRANGE = %d", n)
	}
	if got := rdb.Get(ctx, k).Val(); got != "Hello Redis" {
		t.Fatalf("GET = %q", got)
	}
	if n := rdb.StrLen(ctx, k).Val(); n != 11 {
		t.Fatalf("STRLEN = %d", n)
	}
	if n := rdb.SetRange(ctx, key(t, "pad"), 3, "x").Val(); n != 4 {
		t.Fatalf("SETRANGE padding = %d", n)
	}
	if got := rdb.Get(ctx, key(t, "pad")).Val(); got != "\x00\x00\x00x" {
		t.Fatalf("padding = %q", got)
	}
}

func TestGetDelGetEx(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "k")
	rdb.Set(ctx, k, "v", 0)
	if got := rdb.GetEx(ctx, k, time.Minute).Val(); got != "v" {
		t.Fatalf("GETEX = %q", got)
	}
	if got := rdb.GetDel(ctx, k).Val(); got != "v" {
		t.Fatalf("GETDEL = %q", got)
	}
	if _, err := rdb.Get(ctx, k).Result(); err != redis.Nil {
		t.Fatal("GETDEL did not delete")
	}
}
