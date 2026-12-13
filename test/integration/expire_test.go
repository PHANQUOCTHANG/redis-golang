package integration

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestExpireAndTTL(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "k")

	if d := rdb.TTL(ctx, k).Val(); d != -2 {
		t.Fatalf("TTL of missing key = %v", d)
	}
	rdb.Set(ctx, k, "v", 0)
	if d := rdb.TTL(ctx, k).Val(); d != -1 {
		t.Fatalf("TTL without expire = %v", d)
	}
	if ok := rdb.Expire(ctx, k, 100*time.Second).Val(); !ok {
		t.Fatal("EXPIRE failed")
	}
	if d := rdb.TTL(ctx, k).Val(); d != 100*time.Second {
		t.Fatalf("TTL = %v", d)
	}
	if d := rdb.PTTL(ctx, k).Val(); d <= 99*time.Second || d > 100*time.Second {
		t.Fatalf("PTTL = %v", d)
	}
	if ok := rdb.ExpireGT(ctx, k, 50*time.Second).Val(); ok {
		t.Fatal("EXPIRE GT with a smaller TTL succeeded")
	}
	if ok := rdb.ExpireLT(ctx, k, 50*time.Second).Val(); !ok {
		t.Fatal("EXPIRE LT with a smaller TTL failed")
	}
	if ok := rdb.Persist(ctx, k).Val(); !ok {
		t.Fatal("PERSIST failed")
	}
	if d := rdb.TTL(ctx, k).Val(); d != -1 {
		t.Fatalf("TTL after PERSIST = %v", d)
	}
}

func TestExpireAt(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "k")
	rdb.Set(ctx, k, "v", 0)
	at := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	if ok := rdb.ExpireAt(ctx, k, at).Val(); !ok {
		t.Fatal("EXPIREAT failed")
	}
	if got := rdb.ExpireTime(ctx, k).Val(); got != time.Duration(at.Unix())*time.Second {
		t.Fatalf("EXPIRETIME = %v", got)
	}
	if got := rdb.PExpireTime(ctx, k).Val(); got != time.Duration(at.UnixMilli())*time.Millisecond {
		t.Fatalf("PEXPIRETIME = %v", got)
	}
	// A time in the past deletes the key at once.
	if ok := rdb.ExpireAt(ctx, k, time.Unix(1, 0)).Val(); !ok {
		t.Fatal("EXPIREAT in the past must reply 1")
	}
	if _, err := rdb.Get(ctx, k).Result(); err != redis.Nil {
		t.Fatal("key must be deleted")
	}
}

func TestPExpireHidesKey(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "k")
	rdb.Set(ctx, k, "v", 0)
	rdb.PExpire(ctx, k, 50*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	if d := rdb.TTL(ctx, k).Val(); d != -2 {
		t.Fatalf("TTL after expiry = %v", d)
	}
}

func TestExpireErrors(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "k")
	rdb.Set(ctx, k, "v", 0)
	cases := map[string][]any{
		"ERR NX and XX, GT or LT options at the same time are not compatible": {"EXPIRE", k, 10, "NX", "XX"},
		"ERR GT and LT options at the same time are not compatible":           {"EXPIRE", k, 10, "GT", "LT"},
		"ERR Unsupported option FOO":                                          {"EXPIRE", k, 10, "FOO"},
		"ERR invalid expire time in 'expire' command":                         {"EXPIRE", k, "9223372036854775807"},
		"ERR value is not an integer or out of range":                         {"EXPIRE", k, "1.5"},
	}
	for want, args := range cases {
		if got := errText(rdb.Do(ctx, args...).Err()); got != want {
			t.Errorf("%v: %q, want %q", args, got, want)
		}
	}
}
