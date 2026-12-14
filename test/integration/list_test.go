package integration

import (
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestListPushPopRange(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "l")

	if n := rdb.RPush(ctx, k, "a", "b", "c").Val(); n != 3 {
		t.Fatalf("RPUSH = %d", n)
	}
	if n := rdb.LPush(ctx, k, "z").Val(); n != 4 {
		t.Fatalf("LPUSH = %d", n)
	}
	if got := rdb.LRange(ctx, k, 0, -1).Val(); !slices.Equal(got, []string{"z", "a", "b", "c"}) {
		t.Fatalf("LRANGE = %q", got)
	}
	if got := rdb.LPop(ctx, k).Val(); got != "z" {
		t.Fatalf("LPOP = %q", got)
	}
	if got := rdb.RPopCount(ctx, k, 2).Val(); !slices.Equal(got, []string{"c", "b"}) {
		t.Fatalf("RPOP 2 = %q", got)
	}
	if got := rdb.LPopCount(ctx, k, 5).Val(); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("LPOP 5 = %q", got)
	}
	if n := rdb.Exists(ctx, k).Val(); n != 0 {
		t.Fatal("empty list still exists")
	}
	if _, err := rdb.LPop(ctx, k).Result(); err != redis.Nil {
		t.Fatalf("LPOP on missing key: %v", err)
	}
	if n := rdb.LPushX(ctx, k, "x").Val(); n != 0 {
		t.Fatalf("LPUSHX on missing key = %d", n)
	}
}

func TestListEditCommands(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "l")
	rdb.RPush(ctx, k, "a", "b", "a", "c", "a")

	if got := rdb.LIndex(ctx, k, -2).Val(); got != "c" {
		t.Fatalf("LINDEX = %q", got)
	}
	if err := rdb.LSet(ctx, k, 1, "B").Err(); err != nil {
		t.Fatal(err)
	}
	if got := errText(rdb.LSet(ctx, k, 10, "x").Err()); got != "ERR index out of range" {
		t.Fatalf("LSET out of range: %q", got)
	}
	if n := rdb.LInsertAfter(ctx, k, "c", "d").Val(); n != 6 {
		t.Fatalf("LINSERT = %d", n)
	}
	if n := rdb.LRem(ctx, k, -2, "a").Val(); n != 2 {
		t.Fatalf("LREM = %d", n)
	}
	if got := rdb.LRange(ctx, k, 0, -1).Val(); !slices.Equal(got, []string{"a", "B", "c", "d"}) {
		t.Fatalf("after LREM: %q", got)
	}
	if got := rdb.LPos(ctx, k, "c", redis.LPosArgs{}).Val(); got != 2 {
		t.Fatalf("LPOS = %d", got)
	}
	if err := rdb.LTrim(ctx, k, 1, 2).Err(); err != nil {
		t.Fatal(err)
	}
	if got := rdb.LRange(ctx, k, 0, -1).Val(); !slices.Equal(got, []string{"B", "c"}) {
		t.Fatalf("after LTRIM: %q", got)
	}
	if n := rdb.LLen(ctx, k).Val(); n != 2 {
		t.Fatalf("LLEN = %d", n)
	}
}

func TestListMove(t *testing.T) {
	t.Parallel()
	rdb, src, dst := client(t), key(t, "src"), key(t, "dst")
	rdb.RPush(ctx, src, "1", "2")

	if got := rdb.LMove(ctx, src, dst, "LEFT", "RIGHT").Val(); got != "1" {
		t.Fatalf("LMOVE = %q", got)
	}
	if got := rdb.RPopLPush(ctx, src, dst).Val(); got != "2" {
		t.Fatalf("RPOPLPUSH = %q", got)
	}
	if n := rdb.Exists(ctx, src).Val(); n != 0 {
		t.Fatal("emptied source still exists")
	}
	if got := rdb.LRange(ctx, dst, 0, -1).Val(); !slices.Equal(got, []string{"2", "1"}) {
		t.Fatalf("destination = %q", got)
	}
}

func TestListWrongTypeAndTTL(t *testing.T) {
	t.Parallel()
	rdb, k, s := client(t), key(t, "l"), key(t, "s")
	rdb.Set(ctx, s, "v", 0)
	if got := errText(rdb.LPush(ctx, s, "x").Err()); got != "WRONGTYPE Operation against a key holding the wrong kind of value" {
		t.Fatalf("LPUSH on string: %q", got)
	}
	rdb.RPush(ctx, k, "a")
	if got := errText(rdb.Get(ctx, k).Err()); got != "WRONGTYPE Operation against a key holding the wrong kind of value" {
		t.Fatalf("GET on list: %q", got)
	}
	if got := rdb.Type(ctx, k).Val(); got != "list" {
		t.Fatalf("TYPE = %q", got)
	}
	// Pushing keeps the TTL of an existing list.
	rdb.PExpire(ctx, k, time.Minute)
	rdb.RPush(ctx, k, "b")
	if ttl := rdb.PTTL(ctx, k).Val(); ttl <= 0 {
		t.Fatalf("PTTL after RPUSH = %v", ttl)
	}
}

// Many elements, so the list spans many quicklist nodes.
func TestListLarge(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "big")
	const n = 10_000
	vals := make([]any, n)
	for i := range vals {
		vals[i] = strconv.Itoa(i)
	}
	if got := rdb.RPush(ctx, k, vals...).Val(); got != n {
		t.Fatalf("RPUSH = %d", got)
	}
	if got := rdb.LIndex(ctx, k, 5_000).Val(); got != "5000" {
		t.Fatalf("LINDEX = %q", got)
	}
	got := rdb.LRange(ctx, k, 0, -1).Val()
	if len(got) != n || got[0] != "0" || got[n-1] != strconv.Itoa(n-1) {
		t.Fatalf("LRANGE returned %d elements", len(got))
	}
	for i := range n / 2 {
		if v := rdb.LPop(ctx, k).Val(); v != strconv.Itoa(i) {
			t.Fatalf("LPOP #%d = %q", i, v)
		}
	}
	if l := rdb.LLen(ctx, k).Val(); l != n/2 {
		t.Fatalf("LLEN = %d", l)
	}
}
