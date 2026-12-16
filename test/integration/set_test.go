package integration

import (
	"slices"
	"strconv"
	"testing"
)

func sorted(s []string) []string {
	slices.Sort(s)
	return s
}

func TestSetBasics(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "s")

	if n := rdb.SAdd(ctx, k, "a", "b", "a").Val(); n != 2 {
		t.Fatalf("SADD = %d", n)
	}
	if got := sorted(rdb.SMembers(ctx, k).Val()); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("SMEMBERS = %q", got)
	}
	if !rdb.SIsMember(ctx, k, "a").Val() || rdb.SIsMember(ctx, k, "z").Val() {
		t.Fatal("SISMEMBER is wrong")
	}
	if got := rdb.SMIsMember(ctx, k, "a", "z").Val(); !slices.Equal(got, []bool{true, false}) {
		t.Fatalf("SMISMEMBER = %v", got)
	}
	if n := rdb.SCard(ctx, k).Val(); n != 2 {
		t.Fatalf("SCARD = %d", n)
	}
	if n := rdb.SRem(ctx, k, "a", "b", "z").Val(); n != 2 {
		t.Fatalf("SREM = %d", n)
	}
	if n := rdb.Exists(ctx, k).Val(); n != 0 {
		t.Fatal("empty set still exists")
	}
}

func TestSetAlgebra(t *testing.T) {
	t.Parallel()
	rdb := client(t)
	a, b, dst := key(t, "a"), key(t, "b"), key(t, "dst")
	rdb.SAdd(ctx, a, "1", "2", "3")
	rdb.SAdd(ctx, b, "2", "3", "4")

	if got := sorted(rdb.SInter(ctx, a, b).Val()); !slices.Equal(got, []string{"2", "3"}) {
		t.Fatalf("SINTER = %q", got)
	}
	if got := sorted(rdb.SUnion(ctx, a, b).Val()); !slices.Equal(got, []string{"1", "2", "3", "4"}) {
		t.Fatalf("SUNION = %q", got)
	}
	if got := rdb.SDiff(ctx, a, b).Val(); !slices.Equal(got, []string{"1"}) {
		t.Fatalf("SDIFF = %q", got)
	}
	if n := rdb.SInterStore(ctx, dst, a, b).Val(); n != 2 {
		t.Fatalf("SINTERSTORE = %d", n)
	}
	if n := rdb.SDiffStore(ctx, dst, b, a).Val(); n != 1 {
		t.Fatalf("SDIFFSTORE = %d", n)
	}
	if got := rdb.SMembers(ctx, dst).Val(); !slices.Equal(got, []string{"4"}) {
		t.Fatalf("stored set = %q", got)
	}
	if ok := rdb.SMove(ctx, a, dst, "1").Val(); !ok {
		t.Fatal("SMOVE = false")
	}
	if got := sorted(rdb.SMembers(ctx, dst).Val()); !slices.Equal(got, []string{"1", "4"}) {
		t.Fatalf("after SMOVE = %q", got)
	}
}

func TestSetPopRandom(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "s")
	const n = 1000
	vals := make([]any, n)
	for i := range vals {
		vals[i] = strconv.Itoa(i)
	}
	rdb.SAdd(ctx, k, vals...)

	if got := rdb.SRandMemberN(ctx, k, 10).Val(); len(got) != 10 || len(slices.Compact(sorted(got))) != 10 {
		t.Fatalf("SRANDMEMBER 10 = %q", got)
	}
	if got := rdb.SRandMemberN(ctx, k, -5000).Val(); len(got) != 5000 {
		t.Fatalf("SRANDMEMBER -5000 returned %d", len(got))
	}
	seen := map[string]bool{}
	for range n / 2 {
		m := rdb.SPop(ctx, k).Val()
		if seen[m] {
			t.Fatalf("SPOP returned %s twice", m)
		}
		seen[m] = true
	}
	rest := rdb.SPopN(ctx, k, n).Val()
	if len(rest) != n/2 {
		t.Fatalf("SPOP n returned %d", len(rest))
	}
	for _, m := range rest {
		if seen[m] {
			t.Fatalf("SPOP n returned already popped %s", m)
		}
	}
	if e := rdb.Exists(ctx, k).Val(); e != 0 {
		t.Fatal("set still exists after popping everything")
	}
}
