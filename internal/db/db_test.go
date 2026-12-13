package db

import (
	"slices"
	"testing"
)

const t0 int64 = 1_000_000 // fake clock, ms

func str(s string) *Object { return NewString([]byte(s)) }

func k(s string) []byte { return []byte(s) }

func TestLookupCountsHitsAndMisses(t *testing.T) {
	ks := NewKeyspace(16)
	d := ks.DB(0)
	d.SetKey(k("a"), str("1"), false, t0)

	if o := d.LookupRead(k("a"), t0); o == nil || string(o.Bytes()) != "1" {
		t.Fatalf("lookup a = %v", o)
	}
	if o := d.LookupRead(k("b"), t0); o != nil {
		t.Fatalf("lookup b = %v", o)
	}
	_ = d.LookupWrite(k("a"), t0) // writes are not counted
	if ks.Stats.KeyspaceHits != 1 || ks.Stats.KeyspaceMisses != 1 {
		t.Fatalf("stats = %+v", ks.Stats)
	}
}

func TestDatabasesAreIndependent(t *testing.T) {
	ks := NewKeyspace(16)
	ks.DB(0).SetKey(k("a"), str("zero"), false, t0)
	ks.DB(3).SetKey(k("a"), str("three"), false, t0)
	if got := string(ks.DB(0).LookupRead(k("a"), t0).Bytes()); got != "zero" {
		t.Fatalf("db0 = %s", got)
	}
	if got := string(ks.DB(3).LookupRead(k("a"), t0).Bytes()); got != "three" {
		t.Fatalf("db3 = %s", got)
	}
	if ks.DB(5).LookupRead(k("a"), t0) != nil {
		t.Fatal("db5 should be empty")
	}
}

// A key is alive up to and including its expire time, gone one ms later.
func TestLazyExpireBoundary(t *testing.T) {
	ks := NewKeyspace(1)
	d := ks.DB(0)
	d.SetKey(k("a"), str("v"), false, t0)
	d.SetExpire(k("a"), t0+100)

	if d.LookupRead(k("a"), t0+100) == nil {
		t.Fatal("key must still exist at its expire time")
	}
	if d.Len() != 1 {
		t.Fatal("not expired yet")
	}
	if d.LookupRead(k("a"), t0+101) != nil {
		t.Fatal("key must be gone after its expire time")
	}
	if d.Len() != 0 || d.ExpiresLen() != 0 {
		t.Fatal("expired key must be deleted from both tables")
	}
	if ks.Stats.ExpiredKeys != 1 {
		t.Fatalf("expired_keys = %d", ks.Stats.ExpiredKeys)
	}
}

func TestSetKeyTTL(t *testing.T) {
	d := NewKeyspace(1).DB(0)
	d.SetKey(k("a"), str("1"), false, t0)
	d.SetExpire(k("a"), t0+1000)

	d.SetKey(k("a"), str("2"), true, t0) // KEEPTTL
	if when, ok := d.Expire(k("a")); !ok || when != t0+1000 {
		t.Fatalf("keepTTL lost the TTL: %d %v", when, ok)
	}
	d.SetKey(k("a"), str("3"), false, t0) // plain SET
	if _, ok := d.Expire(k("a")); ok {
		t.Fatal("SET must clear the TTL")
	}
}

// SET ... KEEPTTL on a key that already expired must not revive the old TTL.
func TestKeepTTLOnExpiredKey(t *testing.T) {
	d := NewKeyspace(1).DB(0)
	d.SetKey(k("a"), str("1"), false, t0)
	d.SetExpire(k("a"), t0+10)
	d.SetKey(k("a"), str("2"), true, t0+50)
	if _, ok := d.Expire(k("a")); ok {
		t.Fatal("expired TTL came back")
	}
	if d.LookupRead(k("a"), t0+1_000_000) == nil {
		t.Fatal("new value must not expire")
	}
}

func TestDelete(t *testing.T) {
	d := NewKeyspace(1).DB(0)
	d.SetKey(k("a"), str("1"), false, t0)
	d.SetKey(k("b"), str("1"), false, t0)
	d.SetExpire(k("b"), t0+10)

	if !d.Delete(k("a"), t0) {
		t.Fatal("delete a")
	}
	if d.Delete(k("a"), t0) {
		t.Fatal("a deleted twice")
	}
	if d.Delete(k("b"), t0+11) {
		t.Fatal("an expired key does not count as deleted")
	}
	if d.Len() != 0 || d.ExpiresLen() != 0 {
		t.Fatal("tables not empty")
	}
}

func TestPersist(t *testing.T) {
	d := NewKeyspace(1).DB(0)
	d.SetKey(k("a"), str("1"), false, t0)
	if d.Persist(k("a")) {
		t.Fatal("no TTL to remove")
	}
	d.SetExpire(k("a"), t0+10)
	if !d.Persist(k("a")) {
		t.Fatal("TTL not removed")
	}
	if d.LookupRead(k("a"), t0+100) == nil {
		t.Fatal("persisted key expired")
	}
}

func TestRandomKeySkipsExpired(t *testing.T) {
	d := NewKeyspace(1).DB(0)
	if _, ok := d.RandomKey(t0); ok {
		t.Fatal("empty db")
	}
	for _, name := range []string{"x1", "x2", "x3"} {
		d.SetKey(k(name), str("v"), false, t0)
		d.SetExpire(k(name), t0)
	}
	d.SetKey(k("live"), str("v"), false, t0)
	for range 20 {
		if key, ok := d.RandomKey(t0 + 1); !ok || key != "live" {
			t.Fatalf("RandomKey = %q, %v", key, ok)
		}
	}
	if d.Len() != 1 {
		t.Fatalf("expired keys met by RandomKey must be deleted, len = %d", d.Len())
	}
}

func TestForEachSkipsExpired(t *testing.T) {
	d := NewKeyspace(1).DB(0)
	d.SetKey(k("a"), str("v"), false, t0)
	d.SetKey(k("b"), str("v"), false, t0)
	d.SetExpire(k("b"), t0)
	var got []string
	d.ForEach(t0+1, func(key string, _ *Object) bool {
		got = append(got, key)
		return true
	})
	slices.Sort(got)
	if !slices.Equal(got, []string{"a"}) {
		t.Fatalf("got %v", got)
	}
}

func TestFlush(t *testing.T) {
	ks := NewKeyspace(2)
	ks.DB(0).SetKey(k("a"), str("v"), false, t0)
	ks.DB(0).SetExpire(k("a"), t0+5)
	ks.DB(1).SetKey(k("b"), str("v"), false, t0)
	if n := ks.DB(0).Flush(); n != 1 || ks.DB(0).ExpiresLen() != 0 {
		t.Fatalf("flush db0 = %d", n)
	}
	if ks.DB(1).Len() != 1 {
		t.Fatal("flushing db0 touched db1")
	}
	ks.DB(0).SetKey(k("a"), str("v"), false, t0)
	if n := ks.FlushAll(); n != 2 {
		t.Fatalf("flushall = %d", n)
	}
}

func TestLRUClock(t *testing.T) {
	d := NewKeyspace(1).DB(0)
	d.SetKey(k("a"), str("v"), false, t0)
	o := d.LookupRead(k("a"), 5_000_000)
	if o.LRU != LRUClock(5_000_000) {
		t.Fatalf("LRU = %d", o.LRU)
	}
	if LRUClock(int64(1<<24)*1000+3000) != 3 {
		t.Fatal("LRU clock must wrap at 24 bits")
	}
}
