package db

import (
	"strconv"
	"testing"
	"time"
)

func fill(d *DB, prefix string, n int, when int64) {
	for i := range n {
		k := []byte(prefix + strconv.Itoa(i))
		d.SetKey(k, str("v"), false, t0)
		if when != 0 {
			d.SetExpire(k, when)
		}
	}
}

// One million expired keys that nobody reads are all deleted, and no single
// cycle runs much past its budget.
func TestActiveExpireDeletesUnreadKeys(t *testing.T) {
	if testing.Short() {
		t.Skip("1M keys")
	}
	ks := NewKeyspace(16)
	d := ks.DB(3)
	const n = 1_000_000
	fill(d, "exp:", n, t0+100)
	fill(d, "keep:", 1000, 0)          // no TTL
	fill(d, "later:", 1000, t0+999999) // TTL not reached

	const budget = 25 * time.Millisecond
	now := t0 + 200
	// One sample round past the budget is allowed, plus scheduler noise.
	const limit = budget + 20*time.Millisecond
	deleted, cycles, over := 0, 0, 0
	var worst time.Duration
	for d.Len() > 2000 {
		start := time.Now()
		deleted += ks.ActiveExpireCycle(now, budget)
		took := time.Since(start)
		worst = max(worst, took)
		if took > limit {
			over++
		}
		if cycles++; cycles > 100_000 {
			t.Fatalf("not converging: %d keys left", d.Len())
		}
	}
	t.Logf("%d keys deleted in %d cycles, slowest cycle %v, %d over %v", deleted, cycles, worst, over, limit)

	if deleted != n || ks.Stats.ExpiredKeys != n {
		t.Fatalf("deleted %d, expired_keys %d, want %d", deleted, ks.Stats.ExpiredKeys, n)
	}
	if d.Len() != 2000 || d.ExpiresLen() != 1000 {
		t.Fatalf("live keys touched: len %d, expires %d", d.Len(), d.ExpiresLen())
	}
	// The wall clock also counts GC pauses and preemption, which the cycle
	// cannot control: with 1M keys on the heap under -race on a 2-core CI
	// runner one cycle took 53ms. A few such outliers are fine; a cycle
	// that ignores its budget would overrun on most cycles.
	if over > max(1, cycles/100) {
		t.Fatalf("%d of %d cycles took over %v (slowest %v)", over, cycles, limit, worst)
	}
}

// When few keys are expired, a cycle samples a little and stops: it does
// not walk the whole table.
func TestActiveExpireStopsWhenLittleIsExpired(t *testing.T) {
	ks := NewKeyspace(1)
	d := ks.DB(0)
	fill(d, "later:", 100_000, t0+999999)
	start := time.Now()
	if n := ks.ActiveExpireCycle(t0, time.Second); n != 0 {
		t.Fatalf("deleted %d live keys", n)
	}
	if took := time.Since(start); took > 50*time.Millisecond {
		t.Fatalf("cycle took %v with nothing to expire", took)
	}
}

// Every database gets its turn, even when the first one alone could use
// the whole budget.
func TestActiveExpireVisitsAllDatabases(t *testing.T) {
	ks := NewKeyspace(16)
	for i := range 16 {
		fill(ks.DB(i), "k", 50, t0)
	}
	for range 1000 {
		ks.ActiveExpireCycle(t0+1, 10*time.Millisecond)
	}
	for i := range 16 {
		if n := ks.DB(i).Len(); n != 0 {
			t.Fatalf("db %d still has %d expired keys", i, n)
		}
	}
}
