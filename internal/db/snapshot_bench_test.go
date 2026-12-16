package db

import (
	"strconv"
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/zset"
)

// Snapshot pause: how long the executor (so every client) waits while a
// BGSAVE or an AOF rewrite copies the dataset. See docs/BENCHMARK.md.

func BenchmarkSnapshot1MStrings(b *testing.B) {
	ks := NewKeyspace(1)
	d := ks.DB(0)
	for i := range 1_000_000 {
		k := strconv.Itoa(i)
		d.SetKey([]byte("key:"+k), NewString([]byte("value:"+k)), false, 0)
	}
	b.ResetTimer()
	for range b.N {
		if ks.Snapshot(0).Keys != 1_000_000 {
			b.Fatal("bad snapshot")
		}
	}
}

func BenchmarkSnapshot1MZSet(b *testing.B) {
	ks := NewKeyspace(1)
	z := zset.New()
	for i := range 1_000_000 {
		z.Insert("member:"+strconv.Itoa(i), float64(i))
	}
	ks.DB(0).SetKey([]byte("z"), NewZSet(z), false, 0)
	b.ResetTimer()
	for range b.N {
		ks.Snapshot(0)
	}
}
