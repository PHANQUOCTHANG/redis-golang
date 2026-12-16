package zset

import (
	"math/rand/v2"
	"strconv"
	"testing"
)

// Sorted set operations on 1M members (F2.8): dict lookup + skiplist.
// Run: go test ./internal/datastruct/zset -run '^$' -bench . -benchmem

const bench1M = 1_000_000

func bigZSet() (*ZSet, []string) {
	z := New()
	members := make([]string, bench1M)
	for i := range members {
		members[i] = "m:" + strconv.Itoa(i)
		z.Insert(members[i], float64(i))
	}
	return z, members
}

// ZADD of new members into a set that already has 1M.
func BenchmarkAddNew1M(b *testing.B) {
	z, _ := bigZSet()
	rng := rand.New(rand.NewPCG(1, 2))
	i := 0
	for b.Loop() {
		z.Add([]byte("n:"+strconv.Itoa(i)), rng.Float64()*bench1M, 0)
		i++
	}
}

// ZADD that changes the score of an existing member.
func BenchmarkUpdate1M(b *testing.B) {
	z, members := bigZSet()
	rng := rand.New(rand.NewPCG(3, 4))
	for b.Loop() {
		z.Add([]byte(members[rng.IntN(bench1M)]), rng.Float64()*bench1M, 0)
	}
}

// ZSCORE: dict lookup only.
func BenchmarkScore1M(b *testing.B) {
	z, members := bigZSet()
	rng := rand.New(rand.NewPCG(5, 6))
	for b.Loop() {
		z.Score([]byte(members[rng.IntN(bench1M)]))
	}
}

// ZRANK: dict lookup + skiplist span walk.
func BenchmarkRank1M(b *testing.B) {
	z, members := bigZSet()
	rng := rand.New(rand.NewPCG(7, 8))
	for b.Loop() {
		z.Rank([]byte(members[rng.IntN(bench1M)]), false)
	}
}

// ZRANGE start start+9: find a rank in O(log N), then walk 10 nodes.
func BenchmarkRange10At1M(b *testing.B) {
	z, _ := bigZSet()
	rng := rand.New(rand.NewPCG(9, 10))
	for b.Loop() {
		n := z.List().ByRank(rng.IntN(bench1M - 10))
		for range 9 {
			n = n.Next()
		}
	}
}
