package integration

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/redis/go-redis/v9"
)

func TestZSetBasics(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "z")

	n := rdb.ZAdd(ctx, k, redis.Z{Score: 1, Member: "a"}, redis.Z{Score: 2, Member: "b"}, redis.Z{Score: 3, Member: "c"}).Val()
	if n != 3 {
		t.Fatalf("ZADD = %d", n)
	}
	if got := rdb.ZRange(ctx, k, 0, -1).Val(); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("ZRANGE = %q", got)
	}
	if s := rdb.ZIncrBy(ctx, k, 2.5, "a").Val(); s != 3.5 {
		t.Fatalf("ZINCRBY = %v", s)
	}
	if got := rdb.ZRangeWithScores(ctx, k, 0, -1).Val(); got[2] != (redis.Z{Score: 3.5, Member: "a"}) {
		t.Fatalf("ZRANGE WITHSCORES = %v", got)
	}
	if r := rdb.ZRank(ctx, k, "a").Val(); r != 2 {
		t.Fatalf("ZRANK = %d", r)
	}
	if r := rdb.ZRevRank(ctx, k, "a").Val(); r != 0 {
		t.Fatalf("ZREVRANK = %d", r)
	}
	if rs := rdb.ZRankWithScore(ctx, k, "b").Val(); rs.Rank != 0 || rs.Score != 2 {
		t.Fatalf("ZRANK WITHSCORE = %+v", rs)
	}
	if got := rdb.ZRangeByScore(ctx, k, &redis.ZRangeBy{Min: "(2", Max: "+inf"}).Val(); !slices.Equal(got, []string{"c", "a"}) {
		t.Fatalf("ZRANGEBYSCORE = %q", got)
	}
	if got := rdb.ZMScore(ctx, k, "c", "nope").Val(); !slices.Equal(got, []float64{3, 0}) {
		t.Fatalf("ZMSCORE = %v", got)
	}
	if c := rdb.ZCount(ctx, k, "2", "3").Val(); c != 2 {
		t.Fatalf("ZCOUNT = %d", c)
	}
	if got := rdb.ZPopMin(ctx, k).Val(); len(got) != 1 || got[0].Member != "b" {
		t.Fatalf("ZPOPMIN = %v", got)
	}
	if n := rdb.ZRem(ctx, k, "a", "c").Val(); n != 2 {
		t.Fatalf("ZREM = %d", n)
	}
	if e := rdb.Exists(ctx, k).Val(); e != 0 {
		t.Fatal("empty sorted set still exists")
	}
}

// TestZSetLeaderboard is the classic use: many players, scores that keep
// changing, top-N and "what is my rank" queries. Every answer is checked
// against a sorted copy kept in the test.
func TestZSetLeaderboard(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "board")
	rng := rand.New(rand.NewPCG(5, 6))

	const players = 2000
	scores := make(map[string]float64, players)
	batch := make([]redis.Z, 0, players)
	for i := range players {
		p := fmt.Sprintf("p%04d", i)
		scores[p] = float64(rng.IntN(1000))
		batch = append(batch, redis.Z{Score: scores[p], Member: p})
	}
	rdb.ZAdd(ctx, k, batch...)
	for range 3000 {
		p := fmt.Sprintf("p%04d", rng.IntN(players))
		inc := float64(rng.IntN(21) - 10)
		scores[p] += inc
		if got := rdb.ZIncrBy(ctx, k, inc, p).Val(); got != scores[p] {
			t.Fatalf("ZINCRBY %s = %v, want %v", p, got, scores[p])
		}
	}

	// Expected order: highest score first, ties by member descending, as
	// ZREVRANGE walks the (score, member) order backwards.
	order := make([]string, 0, players)
	for p := range scores {
		order = append(order, p)
	}
	slices.SortFunc(order, func(a, b string) int {
		if scores[a] != scores[b] {
			if scores[a] > scores[b] {
				return -1
			}
			return 1
		}
		if a > b {
			return -1
		}
		return 1
	})

	if got := rdb.ZRevRange(ctx, k, 0, 9).Val(); !slices.Equal(got, order[:10]) {
		t.Fatalf("top 10 = %q, want %q", got, order[:10])
	}
	for _, i := range []int{0, 1, 500, 1234, players - 1} {
		if r := rdb.ZRevRank(ctx, k, order[i]).Val(); r != int64(i) {
			t.Fatalf("ZREVRANK %s = %d, want %d", order[i], r, i)
		}
	}
	if c := rdb.ZCard(ctx, k).Val(); c != players {
		t.Fatalf("ZCARD = %d", c)
	}
}
