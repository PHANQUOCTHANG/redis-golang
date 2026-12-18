package zset

import (
	"math"
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/skiplist"
)

// check verifies that the map and the skiplist hold the same members.
func check(t *testing.T, z *ZSet) {
	t.Helper()
	if z.zsl.Len() != z.dict.Len() {
		t.Fatalf("skiplist has %d members, map %d", z.zsl.Len(), z.dict.Len())
	}
	for n := z.zsl.First(); n != nil; n = n.Next() {
		if s, ok := z.dict.GetString(n.Member); !ok || s != n.Score {
			t.Fatalf("member %q: skiplist score %v, map (%v, %v)", n.Member, n.Score, s, ok)
		}
	}
}

func TestAddFlags(t *testing.T) {
	z := New()
	steps := []struct {
		member string
		score  float64
		flags  AddFlags
		want   Outcome
		score2 float64
	}{
		{"a", 1, 0, Added, 1},
		{"a", 1, 0, Unchanged, 1},
		{"a", 2, 0, Updated, 2},
		{"a", 5, AddNX, Skipped, 0},
		{"b", 5, AddXX, Skipped, 0},
		{"b", 5, AddNX, Added, 5},
		{"a", 1, AddGT, Skipped, 0},
		{"a", 3, AddGT, Updated, 3},
		{"a", 3, AddGT, Skipped, 0}, // GT needs strictly greater
		{"a", 4, AddLT, Skipped, 0},
		{"a", 1, AddLT, Updated, 1},
		{"a", 2, AddIncr, Updated, 3},
		{"a", 0, AddIncr, Unchanged, 3},
		{"a", -1, AddIncr | AddGT, Skipped, 0},
		{"c", 7, AddIncr, Added, 7},
		{"a", math.Inf(1), AddIncr, Updated, math.Inf(1)},
		{"a", math.Inf(-1), AddIncr, NaN, 0},
		{"a", math.NaN(), 0, NaN, 0},
	}
	for i, s := range steps {
		got, score := z.Add([]byte(s.member), s.score, s.flags)
		if got != s.want || (got != Skipped && got != NaN && score != s.score2) {
			t.Fatalf("step %d: Add(%q, %v, %b) = %v, %v; want %v, %v",
				i, s.member, s.score, s.flags, got, score, s.want, s.score2)
		}
		check(t, z)
	}
	if s, _ := z.Score([]byte("a")); !math.IsInf(s, 1) {
		t.Fatalf("NaN increment changed the score to %v", s)
	}
}

func TestRankAndRemove(t *testing.T) {
	z := New()
	for i, m := range []string{"a", "b", "c", "d"} {
		z.Insert(m, float64(i))
	}
	if r, s, ok := z.Rank([]byte("c"), false); !ok || r != 2 || s != 2 {
		t.Fatalf("Rank(c) = %d, %v, %v", r, s, ok)
	}
	if r, _, _ := z.Rank([]byte("c"), true); r != 1 {
		t.Fatalf("reverse Rank(c) = %d", r)
	}
	if _, _, ok := z.Rank([]byte("z"), false); ok {
		t.Fatal("Rank of a missing member")
	}
	if !z.Remove([]byte("b")) || z.Remove([]byte("b")) {
		t.Fatal("Remove(b) twice")
	}
	check(t, z)
	if n := z.DeleteRangeByScore(skiplist.ScoreRange{Min: 2, Max: math.Inf(1)}); n != 2 {
		t.Fatalf("DeleteRangeByScore removed %d", n)
	}
	check(t, z)
	if z.Len() != 1 {
		t.Fatalf("Len = %d", z.Len())
	}
	z.Insert("x", 0)
	if n := z.DeleteRangeByLex(skiplist.LexRange{Min: skiplist.LexBound{NegInf: true}, Max: skiplist.LexBound{Value: "b"}}); n != 1 {
		t.Fatalf("DeleteRangeByLex removed %d", n)
	}
	if n := z.DeleteRangeByRank(0, 0); n != 1 || z.Len() != 0 {
		t.Fatalf("DeleteRangeByRank removed %d, %d left", n, z.Len())
	}
	check(t, z)
}
