package skiplist

import (
	"cmp"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
)

type entry struct {
	score  float64
	member string
}

func compareEntry(a, b entry) int {
	if c := cmp.Compare(a.score, b.score); c != 0 {
		return c
	}
	return cmp.Compare(a.member, b.member)
}

// checkInvariants walks every level and verifies order, spans, backward
// links, tail, length and level against the model, which must be sorted.
func checkInvariants(t *testing.T, l *List, model []entry, step int) {
	t.Helper()
	fail := func(format string, args ...any) {
		t.Helper()
		t.Fatalf("step %d: %s", step, fmt.Sprintf(format, args...))
	}
	if l.Len() != len(model) {
		fail("Len = %d, want %d", l.Len(), len(model))
	}
	// Level 0 against the model, and each node's rank (header = 0).
	rank := map[*Node]int{l.header: 0}
	var prev *Node
	i := 0
	for x := l.First(); x != nil; x = x.Next() {
		if i >= len(model) {
			fail("list longer than model")
		}
		if x.Score != model[i].score || x.Member != model[i].member {
			fail("pos %d = (%v,%q), want (%v,%q)", i, x.Score, x.Member, model[i].score, model[i].member)
		}
		if x.Prev() != prev {
			fail("bad backward link at pos %d", i)
		}
		if len(x.levels) < 1 || len(x.levels) > MaxLevel {
			fail("node height %d", len(x.levels))
		}
		i++
		rank[x] = i
		prev = x
	}
	if i != len(model) || l.Last() != prev {
		fail("length or tail wrong")
	}
	// Every level: links move forward and span = rank distance.
	maxHeight := 1
	for x := l.First(); x != nil; x = x.Next() {
		maxHeight = max(maxHeight, len(x.levels))
	}
	if l.level != maxHeight {
		fail("level = %d, tallest node = %d", l.level, maxHeight)
	}
	for lv := range l.level {
		for x := l.header; x != nil; x = x.levels[lv].forward {
			f := x.levels[lv].forward
			want := len(model) - rank[x] // to the end when forward is nil
			if f != nil {
				if len(f.levels) <= lv {
					fail("level %d links to a node of height %d", lv, len(f.levels))
				}
				want = rank[f] - rank[x]
			}
			if x.levels[lv].span != want {
				fail("level %d span after rank %d = %d, want %d", lv, rank[x], x.levels[lv].span, want)
			}
		}
	}
}

func randScore(rng *rand.Rand) float64 {
	switch rng.IntN(20) {
	case 0:
		return math.Inf(-1)
	case 1:
		return math.Inf(1)
	case 2, 3, 4:
		return float64(rng.IntN(400)) / 4 // fractions
	default:
		return float64(rng.IntN(60)) // few values: many ties, member decides
	}
}

func randScoreRange(rng *rand.Rand) ScoreRange {
	r := ScoreRange{Min: randScore(rng), Max: randScore(rng), MinEx: rng.IntN(2) == 0, MaxEx: rng.IntN(2) == 0}
	if rng.IntN(4) != 0 && r.Min > r.Max {
		r.Min, r.Max = r.Max, r.Min // mostly non-empty ranges
	}
	return r
}

// TestAgainstSortedSlice runs 10^5 random operations per seed on a List
// and on a sorted slice and requires the same answers.
func TestAgainstSortedSlice(t *testing.T) {
	steps := 100_000
	if testing.Short() {
		steps = 10_000
	}
	for seed := range uint64(3) {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, seed*31+7))
			l := NewWithSource(rand.NewPCG(seed+100, seed))
			var model []entry
			scoreOf := map[string]float64{}
			find := func(e entry) (int, bool) { return slices.BinarySearchFunc(model, e, compareEntry) }
			randMember := func() string { return "m" + strconv.Itoa(rng.IntN(2000)) }
			present := func() (entry, bool) {
				if len(model) == 0 {
					return entry{}, false
				}
				return model[rng.IntN(len(model))], true
			}

			for step := range steps {
				switch op := rng.IntN(100); {
				case op < 35: // insert
					m := randMember()
					if _, ok := scoreOf[m]; ok {
						continue
					}
					e := entry{randScore(rng), m}
					n := l.Insert(e.score, e.member)
					if n.Score != e.score || n.Member != e.member {
						t.Fatalf("step %d: Insert returned the wrong node", step)
					}
					i, _ := find(e)
					model = slices.Insert(model, i, e)
					scoreOf[m] = e.score

				case op < 50: // delete, present or not
					e, ok := present()
					if !ok || rng.IntN(4) == 0 {
						e = entry{randScore(rng), randMember()}
					}
					i, found := find(e)
					if got := l.Delete(e.score, e.member); got != found {
						t.Fatalf("step %d: Delete(%v,%q) = %v, want %v", step, e.score, e.member, got, found)
					}
					if found {
						model = slices.Delete(model, i, i+1)
						delete(scoreOf, e.member)
					}

				case op < 65: // update score: small steps stay in place, big ones move
					e, ok := present()
					if !ok {
						continue
					}
					ns := e.score + float64(rng.IntN(3)-1)/8
					if rng.IntN(2) == 0 {
						ns = randScore(rng)
					}
					n := l.UpdateScore(e.score, e.member, ns)
					if n == nil || n.Score != ns || n.Member != e.member {
						t.Fatalf("step %d: UpdateScore returned %v", step, n)
					}
					i, _ := find(e)
					model = slices.Delete(model, i, i+1)
					ne := entry{ns, e.member}
					j, _ := find(ne)
					model = slices.Insert(model, j, ne)
					scoreOf[e.member] = ns
					if l.UpdateScore(ns, e.member+"x", 0) != nil {
						t.Fatalf("step %d: UpdateScore of an absent member must fail", step)
					}

				case op < 80: // Rank and ByRank
					if e, ok := present(); ok {
						want, _ := find(e)
						if got := l.Rank(e.score, e.member); got != want {
							t.Fatalf("step %d: Rank(%v,%q) = %d, want %d", step, e.score, e.member, got, want)
						}
					}
					if got := l.Rank(randScore(rng), "absent"); got != -1 {
						t.Fatalf("step %d: Rank of absent = %d", step, got)
					}
					r := rng.IntN(len(model)+2) - 1
					n := l.ByRank(r)
					if r < 0 || r >= len(model) {
						if n != nil {
							t.Fatalf("step %d: ByRank(%d) out of range returned a node", step, r)
						}
					} else if n == nil || n.Member != model[r].member || n.Score != model[r].score {
						t.Fatalf("step %d: ByRank(%d) = %v, want %v", step, r, n, model[r])
					}

				case op < 95: // score range lookups
					r := randScoreRange(rng)
					lo := slices.IndexFunc(model, func(e entry) bool { return r.Contains(e.score) })
					hi := -1
					for k := len(model) - 1; k >= 0; k-- {
						if r.Contains(model[k].score) {
							hi = k
							break
						}
					}
					checkNodeAt(t, step, "FirstInRange", l.FirstInRange(r), model, lo)
					checkNodeAt(t, step, "LastInRange", l.LastInRange(r), model, hi)

				case op < 98: // delete by score
					r := randScoreRange(rng)
					var gone []string
					n := l.DeleteRangeByScore(r, func(x *Node) { gone = append(gone, x.Member) })
					var want []string
					model = slices.DeleteFunc(model, func(e entry) bool {
						if r.Contains(e.score) {
							want = append(want, e.member)
							delete(scoreOf, e.member)
							return true
						}
						return false
					})
					if n != len(want) || !slices.Equal(gone, want) {
						t.Fatalf("step %d: DeleteRangeByScore removed %v, want %v", step, gone, want)
					}

				default: // delete by rank
					start := rng.IntN(len(model)+3) - 2
					stop := start + rng.IntN(5)
					var gone []string
					n := l.DeleteRangeByRank(start, stop, func(x *Node) { gone = append(gone, x.Member) })
					lo, hi := max(start, 0), min(stop, len(model)-1)
					var want []string
					if lo <= hi {
						for _, e := range model[lo : hi+1] {
							want = append(want, e.member)
							delete(scoreOf, e.member)
						}
						model = slices.Delete(model, lo, hi+1)
					}
					if n != len(want) || !slices.Equal(gone, want) {
						t.Fatalf("step %d: DeleteRangeByRank(%d,%d) removed %v, want %v", step, start, stop, gone, want)
					}
				}
				if step%200 == 0 {
					checkInvariants(t, l, model, step)
				}
			}
			checkInvariants(t, l, model, steps)
		})
	}
}

func checkNodeAt(t *testing.T, step int, what string, n *Node, model []entry, i int) {
	t.Helper()
	if i < 0 {
		if n != nil {
			t.Fatalf("step %d: %s = (%v,%q), want nil", step, what, n.Score, n.Member)
		}
		return
	}
	if n == nil || n.Score != model[i].score || n.Member != model[i].member {
		t.Fatalf("step %d: %s = %v, want %v", step, what, n, model[i])
	}
}

func TestUpdateScoreInPlace(t *testing.T) {
	l := New()
	l.Insert(1, "a")
	b := l.Insert(2, "b")
	l.Insert(3, "c")

	// Still between a and c: same node, nothing relinked.
	if got := l.UpdateScore(2, "b", 2.5); got != b {
		t.Fatal("score change that keeps the order must update the node in place")
	}
	// Past c: moved, and order follows the new score.
	if got := l.UpdateScore(2.5, "b", 10); got == nil || got.Score != 10 {
		t.Fatalf("UpdateScore moving the node returned %v", got)
	}
	var order []string
	for x := l.First(); x != nil; x = x.Next() {
		order = append(order, x.Member)
	}
	if !slices.Equal(order, []string{"a", "c", "b"}) {
		t.Fatalf("order = %v", order)
	}
	// Equal score: member decides, so (3,"b") would sort before (3,"c").
	if got := l.UpdateScore(10, "b", 3); got == nil || l.Rank(3, "b") != 1 {
		t.Fatalf("tie on score must order by member, rank = %d", l.Rank(3, "b"))
	}
}

func TestLexRange(t *testing.T) {
	l := New()
	for _, m := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		l.Insert(0, m)
	}
	inc := func(v string) LexBound { return LexBound{Value: v} }
	exc := func(v string) LexBound { return LexBound{Value: v, Exclusive: true} }
	neg, pos := LexBound{NegInf: true}, LexBound{PosInf: true}

	cases := []struct {
		r           LexRange
		first, last string // "" = nil
	}{
		{LexRange{neg, pos}, "a", "g"},
		{LexRange{neg, inc("c")}, "a", "c"},
		{LexRange{neg, exc("c")}, "a", "b"},
		{LexRange{inc("aaa"), exc("g")}, "b", "f"},
		{LexRange{exc("a"), inc("a")}, "", ""},
		{LexRange{inc("c"), inc("c")}, "c", "c"},
		{LexRange{inc("z"), pos}, "", ""},
		{LexRange{pos, neg}, "", ""},
		{LexRange{inc("e"), inc("b")}, "", ""},
	}
	name := func(n *Node) string {
		if n == nil {
			return ""
		}
		return n.Member
	}
	for _, c := range cases {
		if f, la := name(l.FirstInLexRange(c.r)), name(l.LastInLexRange(c.r)); f != c.first || la != c.last {
			t.Errorf("%+v: first/last = %q/%q, want %q/%q", c.r, f, la, c.first, c.last)
		}
	}

	var gone []string
	n := l.DeleteRangeByLex(LexRange{exc("b"), inc("e")}, func(x *Node) { gone = append(gone, x.Member) })
	if n != 3 || !slices.Equal(gone, []string{"c", "d", "e"}) {
		t.Fatalf("DeleteRangeByLex removed %d %v", n, gone)
	}
	checkInvariants(t, l, []entry{{0, "a"}, {0, "b"}, {0, "f"}, {0, "g"}}, 0)
}

func TestEmpty(t *testing.T) {
	l := New()
	if l.First() != nil || l.Last() != nil || l.ByRank(0) != nil || l.Rank(1, "x") != -1 || l.Delete(1, "x") {
		t.Fatal("empty list must find nothing")
	}
	all := ScoreRange{Min: math.Inf(-1), Max: math.Inf(1)}
	if l.FirstInRange(all) != nil || l.DeleteRangeByScore(all, nil) != 0 || l.DeleteRangeByRank(0, -1, nil) != 0 {
		t.Fatal("empty list ranges must be empty")
	}
	// Grow then shrink back: level must fall back to 1.
	for i := range 1000 {
		l.Insert(float64(i), "m"+strconv.Itoa(i))
	}
	l.DeleteRangeByRank(0, 999, nil)
	if l.Len() != 0 || l.level != 1 || l.First() != nil || l.Last() != nil {
		t.Fatalf("after deleting all: len=%d level=%d", l.Len(), l.level)
	}
}

func TestLevelDistribution(t *testing.T) {
	l := NewWithSource(rand.NewPCG(1, 2))
	const n = 200_000
	counts := make([]int, MaxLevel+1)
	for range n {
		counts[l.randomLevel()]++
	}
	// P(level >= k) = 0.25^(k-1): about 75% of nodes have height 1.
	if frac := float64(counts[1]) / n; frac < 0.74 || frac > 0.76 {
		t.Fatalf("height 1 fraction = %.3f, want ~0.75", frac)
	}
	if frac := float64(counts[2]) / n; frac < 0.18 || frac > 0.195 {
		t.Fatalf("height 2 fraction = %.3f, want ~0.1875", frac)
	}
}

func benchList(n int) (*List, []string) {
	l := NewWithSource(rand.NewPCG(1, 1))
	members := make([]string, n)
	for i := range n {
		members[i] = "member:" + strconv.Itoa(i)
		l.Insert(float64(i), members[i])
	}
	return l, members
}

func BenchmarkInsertRandom(b *testing.B) {
	rng := rand.New(rand.NewPCG(1, 2))
	l := New()
	i := 0
	for b.Loop() {
		l.Insert(rng.Float64(), "m"+strconv.Itoa(i))
		i++
	}
}

func BenchmarkRank1M(b *testing.B) {
	l, members := benchList(1_000_000)
	rng := rand.New(rand.NewPCG(3, 4))
	for b.Loop() {
		i := rng.IntN(len(members))
		if l.Rank(float64(i), members[i]) != i {
			b.Fatal("wrong rank")
		}
	}
}

func BenchmarkByRank1M(b *testing.B) {
	l, _ := benchList(1_000_000)
	rng := rand.New(rand.NewPCG(5, 6))
	for b.Loop() {
		if l.ByRank(rng.IntN(1_000_000)) == nil {
			b.Fatal("missing node")
		}
	}
}

func BenchmarkUpdateScoreInPlace(b *testing.B) {
	l, members := benchList(100_000)
	rng := rand.New(rand.NewPCG(7, 8))
	scores := make([]float64, len(members))
	for i := range scores {
		scores[i] = float64(i)
	}
	for b.Loop() {
		i := rng.IntN(len(members))
		ns := scores[i] + 1e-9 // stays between its neighbours
		l.UpdateScore(scores[i], members[i], ns)
		scores[i] = ns
	}
}

// Nodes of the usual heights are one allocation; taller ones are two.
func TestNewNode(t *testing.T) {
	for lvl := 1; lvl <= MaxLevel; lvl++ {
		if n := newNode(lvl); n.Levels() != lvl || cap(n.levels) != lvl {
			t.Fatalf("newNode(%d) has %d levels (cap %d)", lvl, n.Levels(), cap(n.levels))
		}
		want := 1.0
		if lvl > InlineLevels {
			want = 2
		}
		var sink *Node
		if got := testing.AllocsPerRun(100, func() { sink = newNode(lvl) }); got != want {
			t.Errorf("newNode(%d) makes %v allocations, want %v", lvl, got, want)
		}
		_ = sink
	}
}
