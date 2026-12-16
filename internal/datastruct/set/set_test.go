package set

import (
	"math/rand/v2"
	"strconv"
	"testing"
)

// TestAgainstMap runs random operations on a Set and on a map and
// requires the same contents, and a consistent index, after each one.
func TestAgainstMap(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	s := New(0)
	model := map[string]bool{}
	for step := range 20_000 {
		m := strconv.Itoa(rng.IntN(500))
		switch rng.IntN(4) {
		case 0, 1:
			if got, want := s.Add(m), !model[m]; got != want {
				t.Fatalf("step %d: Add(%s) = %v", step, m, got)
			}
			model[m] = true
		case 2:
			if got := s.Remove([]byte(m)); got != model[m] {
				t.Fatalf("step %d: Remove(%s) = %v", step, m, got)
			}
			delete(model, m)
		case 3:
			if s.Len() > 0 {
				p := s.PopRandom()
				if !model[p] {
					t.Fatalf("step %d: PopRandom returned non-member %s", step, p)
				}
				delete(model, p)
			}
		}
		if s.Len() != len(model) || s.index.Len() != len(model) {
			t.Fatalf("step %d: Len = %d, want %d", step, s.Len(), len(model))
		}
	}
	for i, m := range s.members {
		if j, _ := s.index.GetString(m); j != i || !model[m] {
			t.Fatalf("index of %s is wrong", m)
		}
	}
}

// Each member must come up about equally often, even after many removals
// (the case where sampling a Go map is badly skewed).
func TestRandomIsUniform(t *testing.T) {
	s := New(0)
	for i := range 10_000 {
		s.Add(strconv.Itoa(i))
	}
	for i := range 9_990 {
		s.Remove([]byte(strconv.Itoa(i)))
	}
	counts := map[string]int{}
	const draws = 100_000
	for range draws {
		counts[s.Random()]++
	}
	if len(counts) != 10 {
		t.Fatalf("drew %d distinct members, want 10", len(counts))
	}
	for m, n := range counts {
		if n < draws/10*8/10 || n > draws/10*12/10 {
			t.Errorf("member %s drawn %d times, expected about %d", m, n, draws/10)
		}
	}
}

func TestRandomDistinct(t *testing.T) {
	s := New(0)
	for i := range 100 {
		s.Add(strconv.Itoa(i))
	}
	for _, n := range []int{0, 1, 10, 33, 34, 99, 100} {
		got := s.RandomDistinct(n)
		seen := map[string]bool{}
		for _, m := range got {
			if seen[m] || !s.HasString(m) {
				t.Fatalf("RandomDistinct(%d): duplicate or non-member %s", n, m)
			}
			seen[m] = true
		}
		if len(got) != n {
			t.Fatalf("RandomDistinct(%d) returned %d", n, len(got))
		}
	}
	if s.Len() != 100 {
		t.Fatal("RandomDistinct modified the set")
	}
}
