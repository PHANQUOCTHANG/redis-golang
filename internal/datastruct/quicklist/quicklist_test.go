package quicklist

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
)

// check compares l with the model slice and verifies the node links.
func check(t *testing.T, l *List, model [][]byte, step int, op string) {
	t.Helper()
	if l.Len() != len(model) {
		t.Fatalf("step %d (%s): Len = %d, want %d", step, op, l.Len(), len(model))
	}
	var got [][]byte
	count, nodes := 0, 0
	var prev *node
	for n := l.head; n != nil; n = n.next {
		if n.prev != prev {
			t.Fatalf("step %d (%s): broken prev link", step, op)
		}
		if n.len() == 0 {
			t.Fatalf("step %d (%s): empty node kept", step, op)
		}
		if n.lo < 0 || n.hi > NodeSize || n.lo > n.hi {
			t.Fatalf("step %d (%s): bad bounds lo=%d hi=%d", step, op, n.lo, n.hi)
		}
		for i := range n.buf {
			if (i < n.lo || i >= n.hi) && n.buf[i] != nil {
				t.Fatalf("step %d (%s): stale reference outside [lo,hi)", step, op)
			}
		}
		got = append(got, n.buf[n.lo:n.hi]...)
		count += n.len()
		nodes++
		prev = n
	}
	if prev != l.tail || nodes != l.nodes || count != l.length {
		t.Fatalf("step %d (%s): tail/nodes/length bookkeeping is wrong", step, op)
	}
	if !slices.EqualFunc(got, model, bytes.Equal) {
		t.Fatalf("step %d (%s): contents differ\n got  %q\n want %q", step, op, got, model)
	}
}

// TestAgainstSlice runs random operations on a List and on a slice and
// requires identical contents after each one.
func TestAgainstSlice(t *testing.T) {
	for seed := range uint64(20) {
		rng := rand.New(rand.NewPCG(seed, seed*7+1))
		l := New()
		var model [][]byte
		next := 0
		val := func() []byte {
			next++
			return []byte(strconv.Itoa(next % 50)) // small range: duplicates for RemoveFunc
		}
		steps := 4000
		for step := range steps {
			var op string
			switch r := rng.IntN(100); {
			case r < 20:
				op = "PushFront"
				v := val()
				l.PushFront(v)
				model = slices.Insert(model, 0, v)
			case r < 40:
				op = "PushBack"
				v := val()
				l.PushBack(v)
				model = append(model, v)
			case r < 50:
				op = "PopFront"
				v, ok := l.PopFront()
				if ok != (len(model) > 0) || (ok && !bytes.Equal(v, model[0])) {
					t.Fatalf("step %d: PopFront = %q %v", step, v, ok)
				}
				if ok {
					model = model[1:]
				}
			case r < 60:
				op = "PopBack"
				v, ok := l.PopBack()
				if ok != (len(model) > 0) || (ok && !bytes.Equal(v, model[len(model)-1])) {
					t.Fatalf("step %d: PopBack = %q %v", step, v, ok)
				}
				if ok {
					model = model[:len(model)-1]
				}
			case r < 70:
				op = "Insert"
				i := rng.IntN(len(model) + 1)
				v := val()
				l.Insert(i, v)
				model = slices.Insert(model, i, v)
			case r < 75 && len(model) > 0:
				op = "Remove"
				i := rng.IntN(len(model))
				l.Remove(i)
				model = slices.Delete(model, i, i+1)
			case r < 80 && len(model) > 0:
				op = "Set+Index"
				i := rng.IntN(len(model))
				if !bytes.Equal(l.Index(i), model[i]) {
					t.Fatalf("step %d: Index(%d) = %q, want %q", step, i, l.Index(i), model[i])
				}
				v := val()
				l.Set(i, v)
				model[i] = v
			case r < 85:
				op = "RemoveFunc"
				target := strconv.Itoa(rng.IntN(50))
				limit := rng.IntN(4) // 0 = all
				reverse := rng.IntN(2) == 0
				want := removeModel(&model, target, limit, reverse)
				if got := l.RemoveFunc(func(b []byte) bool { return string(b) == target }, limit, reverse); got != want {
					t.Fatalf("step %d: RemoveFunc = %d, want %d", step, got, want)
				}
			case r < 88 && len(model) > 0:
				op = "Trim"
				a := rng.IntN(len(model))
				b := a + rng.IntN(len(model)-a)
				l.Trim(a, b)
				model = slices.Clone(model[a : b+1])
			case r < 95 && len(model) > 0:
				op = "Iter"
				i := rng.IntN(len(model))
				reverse := rng.IntN(2) == 0
				it := l.Iter(i, reverse)
				var got [][]byte
				for v, ok := it.Next(); ok; v, ok = it.Next() {
					got = append(got, v)
				}
				var want [][]byte
				if reverse {
					want = slices.Clone(model[:i+1])
					slices.Reverse(want)
				} else {
					want = model[i:]
				}
				if !slices.EqualFunc(got, want, bytes.Equal) {
					t.Fatalf("step %d: Iter(%d, %v) = %q, want %q", step, i, reverse, got, want)
				}
			default:
				// Bulk pushes so lists span many nodes.
				op = "PushMany"
				for range rng.IntN(3 * NodeSize) {
					v := val()
					if rng.IntN(2) == 0 {
						l.PushFront(v)
						model = slices.Insert(model, 0, v)
					} else {
						l.PushBack(v)
						model = append(model, v)
					}
				}
			}
			check(t, l, model, step, op)
		}
	}
}

func removeModel(model *[][]byte, target string, limit int, reverse bool) int {
	m := *model
	removed := 0
	keep := func(i int) bool {
		if string(m[i]) == target && (limit <= 0 || removed < limit) {
			removed++
			return false
		}
		return true
	}
	var out [][]byte
	if reverse {
		for i := len(m) - 1; i >= 0; i-- {
			if keep(i) {
				out = append(out, m[i])
			}
		}
		slices.Reverse(out)
	} else {
		for i := range m {
			if keep(i) {
				out = append(out, m[i])
			}
		}
	}
	*model = out
	return removed
}

func TestEmptyList(t *testing.T) {
	var l List
	if _, ok := l.PopFront(); ok {
		t.Fatal("PopFront on empty list")
	}
	if _, ok := l.PopBack(); ok {
		t.Fatal("PopBack on empty list")
	}
	it := l.Iter(0, false)
	if _, ok := it.Next(); ok {
		t.Fatal("Iter on empty list yielded")
	}
	l.PushBack([]byte("a"))
	l.Clear()
	if l.Len() != 0 || l.head != nil {
		t.Fatal("Clear left elements")
	}
}

func BenchmarkPushPopBack(b *testing.B) {
	l := New()
	v := []byte("value")
	for i := 0; b.Loop(); i++ {
		l.PushBack(v)
		if i%2 == 1 {
			l.PopFront()
		}
	}
}

func BenchmarkPushFront(b *testing.B) {
	l := New()
	v := []byte("value")
	for b.Loop() {
		l.PushFront(v)
	}
}

func BenchmarkIndexMiddle(b *testing.B) {
	l := New()
	for range 100_000 {
		l.PushBack([]byte("v"))
	}
	for b.Loop() {
		_ = l.Index(50_000)
	}
}
