package db

import (
	"math"
	"strconv"
	"testing"
)

func TestDenseTable(t *testing.T) {
	tb := newDenseTable[int]()
	for i := range 100 {
		tb.Set(strconv.Itoa(i), i)
	}
	tb.Set("5", 500) // overwrite keeps one entry
	if tb.Len() != 100 {
		t.Fatalf("len = %d", tb.Len())
	}
	for i := 0; i < 100; i += 2 {
		if !tb.Delete([]byte(strconv.Itoa(i))) {
			t.Fatalf("delete %d", i)
		}
	}
	if tb.Delete([]byte("0")) {
		t.Fatal("deleted twice")
	}
	for i := range 100 {
		v, ok := tb.Get([]byte(strconv.Itoa(i)))
		want := i
		if i == 5 {
			want = 500
		}
		if ok != (i%2 == 1) || (ok && v != want) {
			t.Fatalf("get %d = %d, %v", i, v, ok)
		}
	}
	seen := map[string]bool{}
	tb.ForEach(func(k string, _ int) bool { seen[k] = true; return true })
	if len(seen) != 50 {
		t.Fatalf("ForEach saw %d keys", len(seen))
	}
	if s := tb.Sample(nil, 80); len(s) != 50 {
		t.Fatalf("sample larger than table = %d keys", len(s))
	}
	tb.Clear()
	if _, _, ok := tb.Random(); ok || tb.Len() != 0 {
		t.Fatal("not cleared")
	}
}

// The reason for the dense table: after half the keys were deleted, the
// survivors must not be over-represented in samples.
func TestDenseTableSampleIsUniform(t *testing.T) {
	tb := newDenseTable[bool]()
	const n = 100_000
	for i := range n {
		tb.Set(strconv.Itoa(i), i%100 == 0) // 1% "marked" keys
	}
	for i := range n { // delete 90% of the unmarked ones
		if i%100 != 0 && i%10 != 0 {
			tb.Delete([]byte(strconv.Itoa(i)))
		}
	}
	// Remaining: 1000 marked, 9000 unmarked → marked share 10%.
	marked, total := 0, 0
	for range 20_000 {
		for _, k := range tb.Sample(nil, 20) {
			v, _ := tb.Get([]byte(k))
			if v {
				marked++
			}
			total++
		}
	}
	share := float64(marked) / float64(total)
	if math.Abs(share-0.10) > 0.01 {
		t.Fatalf("marked keys are %.3f of samples, want 0.10", share)
	}
}
