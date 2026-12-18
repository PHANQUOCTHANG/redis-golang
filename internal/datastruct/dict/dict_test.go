package dict

import (
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"
)

// check compares d with the model and verifies the counters.
func check(t *testing.T, d *Dict[int], model map[string]int) {
	t.Helper()
	if d.Len() != len(model) {
		t.Fatalf("len = %d, want %d", d.Len(), len(model))
	}
	for k, want := range model {
		if got, ok := d.GetString(k); !ok || got != want {
			t.Fatalf("get %q = %d, %v; want %d", k, got, ok, want)
		}
	}
	seen := 0
	d.ForEach(func(k string, v int) bool {
		if model[k] != v {
			t.Fatalf("ForEach %q = %d, want %d", k, v, model[k])
		}
		seen++
		return true
	})
	if seen != len(model) {
		t.Fatalf("ForEach saw %d entries, want %d", seen, len(model))
	}
}

func TestNilReadsAsEmpty(t *testing.T) {
	var d *Dict[int]
	if _, ok := d.GetString("x"); ok || d.Len() != 0 {
		t.Fatal("nil dict is not empty")
	}
	d.ForEach(func(string, int) bool { t.Fatal("entry in nil dict"); return false })
	if d.Scan(0, func(string, int) {}) != 0 {
		t.Fatal("scan of nil dict")
	}
}

func TestBasic(t *testing.T) {
	d := New[int]()
	if _, ok := d.Get([]byte("x")); ok || d.Delete([]byte("x")) {
		t.Fatal("empty dict has x")
	}
	if !d.Set("a", 1) || d.Set("a", 2) {
		t.Fatal("Set must report new keys only")
	}
	if v, _ := d.Get([]byte("a")); v != 2 {
		t.Fatalf("a = %d", v)
	}
	if !d.Delete([]byte("a")) || d.Delete([]byte("a")) || d.Len() != 0 {
		t.Fatal("delete")
	}
	d.Set("b", 1)
	d.Clear()
	if d.Len() != 0 || d.Buckets() != 0 {
		t.Fatal("not cleared")
	}
	d.Set("c", 3) // usable after Clear
	if v, ok := d.GetString("c"); !ok || v != 3 {
		t.Fatal("set after clear")
	}
}

// Random operations against a Go map, checking everything while the
// table grows, shrinks and is caught in the middle of rehashing.
func TestAgainstMap(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	d, model := New[int](), map[string]int{}
	sawRehash := false
	for i := range 200_000 {
		k := strconv.Itoa(r.IntN(5000))
		switch op := r.IntN(10); {
		case op < 5:
			_, had := model[k]
			if d.Set(k, i) == had {
				t.Fatalf("Set(%q) new=%v, model had=%v", k, !had, had)
			}
			model[k] = i
		case op < 9:
			_, had := model[k]
			if d.DeleteString(k) != had {
				t.Fatalf("Delete(%q) != %v", k, had)
			}
			delete(model, k)
		default:
			want, had := model[k]
			if got, ok := d.GetString(k); ok != had || got != want {
				t.Fatalf("Get(%q) = %d,%v want %d,%v", k, got, ok, want, had)
			}
		}
		sawRehash = sawRehash || d.IsRehashing()
		if i%20_000 == 0 {
			check(t, d, model)
		}
	}
	check(t, d, model)
	if !sawRehash {
		t.Fatal("test never caught a rehash in progress")
	}
}

func TestGrowAndShrink(t *testing.T) {
	d := New[int]()
	const n = 10_000
	for i := range n {
		d.Set(strconv.Itoa(i), i)
	}
	for d.RehashFor(time.Hour) {
	}
	if d.Buckets() < n || d.Buckets() > 2*n {
		t.Fatalf("%d keys in %d buckets", n, d.Buckets())
	}
	for i := range n - 10 {
		d.DeleteString(strconv.Itoa(i))
	}
	for d.RehashFor(time.Hour) {
	}
	if d.Buckets() > 64 {
		t.Fatalf("10 keys left in %d buckets: table did not shrink", d.Buckets())
	}
	for i := n - 10; i < n; i++ {
		if v, ok := d.GetString(strconv.Itoa(i)); !ok || v != i {
			t.Fatalf("lost key %d after shrink", i)
		}
	}
}

// A resize costs O(1) per operation: no single Set moves the whole table.
func TestRehashIsIncremental(t *testing.T) {
	d := New[int]()
	i := 0
	for ; !d.IsRehashing() || d.Len() < 1000; i++ {
		d.Set(strconv.Itoa(i), i)
	}
	// Right after a resize starts, almost everything is still in ht[0].
	if d.used[0] < d.Len()/2 {
		t.Fatalf("resize moved %d of %d entries at once", d.used[1], d.Len())
	}
}

// scanAll runs a full SCAN, calling between(cursor) after each call.
func scanAll(d *Dict[int], between func()) map[string]int {
	seen := map[string]int{}
	var cursor uint64
	for {
		cursor = d.Scan(cursor, func(k string, _ int) { seen[k]++ })
		if cursor == 0 {
			return seen
		}
		between()
	}
}

func TestScanSeesEverything(t *testing.T) {
	d := New[int]()
	for i := range 1000 {
		d.Set(strconv.Itoa(i), i)
	}
	seen := scanAll(d, func() {})
	if len(seen) != 1000 {
		t.Fatalf("scan returned %d of 1000 keys", len(seen))
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("key %s returned %d times without a resize", k, n)
		}
	}
	if New[int]().Scan(0, func(string, int) {}) != 0 {
		t.Fatal("scan of an empty dict must end at once")
	}
}

// The SCAN guarantee: keys present for the whole iteration are returned,
// while other keys are added and removed, and the table grows and shrinks
// (with rehashing in progress) between calls.
func TestScanDuringResize(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for round := range 50 {
		d := New[int]()
		stable := map[string]bool{}
		for i := range 300 {
			k := "s" + strconv.Itoa(i)
			d.Set(k, i)
			stable[k] = true
		}
		next := 0
		grow := round%2 == 0
		seen := scanAll(d, func() {
			for range 50 {
				if grow {
					d.Set("t"+strconv.Itoa(next), 0)
					next++
				} else if next > 0 {
					next--
					d.DeleteString("t" + strconv.Itoa(next))
				}
			}
			if r.IntN(8) == 0 {
				grow = !grow
			}
		})
		for k := range stable {
			if seen[k] == 0 {
				t.Fatalf("round %d: scan missed %s", round, k)
			}
		}
	}
}

// After deleting most keys in a pattern unrelated to their position, the
// survivors must keep their share in samples (no positional bias).
func TestSampleIsUniform(t *testing.T) {
	d := New[bool]()
	const n = 100_000
	for i := range n {
		d.Set(strconv.Itoa(i), i%100 == 0) // 1% marked
	}
	for i := range n { // delete 90% of the unmarked ones
		if i%100 != 0 && i%10 != 0 {
			d.DeleteString(strconv.Itoa(i))
		}
	}
	// Left: 1000 marked, 9000 unmarked → marked share 10%.
	marked, total := 0, 0
	for range 20_000 {
		for _, k := range d.Sample(nil, 20) {
			if v, _ := d.GetString(k); v {
				marked++
			}
			total++
		}
	}
	share := float64(marked) / float64(total)
	if math.Abs(share-0.10) > 0.01 {
		t.Fatalf("marked keys are %.3f of samples, want 0.10", share)
	}
	if s := d.Sample(nil, 1<<20); len(s) != d.Len() {
		t.Fatalf("sample larger than the dict = %d keys", len(s))
	}
}

func TestRandom(t *testing.T) {
	d := New[int]()
	if _, _, ok := d.Random(); ok {
		t.Fatal("random on empty dict")
	}
	counts := map[string]int{}
	for i := range 10 {
		d.Set(strconv.Itoa(i), i)
	}
	for d.IsRehashing() {
		d.rehash(1)
	}
	// Like Redis' dictGetRandomKey, Random picks a non-empty bucket, then a
	// key in its chain: a key sharing its bucket with n-1 others has
	// probability 1/(buckets × n). The hash seed changes on every run, so
	// the expectation is taken from the table as it is laid out now.
	want := map[string]float64{}
	buckets := 0
	for _, head := range d.ht[0] {
		if head == nil {
			continue
		}
		buckets++
		n := 0
		for e := head; e != nil; e = e.next {
			n++
		}
		for e := head; e != nil; e = e.next {
			want[e.key] = 1 / float64(n)
		}
	}
	const draws = 100_000
	for range draws {
		k, v, _ := d.Random()
		if strconv.Itoa(v) != k {
			t.Fatalf("random %q → %d", k, v)
		}
		counts[k]++
	}
	if len(counts) != 10 {
		t.Fatalf("only %d of 10 keys ever picked", len(counts))
	}
	for k, c := range counts {
		// A key is expected at least ~3300 times (a chain of 5 or 6 keys
		// next to single keys), so ±20% is more than 10 standard deviations.
		exp := draws * want[k] / float64(buckets)
		if math.Abs(float64(c)-exp) > exp/5 {
			t.Fatalf("key %s picked %d times of %d, want ~%.0f", k, c, draws, exp)
		}
	}
}

// Lookups from inside ForEach must not move entries under the walk.
func TestForEachPausesRehash(t *testing.T) {
	d := New[int]()
	for i := 0; !d.IsRehashing() || d.Len() < 500; i++ {
		d.Set(strconv.Itoa(i), i)
	}
	n := 0
	d.ForEach(func(k string, _ int) bool {
		d.GetString(k) // would rehash a step if not paused
		n++
		return true
	})
	if n != d.Len() {
		t.Fatalf("ForEach saw %d of %d", n, d.Len())
	}
}
