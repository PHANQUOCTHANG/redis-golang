package db

import (
	"runtime"
	"strconv"
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/dict"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/quicklist"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/set"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/zset"
)

func TestAllocSize(t *testing.T) {
	for _, c := range []struct {
		n    int
		want int64
	}{{0, 0}, {1, 8}, {8, 8}, {9, 16}, {33, 48}, {1025, 1152}, {32768, 32768}, {32769, 40960}} {
		if got := allocSize(c.n); got != c.want {
			t.Errorf("allocSize(%d) = %d, want %d", c.n, got, c.want)
		}
	}
}

// heapInUse is the live heap after a full collection.
func heapInUse() int64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// The estimate must stay close to what the Go heap really holds for the
// dataset, for every type: it decides eviction. Measured: the heap growth
// while filling a keyspace, against UsedMemory.
func TestMemoryEstimateMatchesHeap(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates a few hundred MB")
	}
	const keys = 50000
	val := func(i, n int) []byte {
		b := make([]byte, n)
		copy(b, strconv.Itoa(i))
		return b
	}
	fills := []struct {
		name string
		make func(i int) *Object
	}{
		{"string-10", func(i int) *Object { return NewString(val(i, 10)) }},
		{"string-100", func(i int) *Object { return NewString(val(i, 100)) }},
		{"string-1000", func(i int) *Object { return NewString(val(i, 1000)) }},
		{"list-50", func(i int) *Object {
			l := quicklist.New()
			for j := range 50 {
				l.PushBack(val(j, 20))
			}
			return NewList(l)
		}},
		{"hash-20", func(i int) *Object {
			h := dict.New[[]byte]()
			for j := range 20 {
				h.Set("field:"+strconv.Itoa(j), val(j, 30))
			}
			return NewHash(h)
		}},
		{"set-20", func(i int) *Object {
			s := set.New(0)
			for j := range 20 {
				s.Add("member:" + strconv.Itoa(j))
			}
			return NewSet(s)
		}},
		{"zset-20", func(i int) *Object {
			z := zset.New()
			for j := range 20 {
				z.Insert("member:"+strconv.Itoa(j), float64(j))
			}
			return NewZSet(z)
		}},
	}
	for _, f := range fills {
		t.Run(f.name, func(t *testing.T) {
			n := keys
			if f.name != "string-10" && f.name != "string-100" {
				n = keys / 5
			}
			before := heapInUse()
			ks := NewKeyspace(1)
			d := ks.DB(0)
			for i := range n {
				k := []byte("key:" + strconv.Itoa(i))
				d.SetKey(k, f.make(i), false, 0)
				if i%2 == 0 {
					d.SetExpire(k, 1<<40)
				}
			}
			heap := heapInUse() - before
			est := ks.UsedMemory()
			runtime.KeepAlive(ks)
			ratio := float64(est) / float64(heap)
			t.Logf("%d keys: estimate %d B, heap %d B, ratio %.2f", n, est, heap, ratio)
			if ratio < 0.9 || ratio > 1.1 {
				t.Errorf("estimate is %.2fx the heap, want within 0.9x..1.1x", ratio)
			}
		})
	}
}

// The lookup tables give the same class as a search of sizeClasses.
func TestAllocSizeTables(t *testing.T) {
	for n := 1; n <= 40000; n++ {
		want := int64((n + 8191) / 8192 * 8192)
		for _, c := range sizeClasses {
			if c >= int64(n) {
				want = c
				break
			}
		}
		if got := allocSize(n); got != want {
			t.Fatalf("allocSize(%d) = %d, want %d", n, got, want)
		}
	}
}
