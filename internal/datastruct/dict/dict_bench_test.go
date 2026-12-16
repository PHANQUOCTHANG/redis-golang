package dict

import (
	"strconv"
	"testing"
)

// Compare with a Go map. Run: go test ./internal/datastruct/dict -bench . -benchmem

func benchKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "key:" + strconv.Itoa(i)
	}
	return keys
}

const benchN = 1 << 20

func BenchmarkDictSet(b *testing.B) {
	keys := benchKeys(benchN)
	b.ResetTimer()
	for i := 0; i < b.N; {
		d := New[int]()
		for j := 0; j < benchN && i < b.N; j, i = j+1, i+1 {
			d.Set(keys[j], j)
		}
	}
}

func BenchmarkMapSet(b *testing.B) {
	keys := benchKeys(benchN)
	b.ResetTimer()
	for i := 0; i < b.N; {
		m := map[string]int{}
		for j := 0; j < benchN && i < b.N; j, i = j+1, i+1 {
			m[keys[j]] = j
		}
	}
}

func BenchmarkDictGet(b *testing.B) {
	keys := benchKeys(benchN)
	bkeys := make([][]byte, len(keys))
	d := New[int]()
	for i, k := range keys {
		d.Set(k, i)
		bkeys[i] = []byte(k)
	}
	for d.IsRehashing() {
		d.rehash(1000)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Get(bkeys[i&(benchN-1)])
	}
}

func BenchmarkMapGet(b *testing.B) {
	keys := benchKeys(benchN)
	bkeys := make([][]byte, len(keys))
	m := map[string]int{}
	for i, k := range keys {
		m[k] = i
		bkeys[i] = []byte(k)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = m[string(bkeys[i&(benchN-1)])]
	}
}
