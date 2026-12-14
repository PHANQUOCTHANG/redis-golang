package db

import "math/rand/v2"

// Table is the hash table behind a database: key → value. The keyspace
// only talks to this interface, so the table used now can be replaced by
// the custom incremental-rehash dict (phase 2) without touching commands.
//
// Lookups take []byte so that a key read from the network is not converted
// to a string (an allocation) just to be looked up; inserts take a string,
// which the table keeps.
type Table[V any] interface {
	Get(key []byte) (V, bool)
	Set(key string, v V)
	Delete(key []byte) bool
	Len() int
	// Random returns a uniformly random entry, ok=false if the table is empty.
	Random() (key string, v V, ok bool)
	// Sample appends up to n keys taken from a random position to dst.
	// Callers may delete them afterwards.
	Sample(dst []string, n int) []string
	// ForEach calls fn for every entry until fn returns false. fn must not
	// modify the table.
	ForEach(fn func(key string, v V) bool)
	Clear()
}

// denseTable is a Table made of a Go map from key to position and a dense
// slice of entries. Deleting moves the last entry into the hole.
//
// Why not a plain map: random sampling. A Go map can only be sampled by
// starting an iteration, which begins at a random slot and runs to the next
// occupied one. Once active expiration has emptied regions of the map, the
// keys that survive there (those without an expired TTL) sit after long
// empty runs and are picked far more often than others. Samples then
// report few expired keys while most are, and the expire cycle stops too
// early. A dense slice has no empty runs: every entry is equally likely.
type denseTable[V any] struct {
	index   map[string]int
	entries []entry[V]
}

type entry[V any] struct {
	key string
	v   V
}

func newDenseTable[V any]() *denseTable[V] {
	return &denseTable[V]{index: make(map[string]int)}
}

func (t *denseTable[V]) Get(key []byte) (V, bool) {
	i, ok := t.index[string(key)]
	if !ok {
		var zero V
		return zero, false
	}
	return t.entries[i].v, true
}

func (t *denseTable[V]) Set(key string, v V) {
	if i, ok := t.index[key]; ok {
		t.entries[i].v = v
		return
	}
	t.index[key] = len(t.entries)
	t.entries = append(t.entries, entry[V]{key: key, v: v})
}

func (t *denseTable[V]) Delete(key []byte) bool {
	i, ok := t.index[string(key)]
	if !ok {
		return false
	}
	delete(t.index, string(key))
	last := len(t.entries) - 1
	if i != last {
		t.entries[i] = t.entries[last]
		t.index[t.entries[i].key] = i
	}
	var zero entry[V]
	t.entries[last] = zero // drop references for the GC
	t.entries = t.entries[:last]
	return true
}

func (t *denseTable[V]) Len() int { return len(t.entries) }

func (t *denseTable[V]) Random() (string, V, bool) {
	if len(t.entries) == 0 {
		var zero V
		return "", zero, false
	}
	e := t.entries[rand.IntN(len(t.entries))]
	return e.key, e.v, true
}

func (t *denseTable[V]) Sample(dst []string, n int) []string {
	size := len(t.entries)
	n = min(n, size)
	if n <= 0 {
		return dst
	}
	start := rand.IntN(size)
	for i := range n {
		dst = append(dst, t.entries[(start+i)%size].key)
	}
	return dst
}

func (t *denseTable[V]) ForEach(fn func(string, V) bool) {
	for _, e := range t.entries {
		if !fn(e.key, e.v) {
			return
		}
	}
}

func (t *denseTable[V]) Clear() {
	t.index = make(map[string]int)
	t.entries = nil
}
