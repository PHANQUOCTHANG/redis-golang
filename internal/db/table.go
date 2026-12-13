package db

// Table is the hash table behind a database: key → value. The keyspace
// only talks to this interface, so the Go map used now can be replaced by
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
	// Random returns a random entry, ok=false if the table is empty.
	Random() (key string, v V, ok bool)
	// Sample appends up to n random keys to dst. Keys may be adjacent in
	// the table, as with Redis' sampling; callers may delete them afterwards.
	Sample(dst []string, n int) []string
	// ForEach calls fn for every entry until fn returns false. fn must not
	// modify the table.
	ForEach(fn func(key string, v V) bool)
	Clear()
}

// mapTable is a Table backed by a Go map.
type mapTable[V any] struct {
	m map[string]V
}

func newMapTable[V any]() *mapTable[V] {
	return &mapTable[V]{m: make(map[string]V)}
}

func (t *mapTable[V]) Get(key []byte) (V, bool) {
	v, ok := t.m[string(key)]
	return v, ok
}

func (t *mapTable[V]) Set(key string, v V) { t.m[key] = v }

func (t *mapTable[V]) Delete(key []byte) bool {
	if _, ok := t.m[string(key)]; !ok {
		return false
	}
	delete(t.m, string(key))
	return true
}

func (t *mapTable[V]) Len() int { return len(t.m) }

// Random relies on Go starting each map iteration at a random position.
// The distribution is not uniform; the custom dict will fix that.
func (t *mapTable[V]) Random() (string, V, bool) {
	for k, v := range t.m {
		return k, v, true
	}
	var zero V
	return "", zero, false
}

func (t *mapTable[V]) Sample(dst []string, n int) []string {
	if n <= 0 {
		return dst
	}
	for k := range t.m {
		dst = append(dst, k)
		if n--; n == 0 {
			break
		}
	}
	return dst
}

func (t *mapTable[V]) ForEach(fn func(string, V) bool) {
	for k, v := range t.m {
		if !fn(k, v) {
			return
		}
	}
}

func (t *mapTable[V]) Clear() { t.m = make(map[string]V) }
