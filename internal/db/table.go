package db

import (
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/dict"
)

// Table is the hash table behind a database: key → value. The keyspace
// only talks to this interface; the implementation is the custom dict
// (incremental rehashing, reverse-binary SCAN cursor), which replaced the
// map-based table of phase 1 without any change to the commands.
//
// Lookups take []byte so that a key read from the network is not converted
// to a string (an allocation) just to be looked up; inserts take a string,
// which the table keeps.
type Table[V any] interface {
	Get(key []byte) (V, bool)
	GetString(key string) (V, bool)
	// Set stores v at key and reports whether key is new.
	Set(key string, v V) bool
	Delete(key []byte) bool
	Len() int
	// Buckets is the number of bucket slots allocated (memory estimates).
	Buckets() int
	// Random returns a random entry, ok=false if the table is empty.
	Random() (key string, v V, ok bool)
	// Sample appends up to n randomly picked keys to dst. Callers may
	// delete them afterwards.
	Sample(dst []string, n int) []string
	// ForEach calls fn for every entry until fn returns false. fn must not
	// modify the table.
	ForEach(fn func(key string, v V) bool)
	// Scan calls fn for the entries at cursor and returns the next cursor
	// (0 = done); see dict.Dict.Scan for the guarantee.
	Scan(cursor uint64, fn func(key string, v V)) uint64
	// RehashFor advances a resize in progress for at most budget and
	// reports whether one is still in progress.
	RehashFor(budget time.Duration) bool
	Clear()
}

var _ Table[int] = (*dict.Dict[int])(nil)

func newTable[V any]() Table[V] { return dict.New[V]() }
