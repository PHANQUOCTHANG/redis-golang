// Package dict is a hash table with incremental rehashing and a stateless
// scan cursor, after Redis' dict.c.
//
// Why not a Go map:
//
//   - Resizing. A Go map grows in steps the program does not control. Here
//     a resize allocates the new bucket array and then moves the old
//     buckets one at a time: every lookup, insert and delete moves one
//     bucket, and the server cron moves more while it is idle. No single
//     command pays for copying millions of keys.
//   - SCAN. Go gives no stable iteration order, so a cursor cannot say
//     "where we stopped". With 2ⁿ buckets, the reverse-binary cursor of
//     Scan returns every key that exists for the whole iteration, even
//     when the table grows or shrinks between two calls.
//   - Random keys. A random bucket, then a random entry in its chain: no
//     bias from runs of empty slots, which is what made sampling a Go map
//     unusable for active expiration. (Entries in longer chains are picked
//     a little less often, as in Redis; chains are short, and the bias does
//     not depend on the key or on what was deleted.)
//
// Layout: two bucket arrays ht[0] and ht[1], each a power of two in
// length, buckets chained by a singly linked list. Outside a resize only
// ht[0] is used. During one, buckets of ht[0] below rehashIdx are already
// empty (moved to ht[1]); lookups check both tables and inserts go to
// ht[1]. When ht[0] is empty, ht[1] becomes ht[0].
//
// A Dict is not safe for concurrent use; the executor owns it. Like a nil
// map, a nil *Dict reads as empty (Len, Get, ForEach, Scan).
package dict

import (
	"hash/maphash"
	"math/bits"
	"math/rand/v2"
	"time"
	"unsafe"
)

const (
	initSize = 4
	// minFill: shrink once fewer than 1 in minFill buckets is used
	// (Redis' HASHTABLE_MIN_FILL). Growing happens at one key per bucket.
	minFill = 8
	// emptyVisitsPerStep caps the empty buckets one rehash step may skip,
	// so a step stays O(1) even in a sparse table.
	emptyVisitsPerStep = 10
)

// seed is per process: an attacker cannot pick keys that all fall in one
// bucket (hash flooding) without knowing it.
var seed = maphash.MakeSeed()

// Dict maps string keys to values of type V. The zero value is not
// usable; call New.
type Dict[V any] struct {
	ht        [2][]*entry[V]
	used      [2]int
	rehashIdx int // next bucket of ht[0] to move; -1 when not rehashing
	// pauseRehash > 0 while ForEach or Scan run: moving entries under a
	// walk would make it miss or repeat some (Redis' safe iterator).
	pauseRehash int
}

type entry[V any] struct {
	key  string
	val  V
	hash uint64 // kept so that rehashing does not hash the key again
	next *entry[V]
}

// New returns an empty dict. The first insert allocates the buckets.
func New[V any]() *Dict[V] { return &Dict[V]{rehashIdx: -1} }

func hashString(s string) uint64 { return maphash.String(seed, s) }

// unsafeString views b as a string without copying, for lookups only: the
// result must not outlive the call or be stored in the table.
func unsafeString(b []byte) string { return unsafe.String(unsafe.SliceData(b), len(b)) }

// Len is the number of entries.
func (d *Dict[V]) Len() int {
	if d == nil {
		return 0
	}
	return d.used[0] + d.used[1]
}

// Buckets is the number of buckets in both tables (for tests and INFO).
func (d *Dict[V]) Buckets() int { return len(d.ht[0]) + len(d.ht[1]) }

// IsRehashing reports whether a resize is in progress.
func (d *Dict[V]) IsRehashing() bool { return d.rehashIdx != -1 }

// Get returns the value at key.
func (d *Dict[V]) Get(key []byte) (V, bool) { return d.GetString(unsafeString(key)) }

// GetString is Get for a string key.
func (d *Dict[V]) GetString(key string) (V, bool) {
	if d.Len() == 0 {
		var zero V
		return zero, false
	}
	d.rehashStep()
	if e := d.find(key, hashString(key)); e != nil {
		return e.val, true
	}
	var zero V
	return zero, false
}

func (d *Dict[V]) find(key string, h uint64) *entry[V] {
	if d.Len() == 0 {
		return nil
	}
	for t := 0; t <= 1; t++ {
		tbl := d.ht[t]
		for e := tbl[h&uint64(len(tbl)-1)]; e != nil; e = e.next {
			if e.hash == h && e.key == key {
				return e
			}
		}
		if !d.IsRehashing() {
			break
		}
	}
	return nil
}

// Set stores v at key and reports whether key is new.
func (d *Dict[V]) Set(key string, v V) bool {
	d.rehashStep()
	h := hashString(key)
	if e := d.find(key, h); e != nil {
		e.val = v
		return false
	}
	d.expandIfNeeded()
	t := 0
	if d.IsRehashing() {
		t = 1 // ht[0] only drains during a resize
	}
	tbl := d.ht[t]
	i := h & uint64(len(tbl)-1)
	tbl[i] = &entry[V]{key: key, val: v, hash: h, next: tbl[i]}
	d.used[t]++
	return true
}

// Delete removes key and reports whether it was there.
func (d *Dict[V]) Delete(key []byte) bool { return d.DeleteString(unsafeString(key)) }

// DeleteString is Delete for a string key.
func (d *Dict[V]) DeleteString(key string) bool {
	if d.Len() == 0 {
		return false
	}
	d.rehashStep()
	h := hashString(key)
	for t := 0; t <= 1; t++ {
		tbl := d.ht[t]
		i := h & uint64(len(tbl)-1)
		var prev *entry[V]
		for e := tbl[i]; e != nil; prev, e = e, e.next {
			if e.hash != h || e.key != key {
				continue
			}
			if prev == nil {
				tbl[i] = e.next
			} else {
				prev.next = e.next
			}
			e.next = nil
			d.used[t]--
			d.shrinkIfNeeded()
			return true
		}
		if !d.IsRehashing() {
			break
		}
	}
	return false
}

// Clear removes every entry and releases the buckets.
func (d *Dict[V]) Clear() { *d = Dict[V]{rehashIdx: -1} }

// --- resizing ---

func (d *Dict[V]) expandIfNeeded() {
	if d.IsRehashing() {
		return
	}
	if len(d.ht[0]) == 0 {
		d.ht[0] = make([]*entry[V], initSize)
		return
	}
	if d.used[0] >= len(d.ht[0]) {
		d.resize(d.used[0] + 1)
	}
}

func (d *Dict[V]) shrinkIfNeeded() {
	if d.IsRehashing() {
		return
	}
	size := len(d.ht[0])
	if size > initSize && d.used[0]*minFill <= size {
		d.resize(d.used[0])
	}
}

// resize starts moving every entry to a table of the smallest power of
// two ≥ n (at least initSize). The move itself is incremental.
func (d *Dict[V]) resize(n int) {
	size := initSize
	for size < n {
		size <<= 1
	}
	if size == len(d.ht[0]) {
		return
	}
	d.ht[1] = make([]*entry[V], size)
	d.rehashIdx = 0
}

// rehashStep moves one bucket, unless a walk is in progress.
func (d *Dict[V]) rehashStep() {
	if d.IsRehashing() && d.pauseRehash == 0 {
		d.rehash(1)
	}
}

// rehash moves up to n non-empty buckets from ht[0] to ht[1] and reports
// whether a resize is still in progress.
func (d *Dict[V]) rehash(n int) bool {
	if !d.IsRehashing() {
		return false
	}
	emptyVisits := n * emptyVisitsPerStep
	from, to := d.ht[0], d.ht[1]
	mask := uint64(len(to) - 1)
	for ; n > 0 && d.used[0] > 0; n-- {
		for from[d.rehashIdx] == nil {
			d.rehashIdx++
			if emptyVisits--; emptyVisits == 0 {
				return true
			}
		}
		for e := from[d.rehashIdx]; e != nil; {
			next := e.next
			i := e.hash & mask
			e.next = to[i]
			to[i] = e
			d.used[0]--
			d.used[1]++
			e = next
		}
		from[d.rehashIdx] = nil
		d.rehashIdx++
	}
	if d.used[0] > 0 {
		return true
	}
	d.ht[0], d.used[0] = d.ht[1], d.used[1]
	d.ht[1], d.used[1] = nil, 0
	d.rehashIdx = -1
	// Deletes during the resize could not start a shrink (one resize at a
	// time), so the new table may already be too sparse: check again, as
	// Redis' cron does with tryResizeHashTables.
	d.shrinkIfNeeded()
	return d.IsRehashing()
}

// RehashFor moves buckets in batches of 100 until the resize is over or
// budget is spent; the server cron calls it so that an idle server still
// finishes resizes. It reports whether a resize is still in progress.
func (d *Dict[V]) RehashFor(budget time.Duration) bool {
	if d.pauseRehash > 0 {
		return d.IsRehashing()
	}
	start := time.Now()
	for d.rehash(100) {
		if time.Since(start) >= budget {
			return true
		}
	}
	return false
}

// --- random access ---

// Random returns a random entry, ok=false if the dict is empty: a random
// non-empty bucket, then a random entry of its chain.
func (d *Dict[V]) Random() (key string, v V, ok bool) {
	e := d.randomEntry()
	if e == nil {
		return "", v, false
	}
	return e.key, e.val, true
}

func (d *Dict[V]) randomEntry() *entry[V] {
	if d.Len() == 0 {
		return nil
	}
	d.rehashStep()
	// Buckets of ht[0] below rehashIdx are empty during a resize: skip them.
	lo := 0
	if d.IsRehashing() {
		lo = d.rehashIdx
	}
	n0, total := len(d.ht[0]), len(d.ht[0])+len(d.ht[1])
	bucket := func(i int) *entry[V] {
		if i < n0 {
			return d.ht[0][i]
		}
		return d.ht[1][i-n0]
	}
	var head *entry[V]
	// The fill is kept above 1/minFill, so a few tries usually suffice;
	// in a table that is sparse for a while (during a shrink), fall back
	// to the next non-empty bucket after a random one.
	for try := 0; head == nil && try < 64; try++ {
		head = bucket(lo + rand.IntN(total-lo))
	}
	for i := lo + rand.IntN(total-lo); head == nil; i++ {
		if i == total {
			i = lo
		}
		head = bucket(i)
	}
	n := 0
	for e := head; e != nil; e = e.next {
		n++
	}
	e := head
	for k := rand.IntN(n); k > 0; k-- {
		e = e.next
	}
	return e
}

// Sample appends up to n keys, each picked at random, to dst. A key may
// appear twice. Callers may delete them afterwards.
//
// Each pick is independent, so there is no positional bias: after active
// expiration emptied some buckets, the keys left there are not sampled
// more often than others (a walk over consecutive slots would favor them).
func (d *Dict[V]) Sample(dst []string, n int) []string {
	n = min(n, d.Len())
	for range n {
		dst = append(dst, d.randomEntry().key)
	}
	return dst
}

// --- iteration ---

// ForEach calls fn for every entry until fn returns false. fn must not
// add or delete keys; it may look keys up (rehashing is paused).
func (d *Dict[V]) ForEach(fn func(key string, v V) bool) {
	if d.Len() == 0 {
		return
	}
	d.pauseRehash++
	defer func() { d.pauseRehash-- }()
	for t := 0; t <= 1; t++ {
		for _, head := range d.ht[t] {
			for e := head; e != nil; e = e.next {
				if !fn(e.key, e.val) {
					return
				}
			}
		}
	}
}

// Scan calls fn for the entries of the bucket(s) at cursor and returns the
// next cursor; 0 means the iteration is over. Start with cursor 0.
//
// Guarantee (Redis' dictScan): an entry present from the first to the
// last call is returned at least once, even if the table is resized in
// between; it may be returned more than once.
//
// How: the cursor counts with its bits reversed, i.e. it increments the
// highest bit of the bucket index first. A bucket i of a table with 2ⁿ
// buckets splits into buckets i and i+2ⁿ when the table doubles; those
// share their low n bits, and reverse counting visits all of a bucket's
// "descendants" before going on. So whatever the size when the next call
// comes, the buckets already visited stay a prefix of the order, and
// nothing in front of the cursor is skipped. During a resize the small
// table's bucket is visited together with all the large table's buckets
// that it expands to.
//
// fn must not modify the dict.
func (d *Dict[V]) Scan(cursor uint64, fn func(key string, v V)) uint64 {
	if d.Len() == 0 {
		return 0
	}
	d.pauseRehash++
	defer func() { d.pauseRehash-- }()
	emit := func(head *entry[V]) {
		for e := head; e != nil; e = e.next {
			fn(e.key, e.val)
		}
	}
	v := cursor
	if !d.IsRehashing() {
		m0 := uint64(len(d.ht[0]) - 1)
		emit(d.ht[0][v&m0])
		return nextCursor(v, m0)
	}
	small, large := d.ht[0], d.ht[1]
	if len(small) > len(large) {
		small, large = large, small
	}
	m0, m1 := uint64(len(small)-1), uint64(len(large)-1)
	emit(small[v&m0])
	for {
		emit(large[v&m1])
		v = nextCursor(v, m1)
		// Go on while the bits that only the large table has are not all
		// back to zero: those are the expansions of the small bucket.
		if v&(m0^m1) == 0 {
			return v
		}
	}
}

// nextCursor increments the masked bits of v in reverse order: set the
// unmasked high bits so that the carry passes through them, reverse,
// add one, reverse back.
func nextCursor(v, mask uint64) uint64 {
	v |= ^mask
	v = bits.Reverse64(v)
	v++
	return bits.Reverse64(v)
}
