// Package db is the keyspace: numbered databases, each a table of keys plus
// a table of expiration times. It knows nothing about the network or the
// command syntax.
//
// Time is never read here: every function that may expire a key takes the
// command's logical time `now` (unix ms). The executor reads the clock once
// per command, so a key cannot be both alive and expired within one
// command, and tests can use a fake clock.
package db

import "time"

// Stats are keyspace counters reported by INFO.
type Stats struct {
	KeyspaceHits   int64
	KeyspaceMisses int64
	ExpiredKeys    int64
}

// DB is one numbered database.
type DB struct {
	ID      int
	dict    Table[*Object]
	expires Table[int64] // key → absolute expire time, unix ms
	stats   *Stats
}

func newDB(id int, stats *Stats) *DB {
	return &DB{
		ID:      id,
		dict:    newTable[*Object](),
		expires: newTable[int64](),
		stats:   stats,
	}
}

// LookupRead returns the live object at key, or nil. It counts a keyspace
// hit or miss and refreshes the object's access time.
func (d *DB) LookupRead(key []byte, now int64) *Object {
	o := d.lookup(key, now)
	if o == nil {
		d.stats.KeyspaceMisses++
		return nil
	}
	d.stats.KeyspaceHits++
	o.LRU = LRUClock(now)
	return o
}

// LookupReadNoTouch is LookupRead without refreshing the access time, for
// commands that only inspect a key (EXISTS, TYPE, TTL), as Redis'
// LOOKUP_NOTOUCH.
func (d *DB) LookupReadNoTouch(key []byte, now int64) *Object {
	o := d.lookup(key, now)
	if o == nil {
		d.stats.KeyspaceMisses++
	} else {
		d.stats.KeyspaceHits++
	}
	return o
}

// Peek returns the live object at key without counting a hit or miss and
// without refreshing its access time. Expired keys are still deleted.
func (d *DB) Peek(key []byte, now int64) *Object {
	return d.lookup(key, now)
}

// LookupWrite returns the live object at key, or nil, before modifying it.
// It does not count hits or misses.
func (d *DB) LookupWrite(key []byte, now int64) *Object {
	o := d.lookup(key, now)
	if o != nil {
		o.LRU = LRUClock(now)
	}
	return o
}

func (d *DB) lookup(key []byte, now int64) *Object {
	o, ok := d.dict.Get(key)
	if !ok || d.expireIfNeeded(key, now) {
		return nil
	}
	return o
}

// expireIfNeeded deletes key if its time has passed (lazy expiration) and
// reports whether it did. A key expires once now is past its expire time.
func (d *DB) expireIfNeeded(key []byte, now int64) bool {
	when, ok := d.expires.Get(key)
	if !ok || now <= when {
		return false
	}
	d.dict.Delete(key)
	d.expires.Delete(key)
	d.stats.ExpiredKeys++
	return true
}

// IsExpired reports whether key has an expire time in the past, without
// deleting it.
func (d *DB) IsExpired(key []byte, now int64) bool {
	when, ok := d.expires.Get(key)
	return ok && now > when
}

// SetKey stores o at key, replacing any value. Like Redis' SET, it removes
// the key's TTL unless keepTTL is set. A logically expired key is first
// deleted, so KEEPTTL never revives an old expire time.
func (d *DB) SetKey(key []byte, o *Object, keepTTL bool, now int64) {
	d.expireIfNeeded(key, now)
	o.LRU = LRUClock(now)
	d.dict.Set(string(key), o)
	if !keepTTL {
		d.expires.Delete(key)
	}
}

// Delete removes key and reports whether a live key was removed. An
// expired key counts as already gone.
func (d *DB) Delete(key []byte, now int64) bool {
	if d.expireIfNeeded(key, now) {
		return false
	}
	if !d.dict.Delete(key) {
		return false
	}
	d.expires.Delete(key)
	return true
}

// SetExpire sets the absolute expire time (unix ms) of an existing key.
func (d *DB) SetExpire(key []byte, when int64) {
	d.expires.Set(string(key), when)
}

// Expire returns the expire time of key, ok=false if it has none.
func (d *DB) Expire(key []byte) (int64, bool) {
	return d.expires.Get(key)
}

// Persist removes the TTL of key and reports whether it had one.
func (d *DB) Persist(key []byte) bool {
	return d.expires.Delete(key)
}

// Len is the number of keys, including expired ones not yet deleted (as
// DBSIZE reports in Redis).
func (d *DB) Len() int { return d.dict.Len() }

// ExpiresLen is the number of keys with a TTL.
func (d *DB) ExpiresLen() int { return d.expires.Len() }

// Flush removes every key and returns how many there were.
func (d *DB) Flush() int {
	n := d.dict.Len()
	d.dict.Clear()
	d.expires.Clear()
	return n
}

// RandomKey returns a random live key. Expired keys met on the way are deleted.
func (d *DB) RandomKey(now int64) (string, bool) {
	for {
		k, _, ok := d.dict.Random()
		if !ok {
			return "", false
		}
		if !d.expireIfNeeded([]byte(k), now) {
			return k, true
		}
	}
}

// ForEach calls fn for every key that is not expired, until fn returns false.
// fn must not modify the database.
func (d *DB) ForEach(now int64, fn func(key string, o *Object) bool) {
	d.dict.ForEach(func(k string, o *Object) bool {
		if when, ok := d.expires.Get([]byte(k)); ok && now > when {
			return true
		}
		return fn(k, o)
	})
}

// ScanKeys appends to dst the keys of the bucket(s) at cursor and returns
// the next cursor, 0 when the walk is over. Expired keys are included:
// the caller checks each key (and may delete it) after this returns.
func (d *DB) ScanKeys(cursor uint64, dst []string) ([]string, uint64) {
	next := d.dict.Scan(cursor, func(k string, _ *Object) { dst = append(dst, k) })
	return dst, next
}

// Keyspace holds the numbered databases and their shared counters.
type Keyspace struct {
	dbs   []*DB
	Stats Stats

	expireCursor int      // database where the next active expire cycle starts
	sampleBuf    []string // reused by the active expire cycle
}

// NewKeyspace returns n empty databases (Redis' default is 16).
func NewKeyspace(n int) *Keyspace {
	ks := &Keyspace{dbs: make([]*DB, n)}
	for i := range ks.dbs {
		ks.dbs[i] = newDB(i, &ks.Stats)
	}
	return ks
}

// DB returns database i; the caller checks the range with Count.
func (ks *Keyspace) DB(i int) *DB { return ks.dbs[i] }

// Count is the number of databases.
func (ks *Keyspace) Count() int { return len(ks.dbs) }

// Rehash advances resizes in progress in the databases' tables, spending
// at most about budget, like Redis' activerehashing in serverCron: a
// server with no traffic still finishes a resize and frees the old table.
func (ks *Keyspace) Rehash(budget time.Duration) {
	start := time.Now()
	for _, d := range ks.dbs {
		for _, more := range []func(time.Duration) bool{d.dict.RehashFor, d.expires.RehashFor} {
			left := budget - time.Since(start)
			if left <= 0 {
				return
			}
			more(left)
		}
	}
}

// FlushAll empties every database and returns the number of keys removed.
func (ks *Keyspace) FlushAll() int {
	n := 0
	for _, d := range ks.dbs {
		n += d.Flush()
	}
	return n
}
