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
	EvictedKeys    int64
}

// DB is one numbered database.
type DB struct {
	ID      int
	dict    Table[*Object]
	expires Table[int64] // key → absolute expire time, unix ms
	ks      *Keyspace
	// used is the estimated memory of the keys, values and expire times
	// (see memory.go).
	used  int64
	stats *Stats
}

func newDB(id int, ks *Keyspace) *DB {
	return &DB{
		ID:      id,
		dict:    newTable[*Object](),
		expires: newTable[int64](),
		ks:      ks,
		stats:   &ks.Stats,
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
	d.ks.accessed(o, now)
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
		d.ks.accessed(o, now)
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
// reports whether the key is gone. A key expires once now is past its
// expire time. On a replica the key only looks deleted.
//
// The deletion is reported to the expire hook, which propagates it as a
// DEL: a replayed AOF or a replica must not depend on its own clock.
// While the dataset is loading nothing expires (see Keyspace.Loading).
func (d *DB) expireIfNeeded(key []byte, now int64) bool {
	if d.ks.Loading || d.ks.Applying {
		return false
	}
	when, ok := d.expires.Get(key)
	if !ok || now <= when {
		return false
	}
	if d.ks.Replica {
		return true // hidden from readers; the master's DEL removes it
	}
	d.remove(key)
	d.stats.ExpiredKeys++
	if d.ks.hooks.Expired != nil {
		d.ks.hooks.Expired(d.ID, key)
	}
	return true
}

// Stored reports whether key is in the table, expired or not. It never
// deletes anything.
func (d *DB) Stored(key []byte) bool {
	_, ok := d.dict.Get(key)
	return ok
}

// IsExpired reports whether key has an expire time in the past, without
// deleting it.
func (d *DB) IsExpired(key []byte, now int64) bool {
	if d.ks.Loading || d.ks.Applying {
		return false
	}
	when, ok := d.expires.Get(key)
	return ok && now > when
}

// SetKey stores o at key, replacing any value. Like Redis' SET, it removes
// the key's TTL unless keepTTL is set. A logically expired key is first
// deleted, so KEEPTTL never revives an old expire time.
func (d *DB) SetKey(key []byte, o *Object, keepTTL bool, now int64) {
	d.expireIfNeeded(key, now)
	if old, ok := d.dict.Get(key); ok && d.ks.LFU && old != o {
		o.LRU = old.LRU // an overwrite keeps the access counter, as in Redis
	} else {
		d.ks.created(o, now)
	}
	d.store(string(key), o)
	if !keepTTL {
		d.dropTTL(key)
	}
	d.ks.Dirty++
	d.signal(key)
}

// store puts o at key, replacing any value, and counts its memory.
func (d *DB) store(key string, o *Object) {
	if old, ok := d.dict.GetString(key); ok {
		d.used -= old.mem
	} else {
		d.used += keyOverhead(key)
	}
	// o may still be stored under another key (RENAME stores it at the new
	// key before deleting the old one): it is counted again here and
	// uncounted when the old key goes.
	o.mem = 0
	d.account(o)
	d.dict.Set(key, o)
}

// remove deletes key and its expire time, and uncounts their memory. It
// reports whether the key was there.
func (d *DB) remove(key []byte) bool {
	o, ok := d.dict.Get(key)
	if !ok {
		return false
	}
	d.used -= o.mem + keyOverhead(string(key))
	d.dict.Delete(key)
	d.dropTTL(key)
	return true
}

// dropTTL deletes the expire time of key, if any.
func (d *DB) dropTTL(key []byte) bool {
	if !d.expires.Delete(key) {
		return false
	}
	d.used -= ttlOverhead(string(key))
	return true
}

// Delete removes key and reports whether a live key was removed. An
// expired key counts as already gone.
func (d *DB) Delete(key []byte, now int64) bool {
	if d.expireIfNeeded(key, now) {
		return false
	}
	if !d.remove(key) {
		return false
	}
	d.ks.Dirty++
	d.signal(key)
	return true
}

// SetExpire sets the absolute expire time (unix ms) of an existing key.
func (d *DB) SetExpire(key []byte, when int64) {
	if d.expires.Set(string(key), when) {
		d.used += ttlOverhead(string(key))
	}
	d.ks.Dirty++
	d.signal(key)
}

// Expire returns the expire time of key, ok=false if it has none.
func (d *DB) Expire(key []byte) (int64, bool) {
	return d.expires.Get(key)
}

// Persist removes the TTL of key and reports whether it had one.
func (d *DB) Persist(key []byte) bool {
	if !d.dropTTL(key) {
		return false
	}
	d.ks.Dirty++
	d.signal(key)
	return true
}

// Touch reports that the value at key changed, like Redis'
// signalModifiedKey: its memory is counted again, and WATCH and blocked
// clients are told through the Modified hook. Key-level changes (SetKey,
// Delete, SetExpire, Persist) do this themselves; commands that change a
// value in place call it through command.Ctx.Changed.
func (d *DB) Touch(key []byte) {
	if o, ok := d.dict.Get(key); ok {
		d.account(o)
	}
	d.signal(key)
}

// signal tells the Modified hook that key changed.
func (d *DB) signal(key []byte) {
	if d.ks.hooks.Modified != nil {
		d.ks.hooks.Modified(d.ID, key)
	}
}

// Len is the number of keys, including expired ones not yet deleted (as
// DBSIZE reports in Redis).
func (d *DB) Len() int { return d.dict.Len() }

// ExpiresLen is the number of keys with a TTL.
func (d *DB) ExpiresLen() int { return d.expires.Len() }

// Flush removes every key and returns how many there were.
func (d *DB) Flush() int {
	if d.ks.hooks.Flushing != nil {
		d.ks.hooks.Flushing(d)
	}
	n := d.dict.Len()
	d.dict.Clear()
	d.expires.Clear()
	d.used = 0
	d.ks.Dirty += int64(n)
	return n
}

// replicaRandomTries: a replica does not delete the expired keys it meets,
// so if every key is expired RandomKey would never end. After this many it
// returns an expired one, as Redis does.
const replicaRandomTries = 100

// RandomKey returns a random live key. Expired keys met on the way are deleted.
func (d *DB) RandomKey(now int64) (string, bool) {
	for try := 0; ; try++ {
		k, _, ok := d.dict.Random()
		if !ok {
			return "", false
		}
		if d.ks.Replica && try == replicaRandomTries {
			return k, true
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

// Scan calls fn for the keys in the bucket(s) at cursor and returns the
// next cursor, 0 when the walk is over (see dict.Dict.Scan). Expired keys
// are included; fn must not modify the database, so the caller checks
// expiration (which may delete) after Scan returns.
func (d *DB) Scan(cursor uint64, fn func(key string, o *Object)) uint64 {
	return d.dict.Scan(cursor, fn)
}

// Keyspace holds the numbered databases and their shared counters.
type Keyspace struct {
	dbs   []*DB
	Stats Stats

	// Dirty counts the changes made to the dataset, like Redis'
	// server.dirty. Key-level changes (SetKey, Delete, SetExpire, Persist,
	// Flush) count themselves; a command that modifies a value in place
	// (LPUSH on an existing list ...) adds its own count. The executor
	// propagates a write command only if it moved Dirty, and save points
	// compare it with its value at the last save.
	Dirty int64

	// Loading is set while the dataset is read from disk. Keys do not
	// expire meanwhile, as in Redis: a command later in the AOF may still
	// use a key whose time has passed since it was written, and the master
	// that wrote the file decided when keys expired (the DEL is in the file).
	Loading bool

	// Replica is set while this server replicates a master. Only the
	// master decides when a key expires or is evicted: here an expired key
	// is hidden from readers but stays until the master's DEL arrives, so
	// the two datasets never differ because of their clocks.
	Replica bool

	// Applying is set while a command of the master's stream runs. The
	// master found the key alive, so it is alive here too, whatever this
	// server's clock says.
	Applying bool

	// LFU is set when the maxmemory policy is an LFU one: accesses then
	// update a frequency counter instead of the last access time.
	// LFULogFactor and LFUDecayTime tune the counter (see lru.go).
	LFU          bool
	LFULogFactor int
	LFUDecayTime int

	hooks Hooks

	expireCursor int      // database where the next active expire cycle starts
	sampleBuf    []string // reused by the active expire cycle and eviction
	pool         evictionPool
	randomCursor int // database where random eviction looks first
}

// ExpiresKeys reports whether this server decides expiration itself: not
// while loading, nor on a replica.
func (ks *Keyspace) ExpiresKeys() bool { return !ks.Loading && !ks.Replica }

// NewKeyspace returns n empty databases (Redis' default is 16).
func NewKeyspace(n int) *Keyspace {
	ks := &Keyspace{dbs: make([]*DB, n), LFULogFactor: DefaultLFULogFactor, LFUDecayTime: DefaultLFUDecayTime}
	for i := range ks.dbs {
		ks.dbs[i] = newDB(i, ks)
	}
	return ks
}

// Hooks tell the executor about changes made inside the keyspace. Each
// one may be nil.
type Hooks struct {
	// Expired is called for every key deleted because its time passed
	// (lazy or active expiration). The executor propagates it as a DEL in
	// the key's database.
	Expired func(db int, key []byte)
	// Evicted is called for every key deleted to free memory (maxmemory).
	// The executor propagates it as a DEL, like an expired key.
	Evicted func(db int, key []byte)
	// Modified is called after a key's value changed (see DB.Touch).
	Modified func(db int, key []byte)
	// Flushing is called before every key of d is removed (FLUSHDB,
	// FLUSHALL), while they can still be looked up.
	Flushing func(d *DB)
}

// SetHooks installs the hooks.
func (ks *Keyspace) SetHooks(h Hooks) { ks.hooks = h }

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
