package db

import "math"

// Eviction, after Redis' evict.c.
//
// When the dataset is over maxmemory, keys are deleted until it fits,
// chosen by the policy. Redis does not keep the keys sorted by last access
// (a linked list would cost two pointers per key and work on every read).
// It approximates instead:
//
//  1. sample maxmemory-samples keys from every database (all keys, or only
//     those with a TTL for volatile-* policies);
//  2. give each a score: idle time (LRU), 255 minus the access counter
//     (LFU), or how soon it expires (TTL);
//  3. keep the best candidates seen so far in a small pool sorted by score,
//     which survives between evictions, so every round refines it;
//  4. evict the best candidate of the pool that still exists.
//
// With 5 samples the result is close to true LRU; 10 is nearly exact.
// Random policies skip all this and delete any key.

// evictionPoolSize is the pool's capacity (Redis' EVPOOL_SIZE).
const evictionPoolSize = 16

type evictionCandidate struct {
	score uint64 // higher: evict first
	db    int
	key   string
}

// evictionPool holds candidates sorted by ascending score: the best one is
// at the end.
type evictionPool struct {
	entries []evictionCandidate
}

// insert adds a candidate if it is better than the worst one of a full
// pool. A key already in the pool gets its new score.
func (p *evictionPool) insert(c evictionCandidate) {
	for i, e := range p.entries {
		if e.db == c.db && e.key == c.key {
			p.entries = append(p.entries[:i], p.entries[i+1:]...)
			break
		}
	}
	i := 0
	for i < len(p.entries) && p.entries[i].score < c.score {
		i++
	}
	if len(p.entries) == evictionPoolSize {
		if i == 0 {
			return // worse than everything in a full pool
		}
		// Drop the worst entry to make room.
		copy(p.entries, p.entries[1:i])
		p.entries[i-1] = c
		return
	}
	p.entries = append(p.entries, evictionCandidate{})
	copy(p.entries[i+1:], p.entries[i:])
	p.entries[i] = c
}

// pop removes and returns the best candidate.
func (p *evictionPool) pop() (evictionCandidate, bool) {
	if len(p.entries) == 0 {
		return evictionCandidate{}, false
	}
	c := p.entries[len(p.entries)-1]
	p.entries = p.entries[:len(p.entries)-1]
	return c, true
}

// score ranks a key for eviction under the policy: higher goes first.
func (ks *Keyspace) score(policy Policy, o *Object, expire int64, now int64) uint64 {
	switch {
	case policy == VolatileTTL:
		return math.MaxUint64 - uint64(expire) // nearest expire time first
	case policy.LFU():
		return 255 - uint64(ks.lfuDecayed(o, now))
	default:
		return uint64(IdleTime(o, now))
	}
}

// populate samples keys of d into the pool.
func (ks *Keyspace) populate(d *DB, policy Policy, samples int, now int64) {
	from := d.dict.Sample
	if policy.Volatile() {
		from = d.expires.Sample
	}
	ks.sampleBuf = from(ks.sampleBuf[:0], samples)
	for _, k := range ks.sampleBuf {
		o, ok := d.dict.GetString(k)
		if !ok {
			continue
		}
		expire, _ := d.expires.GetString(k)
		ks.pool.insert(evictionCandidate{score: ks.score(policy, o, expire, now), db: d.ID, key: k})
	}
}

// EvictOne deletes one key chosen by the policy and reports it. ok is
// false when no key can be evicted (noeviction, or no candidate: a
// volatile policy with no key having a TTL).
func (ks *Keyspace) EvictOne(policy Policy, samples int, now int64) (db int, key string, ok bool) {
	switch policy {
	case NoEviction:
		return 0, "", false
	case AllKeysRandom, VolatileRandom:
		// Visit the databases in turn so every one gives up keys.
		for range ks.dbs {
			d := ks.dbs[ks.randomCursor]
			ks.randomCursor = (ks.randomCursor + 1) % len(ks.dbs)
			var k string
			var found bool
			if policy == VolatileRandom {
				k, _, found = d.expires.Random()
			} else {
				k, _, found = d.dict.Random()
			}
			if found {
				d.evict(k)
				return d.ID, k, true
			}
		}
		return 0, "", false
	}
	for {
		for _, d := range ks.dbs {
			if policy.Volatile() && d.expires.Len() > 0 || !policy.Volatile() && d.dict.Len() > 0 {
				ks.populate(d, policy, samples, now)
			}
		}
		if len(ks.pool.entries) == 0 {
			return 0, "", false
		}
		// The best candidate that still exists: a pooled key may have been
		// deleted (or lost its TTL) since it was sampled.
		for {
			c, more := ks.pool.pop()
			if !more {
				break // all stale: sample again
			}
			d := ks.dbs[c.db]
			if _, live := d.dict.GetString(c.key); !live {
				continue
			}
			if _, ttl := d.expires.GetString(c.key); policy.Volatile() && !ttl {
				continue
			}
			d.evict(c.key)
			return c.db, c.key, true
		}
	}
}

// evict deletes key to free memory. Like an expiration, it is reported to
// the hooks (Evicted: the executor propagates a DEL; Modified: WATCH).
// It is not counted in Dirty, as in Redis.
func (d *DB) evict(key string) {
	k := []byte(key)
	d.remove(k)
	d.stats.EvictedKeys++
	if d.ks.hooks.Evicted != nil {
		d.ks.hooks.Evicted(d.ID, k)
	}
	d.signal(k)
}

// ClearEvictionPool forgets the pooled candidates (after the policy
// changed: their scores mean something else).
func (ks *Keyspace) ClearEvictionPool() { ks.pool.entries = ks.pool.entries[:0] }
