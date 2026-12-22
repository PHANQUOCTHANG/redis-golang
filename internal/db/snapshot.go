package db

import (
	"slices"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/dict"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/quicklist"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/set"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/zset"
)

// Snapshots without fork().
//
// Redis forks: the child sees a frozen copy of memory (copy-on-write) and
// writes it to disk while the parent keeps serving. Go cannot fork a
// running runtime, so the executor copies the dataset itself, into flat
// slices that a background goroutine then encodes. Clients wait during the
// copy (the "pause", measured and reported), not during the much slower
// encoding and disk writes.
//
// The copy is shallow where it can be: string bytes, list elements and
// hash values are shared, because the commands never modify bytes in
// place (SETRANGE and APPEND copy on write), they only replace them.

// HashField is one field of a hash in a snapshot.
type HashField struct {
	Field string
	Value []byte
}

// ZMember is one member of a sorted set in a snapshot.
type ZMember struct {
	Member string
	Score  float64
}

// SnapshotEntry is one key in a snapshot. A string is in Str (the common
// case, kept out of an interface to save an allocation per key); other
// values are in Value, by Type: [][]byte (list, head first), []string
// (set), []HashField, []ZMember (in score order).
type SnapshotEntry struct {
	Key    string
	Type   Type
	Expire int64 // absolute unix ms; -1 = no TTL
	Str    []byte
	Value  any
}

// SnapshotDB is the content of one database.
type SnapshotDB struct {
	ID      int
	Entries []SnapshotEntry
}

// Snapshot is a point-in-time copy of the dataset, owned by whoever took
// it: the executor no longer touches it.
type Snapshot struct {
	DBs  []SnapshotDB // non-empty databases only
	Keys int
}

// Snapshot copies the dataset. Keys whose time has passed are left out,
// except on a replica: its master may still use them. It runs on the executor and is O(number of elements).
func (ks *Keyspace) Snapshot(now int64) *Snapshot {
	snap := &Snapshot{}
	for _, d := range ks.dbs {
		if d.Len() == 0 {
			continue
		}
		sdb := SnapshotDB{ID: d.ID, Entries: make([]SnapshotEntry, 0, d.Len())}
		hasTTL := d.expires.Len() > 0
		d.dict.ForEach(func(k string, o *Object) bool {
			expire := int64(-1)
			if hasTTL {
				if when, ok := d.expires.GetString(k); ok {
					if ks.ExpiresKeys() && now > when {
						return true
					}
					expire = when
				}
			}
			e := SnapshotEntry{Key: k, Type: o.Type, Expire: expire}
			if o.Type == TypeString {
				e.Str = o.Bytes()
			} else {
				e.Value = copyValue(o)
			}
			sdb.Entries = append(sdb.Entries, e)
			return true
		})
		snap.Keys += len(sdb.Entries)
		snap.DBs = append(snap.DBs, sdb)
	}
	return snap
}

func copyValue(o *Object) any {
	switch o.Type {
	case TypeList:
		l := o.List()
		out := make([][]byte, 0, l.Len())
		it := l.Iter(0, false)
		for v, ok := it.Next(); ok; v, ok = it.Next() {
			out = append(out, v)
		}
		return out
	case TypeSet:
		return slices.Clone(o.Set().Members())
	case TypeHash:
		h := o.Hash()
		out := make([]HashField, 0, h.Len())
		h.ForEach(func(f string, v []byte) bool {
			out = append(out, HashField{f, v})
			return true
		})
		return out
	case TypeZSet:
		z := o.ZSet()
		out := make([]ZMember, 0, z.Len())
		for n := z.List().First(); n != nil; n = n.Next() {
			out = append(out, ZMember{n.Member, n.Score})
		}
		return out
	}
	panic("snapshot: unknown type")
}

// ObjectFromSnapshot builds a keyspace object from a snapshot value (the
// form the RDB decoder produces): str for a string, v for other types.
func ObjectFromSnapshot(t Type, str []byte, v any) *Object {
	switch t {
	case TypeString:
		return NewString(str)
	case TypeList:
		l := quicklist.New()
		for _, e := range v.([][]byte) {
			l.PushBack(e)
		}
		return NewList(l)
	case TypeSet:
		members := v.([]string)
		s := set.New(len(members))
		for _, m := range members {
			s.Add(m)
		}
		return NewSet(s)
	case TypeHash:
		h := dict.New[[]byte]()
		for _, f := range v.([]HashField) {
			h.Set(f.Field, f.Value)
		}
		return NewHash(h)
	case TypeZSet:
		z := zset.New()
		for _, m := range v.([]ZMember) {
			z.Insert(m.Member, m.Score)
		}
		return NewZSet(z)
	}
	panic("snapshot: unknown type")
}

// Restore puts a loaded key in the database, replacing any value, with its
// expire time (-1: none). Loading uses it; it does not count as a change.
func (d *DB) Restore(key string, o *Object, expire, now int64) {
	d.ks.created(o, now)
	d.store(key, o)
	if expire < 0 {
		d.dropTTL([]byte(key))
	} else if d.expires.Set(key, expire) {
		d.used += ttlOverhead(key)
	}
}
