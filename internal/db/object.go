package db

import (
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/dict"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/quicklist"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/set"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/zset"
)

// Type is the data type of a value. A key holds exactly one type.
type Type uint8

const (
	TypeString Type = iota
	TypeList
	TypeSet
	TypeZSet
	TypeHash
)

// String returns the name TYPE replies with.
func (t Type) String() string {
	switch t {
	case TypeString:
		return "string"
	case TypeList:
		return "list"
	case TypeSet:
		return "set"
	case TypeZSet:
		return "zset"
	case TypeHash:
		return "hash"
	}
	return "unknown"
}

// Object is a value in the keyspace.
type Object struct {
	// Value is []byte for strings, *quicklist.List for lists,
	// *dict.Dict[[]byte] for hashes, *set.Set for sets, *zset.ZSet for
	// sorted sets.
	Value any
	// mem is the estimated size the database counted for this value (see
	// memory.go).
	mem int64
	// LRU is the last access time in seconds (24-bit wrap-around clock,
	// as in Redis), used by OBJECT IDLETIME and LRU eviction (phase 5).
	LRU  uint32
	Type Type
}

// lruClockMask keeps the LRU clock to 24 bits like Redis' LRU_CLOCK.
const lruClockMask = 1<<24 - 1

// LRUClock converts a time in ms to the 24-bit LRU clock.
func LRUClock(nowMs int64) uint32 { return uint32(nowMs/1000) & lruClockMask }

// NewString returns a string object. It keeps b, which must not be modified
// by the caller afterwards.
func NewString(b []byte) *Object { return &Object{Type: TypeString, Value: b} }

// Bytes returns the value of a string object.
func (o *Object) Bytes() []byte { return o.Value.([]byte) }

// NewList returns a list object holding l.
func NewList(l *quicklist.List) *Object { return &Object{Type: TypeList, Value: l} }

// List returns the value of a list object.
func (o *Object) List() *quicklist.List { return o.Value.(*quicklist.List) }

// NewHash returns a hash object holding h (field → value).
func NewHash(h *dict.Dict[[]byte]) *Object { return &Object{Type: TypeHash, Value: h} }

// Hash returns the value of a hash object.
func (o *Object) Hash() *dict.Dict[[]byte] { return o.Value.(*dict.Dict[[]byte]) }

// NewSet returns a set object holding s.
func NewSet(s *set.Set) *Object { return &Object{Type: TypeSet, Value: s} }

// Set returns the value of a set object.
func (o *Object) Set() *set.Set { return o.Value.(*set.Set) }

// NewZSet returns a sorted set object holding z.
func NewZSet(z *zset.ZSet) *Object { return &Object{Type: TypeZSet, Value: z} }

// ZSet returns the value of a sorted set object.
func (o *Object) ZSet() *zset.ZSet { return o.Value.(*zset.ZSet) }
