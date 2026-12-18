package db

import "fmt"

// Policy is the maxmemory policy: which keys to evict when the dataset is
// over maxmemory.
type Policy uint8

const (
	NoEviction     Policy = iota // refuse writes that need memory (default)
	AllKeysLRU                   // least recently used, among all keys
	AllKeysLFU                   // least frequently used, among all keys
	AllKeysRandom                // any key
	VolatileLRU                  // least recently used, among keys with a TTL
	VolatileLFU                  // least frequently used, among keys with a TTL
	VolatileRandom               // any key with a TTL
	VolatileTTL                  // the key with the nearest expire time
)

var policyNames = [...]string{
	NoEviction: "noeviction", AllKeysLRU: "allkeys-lru", AllKeysLFU: "allkeys-lfu",
	AllKeysRandom: "allkeys-random", VolatileLRU: "volatile-lru", VolatileLFU: "volatile-lfu",
	VolatileRandom: "volatile-random", VolatileTTL: "volatile-ttl",
}

// String is the policy's name in redis.conf.
func (p Policy) String() string { return policyNames[p] }

// ParsePolicy parses a policy name (lowercase, as in redis.conf).
func ParsePolicy(s string) (Policy, error) {
	for p, name := range policyNames {
		if name == s {
			return Policy(p), nil
		}
	}
	return 0, fmt.Errorf("unknown maxmemory policy %q", s)
}

// LFU reports whether the policy ranks keys by access frequency.
func (p Policy) LFU() bool { return p == AllKeysLFU || p == VolatileLFU }

// Volatile reports whether only keys with a TTL may be evicted.
func (p Policy) Volatile() bool { return p >= VolatileLRU }
