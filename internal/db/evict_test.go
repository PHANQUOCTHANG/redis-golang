package db

import (
	"strconv"
	"strings"
	"testing"
)

func TestEvictionPoolKeepsTheBest(t *testing.T) {
	var p evictionPool
	for i := range 40 {
		// Scores in a scrambled order.
		p.insert(evictionCandidate{score: uint64(i * 7 % 40), key: strconv.Itoa(i * 7 % 40)})
	}
	if len(p.entries) != evictionPoolSize {
		t.Fatalf("pool holds %d", len(p.entries))
	}
	for want := 39; want >= 40-evictionPoolSize; want-- {
		c, ok := p.pop()
		if !ok || c.score != uint64(want) {
			t.Fatalf("pop = %v %v, want score %d", c, ok, want)
		}
	}
	// A key inserted again keeps a single entry with its new score.
	p.insert(evictionCandidate{score: 1, key: "a"})
	p.insert(evictionCandidate{score: 9, key: "a"})
	if c, _ := p.pop(); c.score != 9 || len(p.entries) != 0 {
		t.Fatalf("re-insert: %v, %d left", c, len(p.entries))
	}
}

// fillHotCold creates n hot and n cold keys in each of two databases: cold keys
// were last accessed an hour before now, hot keys now. Keys whose name
// starts with "ttl" have a TTL.
func fillHotCold(ks *Keyspace, n int, now int64) {
	for dbID := range 2 {
		d := ks.DB(dbID)
		for i := range n {
			for _, kind := range []string{"cold", "hot"} {
				at := now
				if kind == "cold" {
					at = now - 3600_000
				}
				k := []byte(kind + ":" + strconv.Itoa(i))
				d.SetKey(k, NewString([]byte("v")), false, at)
				if i%2 == 0 {
					d.SetExpire(k, now+int64(i)*1000)
				}
			}
		}
	}
	if ks.LFU {
		// Hot keys are read often.
		for dbID := range 2 {
			for i := range n {
				for range 50 {
					ks.DB(dbID).LookupRead([]byte("hot:"+strconv.Itoa(i)), now)
				}
			}
		}
	}
}

func TestEvictionPicksColdKeys(t *testing.T) {
	const now int64 = 1767225600000
	for _, policy := range []Policy{AllKeysLRU, AllKeysLFU, VolatileLRU, VolatileLFU} {
		t.Run(policy.String(), func(t *testing.T) {
			ks := NewKeyspace(2)
			ks.LFU = policy.LFU()
			if ks.LFU {
				ks.LFUDecayTime = 0 // the cold keys are cold by count only
			}
			var evicted []string
			ks.SetHooks(Hooks{Evicted: func(_ int, key []byte) { evicted = append(evicted, string(key)) }})
			fillHotCold(ks, 500, now)
			before := ks.UsedMemory()
			for range 300 {
				_, key, ok := ks.EvictOne(policy, 5, now)
				if !ok {
					t.Fatal("nothing evicted")
				}
				if policy.Volatile() {
					if i, _ := strconv.Atoi(key[strings.IndexByte(key, ':')+1:]); i%2 != 0 {
						t.Fatalf("%s has no TTL", key)
					}
				}
			}
			cold := 0
			for _, k := range evicted {
				if strings.HasPrefix(k, "cold:") {
					cold++
				}
			}
			if len(evicted) != 300 || cold < 285 {
				t.Fatalf("%d evicted, %d of them cold", len(evicted), cold)
			}
			if ks.Stats.EvictedKeys != 300 || ks.UsedMemory() >= before {
				t.Fatalf("evicted_keys %d, memory %d -> %d", ks.Stats.EvictedKeys, before, ks.UsedMemory())
			}
			if got, want := ks.UsedMemory(), ks.RecountMemory(); got != want {
				t.Fatalf("memory total %d, recount %d", got, want)
			}
		})
	}
}

func TestEvictionVolatileTTL(t *testing.T) {
	const now int64 = 1767225600000
	ks := NewKeyspace(1)
	d := ks.DB(0)
	for i := range 100 {
		k := []byte("k" + strconv.Itoa(i))
		d.SetKey(k, NewString([]byte("v")), false, now)
		if i >= 50 {
			d.SetExpire(k, now+int64(i)*1000)
		}
	}
	// The keys expiring soonest go first; with 100 candidates sampled by 5,
	// the first evictions come from the low end of the TTL range.
	sum := 0
	for range 10 {
		_, key, ok := ks.EvictOne(VolatileTTL, 10, now)
		if !ok {
			t.Fatal("nothing evicted")
		}
		i, _ := strconv.Atoi(key[1:])
		if i < 50 {
			t.Fatalf("%s has no TTL", key)
		}
		sum += i
	}
	if avg := sum / 10; avg > 70 {
		t.Fatalf("evicted keys expire late: average index %d", avg)
	}
}

func TestEvictionWithoutCandidates(t *testing.T) {
	ks := NewKeyspace(2)
	ks.DB(1).SetKey([]byte("k"), NewString([]byte("v")), false, 0)
	for _, p := range []Policy{NoEviction, VolatileLRU, VolatileLFU, VolatileRandom, VolatileTTL} {
		if _, _, ok := ks.EvictOne(p, 5, 0); ok {
			t.Errorf("%s evicted a key without TTL", p)
		}
	}
	for _, p := range []Policy{AllKeysRandom, AllKeysLRU} {
		ks.DB(1).SetKey([]byte("k"), NewString([]byte("v")), false, 0)
		if db, k, ok := ks.EvictOne(p, 5, 0); !ok || db != 1 || k != "k" {
			t.Errorf("%s: %d %q %v", p, db, k, ok)
		}
		if _, _, ok := ks.EvictOne(p, 5, 0); ok {
			t.Errorf("%s evicted from an empty keyspace", p)
		}
	}
}
