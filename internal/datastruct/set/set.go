// Package set is the value behind Redis' Set type: a set of distinct
// strings with O(1) add, remove, membership and uniform random pick.
//
// Why not a plain map[string]struct{}: SPOP and SRANDMEMBER need a member
// chosen uniformly at random, and a Go map cannot give one. Ranging over a
// map starts at a random slot but continues to the next occupied one, so
// members after long empty runs are picked far more often. Here members
// live in a dense slice (a random index is uniform) and a dict gives each
// member's position; the dict's cursor also serves SSCAN. Removing moves the last member into the hole.
package set

import (
	"math/rand/v2"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/dict"
)

// Set is a set of strings. The zero value is not usable; call New.
type Set struct {
	index   *dict.Dict[int]
	members []string
}

// New returns an empty set with room for n members.
func New(n int) *Set {
	return &Set{index: dict.New[int](), members: make([]string, 0, n)}
}

// Len returns the number of members.
func (s *Set) Len() int { return len(s.members) }

// Buckets is the bucket count of the member index, for memory estimates.
func (s *Set) Buckets() int { return s.index.Buckets() }

// Has reports whether m is a member.
func (s *Set) Has(m []byte) bool {
	_, ok := s.index.Get(m)
	return ok
}

// HasString is Has for a string.
func (s *Set) HasString(m string) bool {
	_, ok := s.index.GetString(m)
	return ok
}

// Add inserts m and reports whether it was new.
func (s *Set) Add(m string) bool {
	if _, ok := s.index.GetString(m); ok {
		return false
	}
	s.index.Set(m, len(s.members))
	s.members = append(s.members, m)
	return true
}

// Remove deletes m and reports whether it was a member.
func (s *Set) Remove(m []byte) bool {
	i, ok := s.index.Get(m)
	if !ok {
		return false
	}
	s.removeAt(i)
	return true
}

func (s *Set) removeAt(i int) {
	s.index.DeleteString(s.members[i])
	last := len(s.members) - 1
	if i != last {
		s.members[i] = s.members[last]
		s.index.Set(s.members[i], i)
	}
	s.members[last] = ""
	s.members = s.members[:last]
}

// Random returns a member chosen uniformly; the set must not be empty.
func (s *Set) Random() string { return s.members[rand.IntN(len(s.members))] }

// PopRandom removes and returns a uniformly chosen member; the set must
// not be empty.
func (s *Set) PopRandom() string {
	i := rand.IntN(len(s.members))
	m := s.members[i]
	s.removeAt(i)
	return m
}

// RandomDistinct returns n distinct members chosen uniformly, 0 ≤ n ≤ Len.
func (s *Set) RandomDistinct(n int) []string {
	size := len(s.members)
	if n*3 > size {
		// Many members wanted: shuffle the first n of a copy (partial
		// Fisher-Yates), so the cost does not depend on luck.
		c := make([]string, size)
		copy(c, s.members)
		for i := range n {
			j := i + rand.IntN(size-i)
			c[i], c[j] = c[j], c[i]
		}
		return c[:n]
	}
	// Few members wanted: pick random positions until n distinct ones.
	seen := make(map[int]struct{}, n)
	out := make([]string, 0, n)
	for len(out) < n {
		i := rand.IntN(size)
		if _, dup := seen[i]; dup {
			continue
		}
		seen[i] = struct{}{}
		out = append(out, s.members[i])
	}
	return out
}

// Scan walks the members like dict.Dict.Scan: call with cursor 0, then
// with the returned cursor until it is 0.
func (s *Set) Scan(cursor uint64, fn func(member string)) uint64 {
	return s.index.Scan(cursor, func(m string, _ int) { fn(m) })
}

// Members returns the members in no particular order. The slice belongs to
// the set: callers must not keep it across a modification.
func (s *Set) Members() []string { return s.members }
