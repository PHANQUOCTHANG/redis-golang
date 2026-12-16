// Package zset is the value behind Redis' Sorted Set type: a map from
// member to score for O(1) ZSCORE, next to a skiplist ordered by
// (score, member) for ranks and ranges. Both always hold the same members.
//
// Redis keeps small sorted sets in a listpack; this always uses the
// skiplist. The replies are the same, only the memory use differs.
package zset

import (
	"math"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/skiplist"
)

// ZSet is a sorted set. The zero value is not usable; call New.
type ZSet struct {
	dict map[string]float64
	zsl  *skiplist.List
}

// New returns an empty sorted set.
func New() *ZSet {
	return &ZSet{dict: make(map[string]float64), zsl: skiplist.New()}
}

// Len returns the number of members.
func (z *ZSet) Len() int { return len(z.dict) }

// List is the ordered index, for walking ranges. Callers must not change
// it: add and remove members through the ZSet.
func (z *ZSet) List() *skiplist.List { return z.zsl }

// Score returns the score of member. Converting a []byte in the index
// expression does not allocate.
func (z *ZSet) Score(member []byte) (float64, bool) {
	s, ok := z.dict[string(member)]
	return s, ok
}

// Insert adds a member that is not in the set yet.
func (z *ZSet) Insert(member string, score float64) {
	z.dict[member] = score
	z.zsl.Insert(score, member)
}

// Remove deletes member and reports whether it was there.
func (z *ZSet) Remove(member []byte) bool {
	score, ok := z.dict[string(member)]
	if !ok {
		return false
	}
	m := string(member)
	delete(z.dict, m)
	z.zsl.Delete(score, m)
	return true
}

// Rank returns the 0-based position of member, counted from the highest
// score when reverse is set, and its score.
func (z *ZSet) Rank(member []byte, reverse bool) (rank int, score float64, ok bool) {
	score, ok = z.dict[string(member)]
	if !ok {
		return 0, 0, false
	}
	rank = z.zsl.Rank(score, string(member))
	if reverse {
		rank = z.Len() - 1 - rank
	}
	return rank, score, true
}

// AddFlags are ZADD's options.
type AddFlags uint8

const (
	AddIncr AddFlags = 1 << iota // add the score to the current one
	AddNX                        // only add new members
	AddXX                        // only update existing members
	AddGT                        // only update when the new score is greater
	AddLT                        // only update when the new score is less
)

// Outcome is what Add did to one member.
type Outcome uint8

const (
	Unchanged Outcome = iota // existing member, score already equal
	Added                    // new member
	Updated                  // existing member, score changed
	Skipped                  // NX / XX / GT / LT said no
	NaN                      // the score (after INCR) is not a number
)

// Add is Redis' zsetAdd: it adds or updates member according to flags
// and returns what it did and the member's score afterwards (only
// meaningful for Unchanged, Added and Updated).
func (z *ZSet) Add(member []byte, score float64, flags AddFlags) (Outcome, float64) {
	if math.IsNaN(score) {
		return NaN, 0
	}
	cur, exists := z.dict[string(member)]
	if !exists {
		if flags&AddXX != 0 {
			return Skipped, 0
		}
		z.Insert(string(member), score)
		return Added, score
	}
	if flags&AddNX != 0 {
		return Skipped, 0
	}
	if flags&AddIncr != 0 {
		score += cur
		if math.IsNaN(score) { // +inf plus -inf
			return NaN, 0
		}
	}
	if (flags&AddLT != 0 && score >= cur) || (flags&AddGT != 0 && score <= cur) {
		return Skipped, 0
	}
	if score == cur { // also true for 0 and -0, as in Redis
		return Unchanged, score
	}
	m := string(member)
	z.dict[m] = score
	z.zsl.UpdateScore(cur, m, score)
	return Updated, score
}

func (z *ZSet) forget(n *skiplist.Node) { delete(z.dict, n.Member) }

// DeleteRangeByRank removes the members at 0-based positions start..stop
// and returns how many were removed.
func (z *ZSet) DeleteRangeByRank(start, stop int) int {
	return z.zsl.DeleteRangeByRank(start, stop, z.forget)
}

// DeleteRangeByScore removes the members whose score is in r.
func (z *ZSet) DeleteRangeByScore(r skiplist.ScoreRange) int {
	return z.zsl.DeleteRangeByScore(r, z.forget)
}

// DeleteRangeByLex removes the members in the lex range r.
func (z *ZSet) DeleteRangeByLex(r skiplist.LexRange) int {
	return z.zsl.DeleteRangeByLex(r, z.forget)
}
