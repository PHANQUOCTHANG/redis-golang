// Package skiplist is the ordered index behind Redis' Sorted Set: members
// kept sorted by score, then by member bytes when scores are equal.
//
// It follows the skiplist in Redis' t_zset.c:
//   - up to 32 levels, and a node climbs one more level with p = 0.25, so on
//     average a node has 1.33 forward pointers;
//   - every forward pointer stores a span, the number of level-0 steps it
//     skips. Adding the spans walked on the way to a node gives its rank, so
//     ZRANK and "the node at rank r" are O(log N) instead of a level-0 walk;
//   - level 0 is doubly linked (backward pointer) so ranges can be read in
//     reverse for ZREVRANGE.
//
// The list does not know whether a member is already present: the sorted
// set keeps a member -> score map next to it and calls Insert only for new
// members, and Delete or UpdateScore with the score the map holds. Scores
// must not be NaN; the command layer rejects NaN before it gets here.
package skiplist

import "math/rand/v2"

const (
	// MaxLevel is the most levels a node can have: enough for 4^32 nodes.
	MaxLevel = 32
	// promote is P(climb one more level) = 0.25, scaled to 16 bits.
	promote = 0xFFFF / 4
	// InlineLevels is the tallest node that is a single object (newNode).
	InlineLevels = 4
)

type link struct {
	forward *Node
	// span is how many level-0 steps forward skips. On a link whose forward
	// is nil it counts the nodes left after the owner, which keeps the
	// arithmetic in Insert uniform.
	span int
}

// Node is one member of the list. Member and Score are read-only for
// callers; change a score with UpdateScore.
type Node struct {
	Member   string
	Score    float64
	backward *Node
	levels   []link // points into the node's own allocation, see newNode
}

// newNode returns a node with lvl levels. As in Redis, the levels sit right
// after the node, in the same allocation: a walk reads a node's score and
// then its links, and two separate objects would cost two cache misses per
// step. Go has no variable-size structs, so the usual heights each get a
// type; only 1 node in 256 is taller than InlineLevels and pays for a second object.
func newNode(lvl int) *Node {
	switch lvl {
	case 1:
		n := &struct {
			Node
			l [1]link
		}{}
		n.levels = n.l[:]
		return &n.Node
	case 2:
		n := &struct {
			Node
			l [2]link
		}{}
		n.levels = n.l[:]
		return &n.Node
	case 3:
		n := &struct {
			Node
			l [3]link
		}{}
		n.levels = n.l[:]
		return &n.Node
	case 4:
		n := &struct {
			Node
			l [4]link
		}{}
		n.levels = n.l[:]
		return &n.Node
	}
	return &Node{levels: make([]link, lvl)}
}

// Next returns the following node in order, or nil at the end.
func (n *Node) Next() *Node { return n.levels[0].forward }

// Prev returns the preceding node in order, or nil at the start.
func (n *Node) Prev() *Node { return n.backward }

// Levels is the node's number of levels, for memory estimates.
func (n *Node) Levels() int { return len(n.levels) }

// before reports whether n sorts before (score, member).
func (n *Node) before(score float64, member string) bool {
	return n.Score < score || (n.Score == score && n.Member < member)
}

// List is a skiplist ordered by (score, member). The zero value is not
// usable; call New.
type List struct {
	header *Node // sentinel with MaxLevel links, holds no member
	tail   *Node
	length int
	level  int // levels in use, 1..MaxLevel
	rng    *rand.Rand
}

// New returns an empty list.
func New() *List {
	return NewWithSource(rand.NewPCG(rand.Uint64(), rand.Uint64()))
}

// NewWithSource returns an empty list that draws node levels from src, so
// a test can replay the same shape.
func NewWithSource(src rand.Source) *List {
	return &List{
		header: &Node{levels: make([]link, MaxLevel)},
		level:  1,
		rng:    rand.New(src),
	}
}

// Len returns the number of members.
func (l *List) Len() int { return l.length }

// First returns the lowest node, or nil if the list is empty.
func (l *List) First() *Node { return l.header.levels[0].forward }

// Last returns the highest node, or nil if the list is empty.
func (l *List) Last() *Node { return l.tail }

func (l *List) randomLevel() int {
	lvl := 1
	for lvl < MaxLevel && l.rng.Uint32()&0xFFFF < promote {
		lvl++
	}
	return lvl
}

// Insert adds member with score and returns its node. The member must not
// be in the list already.
func (l *List) Insert(score float64, member string) *Node {
	var update [MaxLevel]*Node
	var rank [MaxLevel]int // rank[i]: rank of update[i] (header = 0)

	x := l.header
	for i := l.level - 1; i >= 0; i-- {
		if i < l.level-1 {
			rank[i] = rank[i+1]
		}
		for f := x.levels[i].forward; f != nil && f.before(score, member); f = x.levels[i].forward {
			rank[i] += x.levels[i].span
			x = f
		}
		update[i] = x
	}

	lvl := l.randomLevel()
	if lvl > l.level {
		for i := l.level; i < lvl; i++ {
			update[i] = l.header
			update[i].levels[i].span = l.length
		}
		l.level = lvl
	}

	x = newNode(lvl)
	x.Member, x.Score = member, score
	for i := range lvl {
		x.levels[i].forward = update[i].levels[i].forward
		update[i].levels[i].forward = x
		// update[i] used to skip span nodes; x now sits (rank[0]-rank[i])+1
		// steps after it and takes over the rest.
		x.levels[i].span = update[i].levels[i].span - (rank[0] - rank[i])
		update[i].levels[i].span = rank[0] - rank[i] + 1
	}
	// Links above x's height now jump over one more node.
	for i := lvl; i < l.level; i++ {
		update[i].levels[i].span++
	}

	if update[0] != l.header {
		x.backward = update[0]
	}
	if next := x.levels[0].forward; next != nil {
		next.backward = x
	} else {
		l.tail = x
	}
	l.length++
	return x
}

// unlink removes x, given update[i] = its predecessor (or the last node
// before it) at every level in use.
func (l *List) unlink(x *Node, update *[MaxLevel]*Node) {
	for i := range l.level {
		if update[i].levels[i].forward == x {
			update[i].levels[i].span += x.levels[i].span - 1
			update[i].levels[i].forward = x.levels[i].forward
		} else {
			update[i].levels[i].span--
		}
	}
	if next := x.levels[0].forward; next != nil {
		next.backward = x.backward
	} else {
		l.tail = x.backward
	}
	for l.level > 1 && l.header.levels[l.level-1].forward == nil {
		l.level--
	}
	l.length--
}

// findUpdate fills update with the last node before (score, member) at
// every level in use.
func (l *List) findUpdate(score float64, member string, update *[MaxLevel]*Node) *Node {
	x := l.header
	for i := l.level - 1; i >= 0; i-- {
		for f := x.levels[i].forward; f != nil && f.before(score, member); f = x.levels[i].forward {
			x = f
		}
		update[i] = x
	}
	return x.levels[0].forward
}

// Delete removes the node holding (score, member) and reports whether it
// was found.
func (l *List) Delete(score float64, member string) bool {
	var update [MaxLevel]*Node
	x := l.findUpdate(score, member, &update)
	if x == nil || x.Score != score || x.Member != member {
		return false
	}
	l.unlink(x, &update)
	return true
}

// UpdateScore changes the score of member from curScore to newScore and
// returns its node, or nil if (curScore, member) is not in the list.
//
// When the node keeps its place in the order (the common case for ZINCRBY
// with a small step) the score is changed in place: no unlink, no new node,
// no span updates. Otherwise the node is removed and inserted again.
func (l *List) UpdateScore(curScore float64, member string, newScore float64) *Node {
	var update [MaxLevel]*Node
	x := l.findUpdate(curScore, member, &update)
	if x == nil || x.Score != curScore || x.Member != member {
		return nil
	}
	prev, next := x.backward, x.levels[0].forward
	if (prev == nil || prev.before(newScore, member)) &&
		(next == nil || !next.before(newScore, member)) {
		x.Score = newScore
		return x
	}
	l.unlink(x, &update)
	return l.Insert(newScore, member)
}

// Rank returns the 0-based position of (score, member), or -1 if it is
// not in the list.
func (l *List) Rank(score float64, member string) int {
	rank := 0
	x := l.header
	for i := l.level - 1; i >= 0; i-- {
		for f := x.levels[i].forward; f != nil &&
			(f.Score < score || (f.Score == score && f.Member <= member)); f = x.levels[i].forward {
			rank += x.levels[i].span
			x = f
		}
		// x is the last node <= (score, member); stop as soon as it is ours.
		if x != l.header && x.Score == score && x.Member == member {
			return rank - 1
		}
	}
	return -1
}

// ByRank returns the node at 0-based position r, or nil if r is out of
// range.
func (l *List) ByRank(r int) *Node {
	if r < 0 || r >= l.length {
		return nil
	}
	target := r + 1 // header is at rank 0
	traversed := 0
	x := l.header
	for i := l.level - 1; i >= 0; i-- {
		for x.levels[i].forward != nil && traversed+x.levels[i].span <= target {
			traversed += x.levels[i].span
			x = x.levels[i].forward
		}
		if traversed == target {
			return x
		}
	}
	return nil
}

// DeleteRangeByRank removes the nodes at 0-based positions start..stop
// (inclusive, already clamped by the caller), calls fn with each removed
// node, and returns how many were removed.
func (l *List) DeleteRangeByRank(start, stop int, fn func(*Node)) int {
	if start < 0 {
		start = 0
	}
	if stop >= l.length {
		stop = l.length - 1
	}
	if start > stop {
		return 0
	}
	var update [MaxLevel]*Node
	traversed := 0
	x := l.header
	for i := l.level - 1; i >= 0; i-- {
		for x.levels[i].forward != nil && traversed+x.levels[i].span <= start {
			traversed += x.levels[i].span
			x = x.levels[i].forward
		}
		update[i] = x
	}
	return l.deleteRun(update, x.levels[0].forward, func(*Node) bool {
		traversed++
		return traversed <= stop+1
	}, fn)
}

// deleteRun unlinks nodes from x on while keep says so. update stays valid
// across the run: removing a node never changes the nodes before it.
func (l *List) deleteRun(update [MaxLevel]*Node, x *Node, keep func(*Node) bool, fn func(*Node)) int {
	removed := 0
	for x != nil && keep(x) {
		next := x.levels[0].forward
		l.unlink(x, &update)
		if fn != nil {
			fn(x)
		}
		removed++
		x = next
	}
	return removed
}
