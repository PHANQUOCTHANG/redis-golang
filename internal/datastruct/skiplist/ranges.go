package skiplist

// ScoreRange is a score interval as ZRANGEBYSCORE takes it: "(1.5" makes a
// bound exclusive, and -inf / +inf are plain float64 infinities.
type ScoreRange struct {
	Min, Max     float64
	MinEx, MaxEx bool
}

// Empty reports whether no score can be in r.
func (r ScoreRange) Empty() bool {
	return r.Min > r.Max || (r.Min == r.Max && (r.MinEx || r.MaxEx))
}

func (r ScoreRange) aboveMin(s float64) bool {
	if r.MinEx {
		return s > r.Min
	}
	return s >= r.Min
}

func (r ScoreRange) belowMax(s float64) bool {
	if r.MaxEx {
		return s < r.Max
	}
	return s <= r.Max
}

// Contains reports whether s is in r.
func (r ScoreRange) Contains(s float64) bool { return r.aboveMin(s) && r.belowMax(s) }

// LexBound is one end of a ZRANGEBYLEX interval: "-" (NegInf), "+" (PosInf),
// "[a" (inclusive) or "(a" (exclusive).
type LexBound struct {
	Value     string
	Exclusive bool
	NegInf    bool
	PosInf    bool
}

// LexRange is a member interval. It is only meaningful when every member
// has the same score, which is how Redis documents BYLEX.
type LexRange struct{ Min, Max LexBound }

// Empty reports whether no member can be in r.
func (r LexRange) Empty() bool {
	if r.Min.PosInf || r.Max.NegInf {
		return true
	}
	if r.Min.NegInf || r.Max.PosInf {
		return false
	}
	return r.Min.Value > r.Max.Value ||
		(r.Min.Value == r.Max.Value && (r.Min.Exclusive || r.Max.Exclusive))
}

func (r LexRange) aboveMin(m string) bool {
	switch {
	case r.Min.NegInf:
		return true
	case r.Min.PosInf:
		return false
	case r.Min.Exclusive:
		return m > r.Min.Value
	default:
		return m >= r.Min.Value
	}
}

func (r LexRange) belowMax(m string) bool {
	switch {
	case r.Max.PosInf:
		return true
	case r.Max.NegInf:
		return false
	case r.Max.Exclusive:
		return m < r.Max.Value
	default:
		return m <= r.Max.Value
	}
}

// Contains reports whether m is in r.
func (r LexRange) Contains(m string) bool { return r.aboveMin(m) && r.belowMax(m) }

// bounds is what the range walks need from either kind of range.
type bounds interface {
	empty() bool
	nodeAboveMin(*Node) bool
	nodeBelowMax(*Node) bool
}

func (r ScoreRange) empty() bool               { return r.Empty() }
func (r ScoreRange) nodeAboveMin(n *Node) bool { return r.aboveMin(n.Score) }
func (r ScoreRange) nodeBelowMax(n *Node) bool { return r.belowMax(n.Score) }
func (r LexRange) empty() bool                 { return r.Empty() }
func (r LexRange) nodeAboveMin(n *Node) bool   { return r.aboveMin(n.Member) }
func (r LexRange) nodeBelowMax(n *Node) bool   { return r.belowMax(n.Member) }

// firstIn returns the lowest node in r and fills update with the last node
// before it at each level (when update is not nil).
func (l *List) firstIn(r bounds, update *[MaxLevel]*Node) *Node {
	if r.empty() || l.length == 0 {
		return nil
	}
	x := l.header
	for i := l.level - 1; i >= 0; i-- {
		for f := x.levels[i].forward; f != nil && !r.nodeAboveMin(f); f = x.levels[i].forward {
			x = f
		}
		if update != nil {
			update[i] = x
		}
	}
	x = x.levels[0].forward
	if x == nil || !r.nodeBelowMax(x) {
		return nil
	}
	return x
}

func (l *List) lastIn(r bounds) *Node {
	if r.empty() || l.length == 0 {
		return nil
	}
	x := l.header
	for i := l.level - 1; i >= 0; i-- {
		for f := x.levels[i].forward; f != nil && r.nodeBelowMax(f); f = x.levels[i].forward {
			x = f
		}
	}
	if x == l.header || !r.nodeAboveMin(x) {
		return nil
	}
	return x
}

func (l *List) deleteIn(r bounds, fn func(*Node)) int {
	var update [MaxLevel]*Node
	x := l.firstIn(r, &update)
	if x == nil {
		return 0
	}
	return l.deleteRun(update, x, r.nodeBelowMax, fn)
}

// FirstInRange returns the lowest node whose score is in r, or nil.
func (l *List) FirstInRange(r ScoreRange) *Node { return l.firstIn(r, nil) }

// LastInRange returns the highest node whose score is in r, or nil.
func (l *List) LastInRange(r ScoreRange) *Node { return l.lastIn(r) }

// DeleteRangeByScore removes every node whose score is in r, calls fn with
// each, and returns how many were removed.
func (l *List) DeleteRangeByScore(r ScoreRange, fn func(*Node)) int { return l.deleteIn(r, fn) }

// FirstInLexRange returns the lowest node whose member is in r, or nil.
func (l *List) FirstInLexRange(r LexRange) *Node { return l.firstIn(r, nil) }

// LastInLexRange returns the highest node whose member is in r, or nil.
func (l *List) LastInLexRange(r LexRange) *Node { return l.lastIn(r) }

// DeleteRangeByLex removes every node whose member is in r, calls fn with
// each, and returns how many were removed.
func (l *List) DeleteRangeByLex(r LexRange, fn func(*Node)) int { return l.deleteIn(r, fn) }
