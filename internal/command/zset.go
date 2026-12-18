package command

import (
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/skiplist"
	zsetds "github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/zset"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// Sorted set commands (ZADD ...). Replies, error messages and the order of
// the checks follow Redis 7.4 (t_zset.c). A sorted set never exists empty.

const (
	errZNaN        = "ERR resulting score is not a number (NaN)"
	errZScoreRange = "ERR min or max is not a float"
	errZLexRange   = "ERR min or max not valid string range item"
)

func registerZSet(r *Registry) {
	w, ro, oom, fast := FlagWrite, FlagReadOnly, FlagDenyOOM, FlagFast
	key1 := func(c *Command) *Command { c.FirstKey, c.LastKey, c.Step = 1, 1, 1; return c }
	r.Register(key1(&Command{Name: "zadd", Arity: -4, Flags: w | oom | fast, Handler: zaddHandler(false)}))
	r.Register(key1(&Command{Name: "zincrby", Arity: 4, Flags: w | oom | fast, Handler: zaddHandler(true)}))
	r.Register(key1(&Command{Name: "zrem", Arity: -3, Flags: w | fast, Handler: zrem}))
	r.Register(key1(&Command{Name: "zcard", Arity: 2, Flags: ro | fast, Handler: zcard}))
	r.Register(key1(&Command{Name: "zscore", Arity: 3, Flags: ro | fast, Handler: zscore}))
	r.Register(key1(&Command{Name: "zmscore", Arity: -3, Flags: ro | fast, Handler: zmscore}))
	r.Register(key1(&Command{Name: "zrank", Arity: -3, Flags: ro | fast, Handler: zrankHandler(false)}))
	r.Register(key1(&Command{Name: "zrevrank", Arity: -3, Flags: ro | fast, Handler: zrankHandler(true)}))
	r.Register(key1(&Command{Name: "zcount", Arity: 4, Flags: ro | fast, Handler: zcount}))
	r.Register(key1(&Command{Name: "zlexcount", Arity: 4, Flags: ro | fast, Handler: zlexcount}))
	r.Register(key1(&Command{Name: "zrange", Arity: -4, Flags: ro, Handler: zrangeHandler(rangeAuto, dirAuto, false)}))
	r.Register(key1(&Command{Name: "zrevrange", Arity: -4, Flags: ro, Handler: zrangeHandler(rangeRank, dirReverse, false)}))
	r.Register(key1(&Command{Name: "zrangebyscore", Arity: -4, Flags: ro, Handler: zrangeHandler(rangeScore, dirForward, false)}))
	r.Register(key1(&Command{Name: "zrevrangebyscore", Arity: -4, Flags: ro, Handler: zrangeHandler(rangeScore, dirReverse, false)}))
	r.Register(key1(&Command{Name: "zrangebylex", Arity: -4, Flags: ro, Handler: zrangeHandler(rangeLex, dirForward, false)}))
	r.Register(key1(&Command{Name: "zrevrangebylex", Arity: -4, Flags: ro, Handler: zrangeHandler(rangeLex, dirReverse, false)}))
	r.Register(&Command{Name: "zrangestore", Arity: -5, Flags: w | oom, Handler: zrangeHandler(rangeAuto, dirAuto, true),
		FirstKey: 1, LastKey: 2, Step: 1})
	r.Register(key1(&Command{Name: "zremrangebyrank", Arity: 4, Flags: w, Handler: zremrangeHandler(rangeRank)}))
	r.Register(key1(&Command{Name: "zremrangebyscore", Arity: 4, Flags: w, Handler: zremrangeHandler(rangeScore)}))
	r.Register(key1(&Command{Name: "zremrangebylex", Arity: 4, Flags: w, Handler: zremrangeHandler(rangeLex)}))
	r.Register(key1(&Command{Name: "zpopmin", Arity: -2, Flags: w | fast, Handler: zpopHandler(false)}))
	r.Register(key1(&Command{Name: "zpopmax", Arity: -2, Flags: w | fast, Handler: zpopHandler(true)}))
}

// lookupZSet returns the sorted set at key (nil if missing). If the key
// holds another type it replies WRONGTYPE and returns ok=false.
func lookupZSet(c *Ctx, key []byte, write bool) (*zsetds.ZSet, bool) {
	var o *db.Object
	if write {
		o = c.DB.LookupWrite(key, c.Now)
	} else {
		o = c.DB.LookupRead(key, c.Now)
	}
	if o == nil {
		return nil, true
	}
	if o.Type != db.TypeZSet {
		c.Reply.Error(ErrWrongType)
		return nil, false
	}
	return o.ZSet(), true
}

func deleteIfEmptyZSet(c *Ctx, key []byte, z *zsetds.ZSet) {
	if z.Len() == 0 {
		c.DB.Delete(key, c.Now)
	}
}

// replyDouble sends a score formatted like Redis: a RESP3 double, or a
// bulk string in RESP2.
func replyDouble(c *Ctx, f float64) {
	var buf [32]byte
	c.Reply.Double(appendDouble(buf[:0], f))
}

// ZADD key [NX|XX] [GT|LT] [CH] [INCR] score member [score member ...]
// ZINCRBY key increment member, which is ZADD key INCR increment member.
func zaddHandler(incrCmd bool) Handler {
	return func(c *Ctx, args [][]byte) {
		var flags zsetds.AddFlags
		if incrCmd {
			flags = zsetds.AddIncr
		}
		ch := false
		i := 2
	options:
		for ; i < len(args); i++ {
			switch a := args[i]; {
			case equalFold(a, "nx"):
				flags |= zsetds.AddNX
			case equalFold(a, "xx"):
				flags |= zsetds.AddXX
			case equalFold(a, "ch"):
				ch = true
			case equalFold(a, "incr"):
				flags |= zsetds.AddIncr
			case equalFold(a, "gt"):
				flags |= zsetds.AddGT
			case equalFold(a, "lt"):
				flags |= zsetds.AddLT
			default:
				break options
			}
		}
		has := func(f zsetds.AddFlags) bool { return flags&f != 0 }
		incr := has(zsetds.AddIncr)

		elements := len(args) - i
		if elements == 0 || elements%2 != 0 {
			c.Reply.Error(ErrSyntax)
			return
		}
		elements /= 2
		switch {
		case has(zsetds.AddNX) && has(zsetds.AddXX):
			c.Reply.Error("ERR XX and NX options at the same time are not compatible")
			return
		case (has(zsetds.AddGT) || has(zsetds.AddLT)) && has(zsetds.AddNX), has(zsetds.AddGT) && has(zsetds.AddLT):
			c.Reply.Error("ERR GT, LT, and/or NX options at the same time are not compatible")
			return
		case incr && elements > 1:
			c.Reply.Error("ERR INCR option supports a single increment-element pair")
			return
		}

		// Every score is parsed before anything is changed.
		pairs := args[i:]
		scores := make([]float64, elements)
		for j := range scores {
			f, ok := parseDouble(pairs[2*j])
			if !ok {
				c.Reply.Error(ErrNotFloat)
				return
			}
			scores[j] = f
		}

		z, ok := lookupZSet(c, args[1], true)
		if !ok {
			return
		}
		added, updated, processed := 0, 0, 0
		var score float64
		if z == nil && !has(zsetds.AddXX) {
			z = zsetds.New()
			c.DB.SetKey(args[1], db.NewZSet(z), false, c.Now)
		}
		if z != nil {
			for j, s := range scores {
				out, newScore := z.Add(pairs[2*j+1], s, flags)
				switch out {
				case zsetds.NaN:
					c.Reply.Error(errZNaN)
					return
				case zsetds.Added:
					added++
				case zsetds.Updated:
					updated++
				}
				if out != zsetds.Skipped {
					processed++
					score = newScore
				}
			}
		}
		c.Changed(args[1], added+updated)

		switch {
		case !incr:
			n := added
			if ch {
				n += updated
			}
			c.Reply.Integer(int64(n))
		case processed > 0:
			replyDouble(c, score)
		default:
			c.Reply.NullBulk()
		}
	}
}

// ZREM key member [member ...]
func zrem(c *Ctx, args [][]byte) {
	z, ok := lookupZSet(c, args[1], true)
	if !ok {
		return
	}
	if z == nil {
		c.Reply.Integer(0)
		return
	}
	removed := 0
	for _, m := range args[2:] {
		if z.Remove(m) {
			removed++
		}
	}
	c.Changed(args[1], removed)
	deleteIfEmptyZSet(c, args[1], z)
	c.Reply.Integer(int64(removed))
}

// ZCARD key
func zcard(c *Ctx, args [][]byte) {
	z, ok := lookupZSet(c, args[1], false)
	if !ok {
		return
	}
	if z == nil {
		c.Reply.Integer(0)
		return
	}
	c.Reply.Integer(int64(z.Len()))
}

// ZSCORE key member
func zscore(c *Ctx, args [][]byte) {
	z, ok := lookupZSet(c, args[1], false)
	if !ok {
		return
	}
	if z == nil {
		c.Reply.NullBulk()
		return
	}
	s, found := z.Score(args[2])
	if !found {
		c.Reply.NullBulk()
		return
	}
	replyDouble(c, s)
}

// ZMSCORE key member [member ...]
func zmscore(c *Ctx, args [][]byte) {
	z, ok := lookupZSet(c, args[1], false)
	if !ok {
		return
	}
	c.Reply.ArrayHeader(len(args) - 2)
	for _, m := range args[2:] {
		if z == nil {
			c.Reply.NullBulk()
			continue
		}
		if s, found := z.Score(m); found {
			replyDouble(c, s)
		} else {
			c.Reply.NullBulk()
		}
	}
}

// ZRANK / ZREVRANK key member [WITHSCORE]
func zrankHandler(reverse bool) Handler {
	return func(c *Ctx, args [][]byte) {
		if len(args) > 4 {
			c.Reply.Error(WrongArityError(lowerName(args[0])))
			return
		}
		withScore := false
		if len(args) == 4 {
			if !equalFold(args[3], "withscore") {
				c.Reply.Error(ErrSyntax)
				return
			}
			withScore = true
		}
		missing := func() {
			if withScore {
				c.Reply.NullArray()
			} else {
				c.Reply.NullBulk()
			}
		}
		z, ok := lookupZSet(c, args[1], false)
		if !ok {
			return
		}
		if z == nil {
			missing()
			return
		}
		rank, score, found := z.Rank(args[2], reverse)
		if !found {
			missing()
			return
		}
		if withScore {
			c.Reply.ArrayHeader(2)
		}
		c.Reply.Integer(int64(rank))
		if withScore {
			replyDouble(c, score)
		}
	}
}

func lowerName(b []byte) string {
	out := make([]byte, len(b))
	for i, ch := range b {
		if 'A' <= ch && ch <= 'Z' {
			ch += 'a' - 'A'
		}
		out[i] = ch
	}
	return string(out)
}

// parseScoreRange is zslParseRange: "(" makes a bound exclusive.
func parseScoreRange(minArg, maxArg []byte) (skiplist.ScoreRange, bool) {
	var r skiplist.ScoreRange
	var ok bool
	parse := func(b []byte) (float64, bool, bool) {
		if len(b) > 0 && b[0] == '(' {
			f, ok := parseRangeDouble(string(b[1:]))
			return f, true, ok
		}
		f, ok := parseRangeDouble(string(b))
		return f, false, ok
	}
	if r.Min, r.MinEx, ok = parse(minArg); !ok {
		return r, false
	}
	if r.Max, r.MaxEx, ok = parse(maxArg); !ok {
		return r, false
	}
	return r, true
}

// parseLexBound is zslParseLexRangeItem: "-", "+", "[value" or "(value".
func parseLexBound(b []byte) (skiplist.LexBound, bool) {
	if len(b) == 0 {
		return skiplist.LexBound{}, false
	}
	switch b[0] {
	case '+':
		return skiplist.LexBound{PosInf: true}, len(b) == 1
	case '-':
		return skiplist.LexBound{NegInf: true}, len(b) == 1
	case '(':
		return skiplist.LexBound{Value: string(b[1:]), Exclusive: true}, true
	case '[':
		return skiplist.LexBound{Value: string(b[1:])}, true
	}
	return skiplist.LexBound{}, false
}

func parseLexRange(minArg, maxArg []byte) (skiplist.LexRange, bool) {
	lo, ok1 := parseLexBound(minArg)
	hi, ok2 := parseLexBound(maxArg)
	return skiplist.LexRange{Min: lo, Max: hi}, ok1 && ok2
}

// countBetween returns how many nodes lie from first to last inclusive.
func countBetween(l *skiplist.List, first, last *skiplist.Node) int64 {
	if first == nil || last == nil {
		return 0
	}
	return int64(l.Rank(last.Score, last.Member) - l.Rank(first.Score, first.Member) + 1)
}

// ZCOUNT key min max
func zcount(c *Ctx, args [][]byte) {
	r, ok := parseScoreRange(args[2], args[3])
	if !ok {
		c.Reply.Error(errZScoreRange)
		return
	}
	z, ok := lookupZSet(c, args[1], false)
	if !ok {
		return
	}
	if z == nil {
		c.Reply.Integer(0)
		return
	}
	l := z.List()
	c.Reply.Integer(countBetween(l, l.FirstInRange(r), l.LastInRange(r)))
}

// ZLEXCOUNT key min max
func zlexcount(c *Ctx, args [][]byte) {
	r, ok := parseLexRange(args[2], args[3])
	if !ok {
		c.Reply.Error(errZLexRange)
		return
	}
	z, ok := lookupZSet(c, args[1], false)
	if !ok {
		return
	}
	if z == nil {
		c.Reply.Integer(0)
		return
	}
	l := z.List()
	c.Reply.Integer(countBetween(l, l.FirstInLexRange(r), l.LastInLexRange(r)))
}

type rangeType uint8

const (
	rangeAuto rangeType = iota // ZRANGE: by rank unless BYSCORE / BYLEX
	rangeRank
	rangeScore
	rangeLex
)

type rangeDir uint8

const (
	dirAuto rangeDir = iota // ZRANGE: forward unless REV
	dirForward
	dirReverse
)

// zrangeHandler is Redis' zrangeGenericCommand behind ZRANGE, ZREVRANGE,
// ZRANGEBYSCORE, ZREVRANGEBYSCORE, ZRANGEBYLEX, ZREVRANGEBYLEX and
// ZRANGESTORE (store: the source is args[2] and the result goes to args[1]).
func zrangeHandler(typ rangeType, dir rangeDir, store bool) Handler {
	return func(c *Ctx, args [][]byte) {
		first := 1
		if store {
			first = 2
		}
		key := args[first]
		minIdx, maxIdx := first+1, first+2

		withScores := false
		var offset, limit int64 = 0, -1
		typ, dir := typ, dir
		for j := first + 3; j < len(args); j++ {
			left := len(args) - j - 1
			a := args[j]
			switch {
			case !store && equalFold(a, "withscores"):
				withScores = true
			case equalFold(a, "limit") && left >= 2:
				var ok bool
				if offset, ok = parseLong(c, args[j+1]); !ok {
					return
				}
				if limit, ok = parseLong(c, args[j+2]); !ok {
					return
				}
				j += 2
			case dir == dirAuto && equalFold(a, "rev"):
				dir = dirReverse
			case typ == rangeAuto && equalFold(a, "bylex"):
				typ = rangeLex
			case typ == rangeAuto && equalFold(a, "byscore"):
				typ = rangeScore
			default:
				c.Reply.Error(ErrSyntax)
				return
			}
		}
		if dir == dirAuto {
			dir = dirForward
		}
		if typ == rangeAuto {
			typ = rangeRank
		}
		reverse := dir == dirReverse

		if limit != -1 && typ == rangeRank {
			c.Reply.Error("ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX")
			return
		}
		if withScores && typ == rangeLex {
			c.Reply.Error("ERR syntax error, WITHSCORES not supported in combination with BYLEX")
			return
		}
		if reverse && typ != rangeRank {
			minIdx, maxIdx = maxIdx, minIdx // given as max, min
		}

		var start, end int64
		var sr skiplist.ScoreRange
		var lr skiplist.LexRange
		switch typ {
		case rangeRank:
			var ok bool
			if start, ok = parseLong(c, args[minIdx]); !ok {
				return
			}
			if end, ok = parseLong(c, args[maxIdx]); !ok {
				return
			}
		case rangeScore:
			var ok bool
			if sr, ok = parseScoreRange(args[minIdx], args[maxIdx]); !ok {
				c.Reply.Error(errZScoreRange)
				return
			}
		case rangeLex:
			var ok bool
			if lr, ok = parseLexRange(args[minIdx], args[maxIdx]); !ok {
				c.Reply.Error(errZLexRange)
				return
			}
		}

		z, ok := lookupZSet(c, key, false)
		if !ok {
			return
		}
		var nodes []*skiplist.Node
		if z != nil {
			l := z.List()
			switch typ {
			case rangeRank:
				nodes = rangeByRank(l, start, end, reverse)
			case rangeScore:
				var from *skiplist.Node
				if reverse {
					from = l.LastInRange(sr)
				} else {
					from = l.FirstInRange(sr)
				}
				nodes = rangeWalk(l, from, offset, limit, reverse, func(n *skiplist.Node) bool { return sr.Contains(n.Score) })
			case rangeLex:
				var from *skiplist.Node
				if reverse {
					from = l.LastInLexRange(lr)
				} else {
					from = l.FirstInLexRange(lr)
				}
				nodes = rangeWalk(l, from, offset, limit, reverse, func(n *skiplist.Node) bool { return lr.Contains(n.Member) })
			}
		}

		if store {
			dst := args[1]
			if len(nodes) == 0 {
				c.DB.Delete(dst, c.Now)
				c.Reply.Integer(0)
				return
			}
			out := zsetds.New()
			for _, n := range nodes {
				out.Insert(n.Member, n.Score)
			}
			c.DB.SetKey(dst, db.NewZSet(out), false, c.Now)
			c.Reply.Integer(int64(len(nodes)))
			return
		}
		// RESP3 nests each member with its score: [[m1, s1], [m2, s2]].
		nested := withScores && c.Reply.RESP3()
		if withScores && !nested {
			c.Reply.ArrayHeader(2 * len(nodes))
		} else {
			c.Reply.ArrayHeader(len(nodes))
		}
		for _, n := range nodes {
			if nested {
				c.Reply.ArrayHeader(2)
			}
			c.Reply.BulkString(n.Member)
			if withScores {
				replyDouble(c, n.Score)
			}
		}
	}
}

// rangeByRank returns the nodes at ranks start..end (negative counts from
// the end), counted from the highest score when reverse is set.
func rangeByRank(l *skiplist.List, start, end int64, reverse bool) []*skiplist.Node {
	n := int64(l.Len())
	if start < 0 {
		start += n
	}
	if end < 0 {
		end += n
	}
	start = max(start, 0)
	if start > end || start >= n {
		return nil
	}
	end = min(end, n-1)
	out := make([]*skiplist.Node, 0, end-start+1)
	if reverse {
		for x := l.ByRank(int(n - 1 - start)); len(out) < cap(out); x = x.Prev() {
			out = append(out, x)
		}
	} else {
		for x := l.ByRank(int(start)); len(out) < cap(out); x = x.Next() {
			out = append(out, x)
		}
	}
	return out
}

// rangeWalk returns up to limit nodes (all when negative) in range, from
// the first one in range after skipping offset of them. Like Redis, a
// negative offset gives nothing.
func rangeWalk(l *skiplist.List, from *skiplist.Node, offset, limit int64, reverse bool, in func(*skiplist.Node) bool) []*skiplist.Node {
	if offset < 0 || (offset > 0 && offset >= int64(l.Len())) {
		return nil
	}
	step := (*skiplist.Node).Next
	if reverse {
		step = (*skiplist.Node).Prev
	}
	x := from
	for ; x != nil && offset > 0; offset-- {
		x = step(x)
	}
	var out []*skiplist.Node
	for ; x != nil && limit != 0 && in(x); x = step(x) {
		out = append(out, x)
		limit--
	}
	return out
}

// ZREMRANGEBYRANK key start stop, ZREMRANGEBYSCORE key min max,
// ZREMRANGEBYLEX key min max.
func zremrangeHandler(typ rangeType) Handler {
	return func(c *Ctx, args [][]byte) {
		var start, end int64
		var sr skiplist.ScoreRange
		var lr skiplist.LexRange
		var ok bool
		switch typ {
		case rangeRank:
			if start, ok = parseLong(c, args[2]); !ok {
				return
			}
			if end, ok = parseLong(c, args[3]); !ok {
				return
			}
		case rangeScore:
			if sr, ok = parseScoreRange(args[2], args[3]); !ok {
				c.Reply.Error(errZScoreRange)
				return
			}
		case rangeLex:
			if lr, ok = parseLexRange(args[2], args[3]); !ok {
				c.Reply.Error(errZLexRange)
				return
			}
		}
		z, ok := lookupZSet(c, args[1], true)
		if !ok {
			return
		}
		if z == nil {
			c.Reply.Integer(0)
			return
		}
		var removed int
		switch typ {
		case rangeRank:
			n := int64(z.Len())
			if start < 0 {
				start += n
			}
			if end < 0 {
				end += n
			}
			start = max(start, 0)
			if start > end || start >= n {
				c.Reply.Integer(0)
				return
			}
			removed = z.DeleteRangeByRank(int(start), int(min(end, n-1)))
		case rangeScore:
			removed = z.DeleteRangeByScore(sr)
		case rangeLex:
			removed = z.DeleteRangeByLex(lr)
		}
		c.Changed(args[1], int(removed))
		deleteIfEmptyZSet(c, args[1], z)
		c.Reply.Integer(int64(removed))
	}
}

// ZPOPMIN / ZPOPMAX key [count]: a flat member, score, member, score ...
// array, empty when the key is missing.
func zpopHandler(fromMax bool) Handler {
	return func(c *Ctx, args [][]byte) {
		if len(args) > 3 {
			c.Reply.Error(ErrSyntax)
			return
		}
		count := int64(1)
		if len(args) == 3 {
			var ok bool
			if count, ok = parseNonNegative(c, args[2], errMustBePositive); !ok {
				return
			}
		}
		// The type is checked before a count of 0 returns, as in Redis 7.4.
		z, ok := lookupZSet(c, args[1], true)
		if !ok {
			return
		}
		if z == nil || count == 0 {
			c.Reply.ArrayHeader(0)
			return
		}
		n := min(count, int64(z.Len()))
		// With a count, RESP3 nests [member, score] pairs; without one
		// the reply stays a flat pair.
		nested := len(args) == 3 && c.Reply.RESP3()
		if nested {
			c.Reply.ArrayHeader(int(n))
		} else {
			c.Reply.ArrayHeader(int(2 * n))
		}
		l := z.List()
		for range n {
			x := l.First()
			if fromMax {
				x = l.Last()
			}
			member, score := x.Member, x.Score
			if nested {
				c.Reply.ArrayHeader(2)
			}
			c.Reply.BulkString(member)
			replyDouble(c, score)
			z.Remove([]byte(member))
		}
		c.Changed(args[1], int(n))
		deleteIfEmptyZSet(c, args[1], z)
	}
}
