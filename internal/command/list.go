package command

import (
	"bytes"
	"math"
	"strings"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/quicklist"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// List commands. Replies, error messages and the order of the checks
// follow Redis 7.4 (t_list.c). A list never exists empty: the command that
// removes the last element deletes the key.

const (
	errMustBePositive = "ERR value is out of range, must be positive"
	errIndexRange     = "ERR index out of range"
)

func registerList(r *Registry) {
	w, ro, oom, fast := FlagWrite, FlagReadOnly, FlagDenyOOM, FlagFast
	key1 := func(c *Command) *Command { c.FirstKey, c.LastKey, c.Step = 1, 1, 1; return c }
	key2 := func(c *Command) *Command { c.FirstKey, c.LastKey, c.Step = 1, 2, 1; return c }
	r.Register(key1(&Command{Name: "lpush", Arity: -3, Flags: w | oom | fast, Handler: pushHandler(true, false)}))
	r.Register(key1(&Command{Name: "rpush", Arity: -3, Flags: w | oom | fast, Handler: pushHandler(false, false)}))
	r.Register(key1(&Command{Name: "lpushx", Arity: -3, Flags: w | oom | fast, Handler: pushHandler(true, true)}))
	r.Register(key1(&Command{Name: "rpushx", Arity: -3, Flags: w | oom | fast, Handler: pushHandler(false, true)}))
	r.Register(key1(&Command{Name: "lpop", Arity: -2, Flags: w | fast, Handler: popHandler(true)}))
	r.Register(key1(&Command{Name: "rpop", Arity: -2, Flags: w | fast, Handler: popHandler(false)}))
	r.Register(key1(&Command{Name: "llen", Arity: 2, Flags: ro | fast, Handler: llen}))
	r.Register(key1(&Command{Name: "lindex", Arity: 3, Flags: ro, Handler: lindex}))
	r.Register(key1(&Command{Name: "lset", Arity: 4, Flags: w | oom, Handler: lset}))
	r.Register(key1(&Command{Name: "lrange", Arity: 4, Flags: ro, Handler: lrange}))
	r.Register(key1(&Command{Name: "ltrim", Arity: 4, Flags: w, Handler: ltrim}))
	r.Register(key1(&Command{Name: "lrem", Arity: 4, Flags: w, Handler: lrem}))
	r.Register(key1(&Command{Name: "linsert", Arity: 5, Flags: w | oom, Handler: linsert}))
	r.Register(key1(&Command{Name: "lpos", Arity: -3, Flags: ro, Handler: lpos}))
	r.Register(key2(&Command{Name: "lmove", Arity: 5, Flags: w | oom, Handler: lmove}))
	r.Register(key2(&Command{Name: "rpoplpush", Arity: 3, Flags: w | oom, Handler: rpoplpush}))
}

// lookupList returns the list at key (nil if missing). If the key holds
// another type it replies WRONGTYPE and returns ok=false.
func lookupList(c *Ctx, key []byte, write bool) (*quicklist.List, bool) {
	var o *db.Object
	if write {
		o = c.DB.LookupWrite(key, c.Now)
	} else {
		o = c.DB.LookupRead(key, c.Now)
	}
	if o == nil {
		return nil, true
	}
	if o.Type != db.TypeList {
		c.Reply.Error(ErrWrongType)
		return nil, false
	}
	return o.List(), true
}

// parseLong parses an integer argument, replying with Redis'
// getLongFromObjectOrReply error on failure.
func parseLong(c *Ctx, b []byte) (int64, bool) {
	n, ok := ParseInt(b)
	if !ok {
		c.Reply.Error(ErrNotInteger)
	}
	return n, ok
}

// parseNonNegative is Redis' getPositiveLongFromObjectOrReply: msg is the
// error for a negative value and also for one that is not an integer.
func parseNonNegative(c *Ctx, b []byte, msg string) (int64, bool) {
	n, ok := ParseInt(b)
	if !ok || n < 0 {
		c.Reply.Error(msg)
		return 0, false
	}
	return n, true
}

// deleteIfEmpty removes key when its list has no element left.
func deleteIfEmpty(c *Ctx, key []byte, l *quicklist.List) {
	if l.Len() == 0 {
		c.DB.Delete(key, c.Now)
	}
}

// LPUSH/RPUSH key element [element ...], LPUSHX/RPUSHX (only if key exists).
func pushHandler(front, onlyExisting bool) Handler {
	return func(c *Ctx, args [][]byte) {
		l, ok := lookupList(c, args[1], true)
		if !ok {
			return
		}
		if l == nil {
			if onlyExisting {
				c.Reply.Integer(0)
				return
			}
			l = quicklist.New()
			c.DB.SetKey(args[1], db.NewList(l), false, c.Now)
		}
		for _, v := range args[2:] {
			if front {
				l.PushFront(v)
			} else {
				l.PushBack(v)
			}
		}
		c.Changed(args[1], len(args)-2)
		c.Reply.Integer(int64(l.Len()))
	}
}

func pop(l *quicklist.List, front bool) []byte {
	var v []byte
	if front {
		v, _ = l.PopFront()
	} else {
		v, _ = l.PopBack()
	}
	return v
}

// LPOP/RPOP key [count]
func popHandler(front bool) Handler {
	return func(c *Ctx, args [][]byte) {
		if len(args) > 3 {
			c.Reply.Error(WrongArityError(strings.ToLower(string(args[0]))))
			return
		}
		hasCount := len(args) == 3
		var count int64
		if hasCount {
			var ok bool
			if count, ok = parseNonNegative(c, args[2], errMustBePositive); !ok {
				return
			}
		}
		l, ok := lookupList(c, args[1], true)
		if !ok {
			return
		}
		if l == nil {
			if hasCount {
				c.Reply.NullArray()
			} else {
				c.Reply.NullBulk()
			}
			return
		}
		if !hasCount {
			c.Reply.Bulk(pop(l, front))
			c.Changed(args[1], 1)
			deleteIfEmpty(c, args[1], l)
			return
		}
		n := int(min(count, int64(l.Len())))
		c.Reply.ArrayHeader(n)
		for range n {
			c.Reply.Bulk(pop(l, front))
		}
		c.Changed(args[1], n)
		deleteIfEmpty(c, args[1], l)
	}
}

// LLEN key
func llen(c *Ctx, args [][]byte) {
	l, ok := lookupList(c, args[1], false)
	if !ok {
		return
	}
	if l == nil {
		c.Reply.Integer(0)
		return
	}
	c.Reply.Integer(int64(l.Len()))
}

// normIndex turns a possibly negative index into a position, ok=false if
// it falls outside the list.
func normIndex(i int64, n int) (int, bool) {
	if i < 0 {
		i += int64(n)
	}
	if i < 0 || i >= int64(n) {
		return 0, false
	}
	return int(i), true
}

// LINDEX key index
func lindex(c *Ctx, args [][]byte) {
	l, ok := lookupList(c, args[1], false)
	if !ok {
		return
	}
	if l == nil {
		c.Reply.NullBulk()
		return
	}
	i, ok := parseLong(c, args[2])
	if !ok {
		return
	}
	p, ok := normIndex(i, l.Len())
	if !ok {
		c.Reply.NullBulk()
		return
	}
	c.Reply.Bulk(l.Index(p))
}

// LSET key index element
func lset(c *Ctx, args [][]byte) {
	l, ok := lookupList(c, args[1], true)
	if !ok {
		return
	}
	if l == nil {
		c.Reply.Error(ErrNoSuchKey)
		return
	}
	i, ok := parseLong(c, args[2])
	if !ok {
		return
	}
	p, ok := normIndex(i, l.Len())
	if !ok {
		c.Reply.Error(errIndexRange)
		return
	}
	l.Set(p, args[3])
	c.Changed(args[1], 1)
	c.Reply.OK()
}

// clampRange converts LRANGE/LTRIM indexes (inclusive, possibly negative)
// to positions 0 ≤ start ≤ stop < n; empty=true if the range is empty.
func clampRange(start, stop int64, n int) (int, int, bool) {
	ln := int64(n)
	if start < 0 {
		start += ln
	}
	if stop < 0 {
		stop += ln
	}
	start = max(start, 0)
	if start > stop || start >= ln {
		return 0, 0, true
	}
	stop = min(stop, ln-1)
	return int(start), int(stop), false
}

// LRANGE key start stop
func lrange(c *Ctx, args [][]byte) {
	start, ok := parseLong(c, args[2])
	if !ok {
		return
	}
	stop, ok := parseLong(c, args[3])
	if !ok {
		return
	}
	l, ok := lookupList(c, args[1], false)
	if !ok {
		return
	}
	if l == nil {
		c.Reply.ArrayHeader(0)
		return
	}
	from, to, empty := clampRange(start, stop, l.Len())
	if empty {
		c.Reply.ArrayHeader(0)
		return
	}
	c.Reply.ArrayHeader(to - from + 1)
	it := l.Iter(from, false)
	for range to - from + 1 {
		v, _ := it.Next()
		c.Reply.Bulk(v)
	}
}

// LTRIM key start stop
func ltrim(c *Ctx, args [][]byte) {
	start, ok := parseLong(c, args[2])
	if !ok {
		return
	}
	stop, ok := parseLong(c, args[3])
	if !ok {
		return
	}
	l, ok := lookupList(c, args[1], true)
	if !ok {
		return
	}
	if l == nil {
		c.Reply.OK()
		return
	}
	before := l.Len()
	from, to, empty := clampRange(start, stop, l.Len())
	if empty {
		l.Clear()
	} else {
		l.Trim(from, to)
	}
	if removed := before - l.Len(); removed > 0 {
		c.Changed(args[1], removed)
	} else {
		c.DB.Touch(args[1]) // Redis counts it as a change for WATCH even so
	}
	deleteIfEmpty(c, args[1], l)
	c.Reply.OK()
}

// LREM key count element: count > 0 removes from the head, < 0 from the
// tail, 0 removes every occurrence.
func lrem(c *Ctx, args [][]byte) {
	count, ok := parseLong(c, args[2])
	if !ok {
		return
	}
	if count == math.MinInt64 { // it has no opposite
		c.Reply.Error(errLongRange)
		return
	}
	l, ok := lookupList(c, args[1], true)
	if !ok {
		return
	}
	if l == nil {
		c.Reply.Integer(0)
		return
	}
	elem := args[3]
	limit := 0
	switch {
	case count > 0:
		limit = int(min(count, math.MaxInt))
	case count < 0:
		limit = int(min(-uint64(count), math.MaxInt)) // -MinInt64 does not fit an int64
	}
	removed := l.RemoveFunc(func(v []byte) bool { return bytes.Equal(v, elem) }, limit, count < 0)
	c.Changed(args[1], removed)
	deleteIfEmpty(c, args[1], l)
	c.Reply.Integer(int64(removed))
}

// LINSERT key BEFORE|AFTER pivot element
func linsert(c *Ctx, args [][]byte) {
	var after bool
	switch {
	case equalFold(args[2], "after"):
		after = true
	case equalFold(args[2], "before"):
	default:
		c.Reply.Error(ErrSyntax)
		return
	}
	l, ok := lookupList(c, args[1], true)
	if !ok {
		return
	}
	if l == nil {
		c.Reply.Integer(0)
		return
	}
	it := l.Iter(0, false)
	for i := 0; ; i++ {
		v, ok := it.Next()
		if !ok {
			c.Reply.Integer(-1)
			return
		}
		if bytes.Equal(v, args[3]) {
			if after {
				i++
			}
			l.Insert(i, args[4])
			c.Changed(args[1], 1)
			c.Reply.Integer(int64(l.Len()))
			return
		}
	}
}

// LPOS key element [RANK rank] [COUNT num-matches] [MAXLEN len]
func lpos(c *Ctx, args [][]byte) {
	rank, count, maxlen := int64(1), int64(-1), int64(0)
	for j := 3; j < len(args); j++ {
		more := j+1 < len(args)
		var ok bool
		switch {
		case equalFold(args[j], "rank") && more:
			j++
			if rank, ok = parseLong(c, args[j]); !ok {
				return
			}
			if rank == math.MinInt64 {
				c.Reply.Error(errLongRange)
				return
			}
			if rank == 0 {
				c.Reply.Error("ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list")
				return
			}
		case equalFold(args[j], "count") && more:
			j++
			if count, ok = parseNonNegative(c, args[j], "ERR COUNT can't be negative"); !ok {
				return
			}
		case equalFold(args[j], "maxlen") && more:
			j++
			if maxlen, ok = parseNonNegative(c, args[j], "ERR MAXLEN can't be negative"); !ok {
				return
			}
		default:
			c.Reply.Error(ErrSyntax)
			return
		}
	}
	l, ok := lookupList(c, args[1], false)
	if !ok {
		return
	}
	if l == nil {
		if count != -1 {
			c.Reply.ArrayHeader(0)
		} else {
			c.Reply.NullBulk()
		}
		return
	}

	reverse := rank < 0
	if reverse {
		rank = -rank
	}
	n := l.Len()
	start := 0
	if reverse {
		start = n - 1
	}
	var found []int64
	it := l.Iter(start, reverse)
	matches := int64(0)
	for i := int64(0); maxlen == 0 || i < maxlen; i++ {
		v, ok := it.Next()
		if !ok {
			break
		}
		if !bytes.Equal(v, args[2]) {
			continue
		}
		matches++
		if matches < rank {
			continue
		}
		pos := i
		if reverse {
			pos = int64(n) - 1 - i
		}
		found = append(found, pos)
		if count == -1 || (count > 0 && int64(len(found)) >= count) {
			break
		}
	}

	if count == -1 {
		if len(found) == 0 {
			c.Reply.NullBulk()
		} else {
			c.Reply.Integer(found[0])
		}
		return
	}
	c.Reply.ArrayHeader(len(found))
	for _, p := range found {
		c.Reply.Integer(p)
	}
}

// parseSide parses LEFT or RIGHT (LMOVE), front=true for LEFT.
func parseSide(b []byte) (front, ok bool) {
	switch {
	case equalFold(b, "left"):
		return true, true
	case equalFold(b, "right"):
		return false, true
	}
	return false, false
}

// LMOVE source destination LEFT|RIGHT LEFT|RIGHT
func lmove(c *Ctx, args [][]byte) {
	from, ok1 := parseSide(args[3])
	to, ok2 := parseSide(args[4])
	if !ok1 || !ok2 {
		c.Reply.Error(ErrSyntax)
		return
	}
	moveGeneric(c, args[1], args[2], from, to)
}

// RPOPLPUSH source destination: LMOVE source destination RIGHT LEFT.
func rpoplpush(c *Ctx, args [][]byte) {
	moveGeneric(c, args[1], args[2], false, true)
}

// moveGeneric is LMOVE; it reports whether an element moved.
func moveGeneric(c *Ctx, srcKey, dstKey []byte, fromFront, toFront bool) bool {
	src, ok := lookupList(c, srcKey, true)
	if !ok {
		return false
	}
	if src == nil {
		c.Reply.NullBulk()
		return false
	}
	// The destination type is checked before anything is popped.
	dst, ok := lookupList(c, dstKey, true)
	if !ok {
		return false
	}
	v := pop(src, fromFront)
	if dst == nil {
		dst = quicklist.New()
		c.DB.SetKey(dstKey, db.NewList(dst), false, c.Now)
	}
	if toFront {
		dst.PushFront(v)
	} else {
		dst.PushBack(v)
	}
	c.Changed(dstKey, 1)
	c.DB.Touch(srcKey)
	deleteIfEmpty(c, srcKey, src)
	c.Reply.Bulk(v)
	return true
}
