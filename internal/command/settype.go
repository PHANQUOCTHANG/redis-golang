package command

import (
	"math"
	"slices"

	setds "github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/set"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// Set type commands (SADD ...). Replies, error messages and the order of
// the checks follow Redis 7.4 (t_set.c). A set never exists empty.
// Members come in no particular order, as for a large set in Redis.
//
// The package is imported as setds: "set" is the SET command handler here.

type sets = setds.Set

func registerSet(r *Registry) {
	w, ro, oom, fast := FlagWrite, FlagReadOnly, FlagDenyOOM, FlagFast
	key1 := func(c *Command) *Command { c.FirstKey, c.LastKey, c.Step = 1, 1, 1; return c }
	keys := func(c *Command) *Command { c.FirstKey, c.LastKey, c.Step = 1, -1, 1; return c }
	r.Register(key1(&Command{Name: "sadd", Arity: -3, Flags: w | oom | fast, Handler: sadd}))
	r.Register(key1(&Command{Name: "srem", Arity: -3, Flags: w | fast, Handler: srem}))
	r.Register(key1(&Command{Name: "smembers", Arity: 2, Flags: ro, Handler: smembers}))
	r.Register(key1(&Command{Name: "sismember", Arity: 3, Flags: ro | fast, Handler: sismember}))
	r.Register(key1(&Command{Name: "smismember", Arity: -3, Flags: ro | fast, Handler: smismember}))
	r.Register(key1(&Command{Name: "scard", Arity: 2, Flags: ro | fast, Handler: scard}))
	r.Register(key1(&Command{Name: "spop", Arity: -2, Flags: w | fast, Handler: spop}))
	r.Register(key1(&Command{Name: "srandmember", Arity: -2, Flags: ro, Handler: srandmember}))
	r.Register(&Command{Name: "smove", Arity: 4, Flags: w | fast, Handler: smove, FirstKey: 1, LastKey: 2, Step: 1})
	r.Register(keys(&Command{Name: "sinter", Arity: -2, Flags: ro, Handler: setOpHandler(opInter, false)}))
	r.Register(keys(&Command{Name: "sunion", Arity: -2, Flags: ro, Handler: setOpHandler(opUnion, false)}))
	r.Register(keys(&Command{Name: "sdiff", Arity: -2, Flags: ro, Handler: setOpHandler(opDiff, false)}))
	r.Register(keys(&Command{Name: "sinterstore", Arity: -3, Flags: w | oom, Handler: setOpHandler(opInter, true)}))
	r.Register(keys(&Command{Name: "sunionstore", Arity: -3, Flags: w | oom, Handler: setOpHandler(opUnion, true)}))
	r.Register(keys(&Command{Name: "sdiffstore", Arity: -3, Flags: w | oom, Handler: setOpHandler(opDiff, true)}))
}

// lookupSet returns the set at key (nil if missing). If the key holds
// another type it replies WRONGTYPE and returns ok=false.
func lookupSet(c *Ctx, key []byte, write bool) (*sets, bool) {
	var o *db.Object
	if write {
		o = c.DB.LookupWrite(key, c.Now)
	} else {
		o = c.DB.LookupRead(key, c.Now)
	}
	if o == nil {
		return nil, true
	}
	if o.Type != db.TypeSet {
		c.Reply.Error(ErrWrongType)
		return nil, false
	}
	return o.Set(), true
}

func deleteIfEmptySet(c *Ctx, key []byte, s *sets) {
	if s.Len() == 0 {
		c.DB.Delete(key, c.Now)
	}
}

// replyMembers sends members as an array.
func replyMembers(c *Ctx, members []string) {
	c.Reply.ArrayHeader(len(members))
	for _, m := range members {
		c.Reply.BulkString(m)
	}
}

// replySet sends members as a set (an array in RESP2).
func replySet(c *Ctx, members []string) {
	c.Reply.SetHeader(len(members))
	for _, m := range members {
		c.Reply.BulkString(m)
	}
}

// SADD key member [member ...]
func sadd(c *Ctx, args [][]byte) {
	s, ok := lookupSet(c, args[1], true)
	if !ok {
		return
	}
	if s == nil {
		s = setds.New(len(args) - 2)
		c.DB.SetKey(args[1], db.NewSet(s), false, c.Now)
	}
	added := 0
	for _, m := range args[2:] {
		if s.Add(string(m)) {
			added++
		}
	}
	c.Changed(args[1], added)
	c.Reply.Integer(int64(added))
}

// SREM key member [member ...]
func srem(c *Ctx, args [][]byte) {
	s, ok := lookupSet(c, args[1], true)
	if !ok {
		return
	}
	if s == nil {
		c.Reply.Integer(0)
		return
	}
	removed := 0
	for _, m := range args[2:] {
		if s.Remove(m) {
			removed++
		}
	}
	c.Changed(args[1], removed)
	deleteIfEmptySet(c, args[1], s)
	c.Reply.Integer(int64(removed))
}

// SMEMBERS key
func smembers(c *Ctx, args [][]byte) {
	s, ok := lookupSet(c, args[1], false)
	if !ok {
		return
	}
	if s == nil {
		c.Reply.SetHeader(0)
		return
	}
	replySet(c, s.Members())
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// SISMEMBER key member
func sismember(c *Ctx, args [][]byte) {
	s, ok := lookupSet(c, args[1], false)
	if !ok {
		return
	}
	c.Reply.Integer(boolInt(s != nil && s.Has(args[2])))
}

// SMISMEMBER key member [member ...]
func smismember(c *Ctx, args [][]byte) {
	s, ok := lookupSet(c, args[1], false)
	if !ok {
		return
	}
	c.Reply.ArrayHeader(len(args) - 2)
	for _, m := range args[2:] {
		c.Reply.Integer(boolInt(s != nil && s.Has(m)))
	}
}

// SCARD key
func scard(c *Ctx, args [][]byte) {
	s, ok := lookupSet(c, args[1], false)
	if !ok {
		return
	}
	if s == nil {
		c.Reply.Integer(0)
		return
	}
	c.Reply.Integer(int64(s.Len()))
}

// SPOP key [count]
func spop(c *Ctx, args [][]byte) {
	if len(args) > 3 {
		c.Reply.Error(ErrSyntax)
		return
	}
	if len(args) == 2 {
		s, ok := lookupSet(c, args[1], true)
		if !ok {
			return
		}
		if s == nil {
			c.Reply.NullBulk()
			return
		}
		m := s.PopRandom()
		c.Reply.BulkString(m)
		c.Changed(args[1], 1)
		// The member was picked at random: propagate which one.
		c.Propagate(bulk("SREM"), args[1], []byte(m))
		deleteIfEmptySet(c, args[1], s)
		return
	}
	count, ok := parseNonNegative(c, args[2], errMustBePositive)
	if !ok {
		return
	}
	s, ok := lookupSet(c, args[1], true)
	if !ok {
		return
	}
	if s == nil || count == 0 {
		c.Reply.SetHeader(0)
		return
	}
	if count >= int64(s.Len()) {
		// Everything goes: reply with the whole set and drop the key.
		replySet(c, s.Members())
		c.DB.Delete(args[1], c.Now)
		c.Propagate(bulk("DEL"), args[1])
		return
	}
	c.Reply.SetHeader(int(count))
	srem := make([][]byte, 0, 2+count)
	srem = append(srem, bulk("SREM"), args[1])
	for range count {
		m := s.PopRandom()
		c.Reply.BulkString(m)
		srem = append(srem, []byte(m))
	}
	c.Changed(args[1], int(count))
	c.Propagate(srem...)
}

// SRANDMEMBER key [count]: a positive count gives distinct members, a
// negative one |count| members that may repeat.
func srandmember(c *Ctx, args [][]byte) {
	if len(args) > 3 {
		c.Reply.Error(ErrSyntax)
		return
	}
	if len(args) == 2 {
		s, ok := lookupSet(c, args[1], false)
		if !ok {
			return
		}
		if s == nil {
			c.Reply.NullBulk()
			return
		}
		c.Reply.BulkString(s.Random())
		return
	}
	count, ok := parseLong(c, args[2])
	if !ok {
		return
	}
	if count == math.MinInt64 {
		c.Reply.Error(errLongRange)
		return
	}
	s, ok := lookupSet(c, args[1], false)
	if !ok {
		return
	}
	if s == nil || count == 0 {
		c.Reply.ArrayHeader(0)
		return
	}
	if count < 0 {
		c.Reply.ArrayHeader(int(-count))
		for range -count {
			c.Reply.BulkString(s.Random())
		}
		return
	}
	if count >= int64(s.Len()) {
		replyMembers(c, s.Members())
		return
	}
	replyMembers(c, s.RandomDistinct(int(count)))
}

// SMOVE source destination member
func smove(c *Ctx, args [][]byte) {
	srcObj := c.DB.LookupWrite(args[1], c.Now)
	dstObj := c.DB.LookupWrite(args[2], c.Now)
	if srcObj == nil {
		c.Reply.Integer(0)
		return
	}
	if srcObj.Type != db.TypeSet || (dstObj != nil && dstObj.Type != db.TypeSet) {
		c.Reply.Error(ErrWrongType)
		return
	}
	src := srcObj.Set()
	if srcObj == dstObj {
		c.Reply.Integer(boolInt(src.Has(args[3])))
		return
	}
	if !src.Remove(args[3]) {
		c.Reply.Integer(0)
		return
	}
	deleteIfEmptySet(c, args[1], src)
	if dstObj == nil {
		dstObj = db.NewSet(setds.New(1))
		c.DB.SetKey(args[2], dstObj, false, c.Now)
	}
	c.Changed(args[1], 1)
	// The destination may have the member already: then it did not change,
	// and a client watching it must not lose its transaction.
	if dstObj.Set().Add(string(args[3])) {
		c.Changed(args[2], 1)
	}
	c.Reply.Integer(1)
}

type setOp int

const (
	opInter setOp = iota
	opUnion
	opDiff
)

// SINTER/SUNION/SDIFF key [key ...] and their STORE forms
// (SINTERSTORE destination key [key ...]).
func setOpHandler(op setOp, store bool) Handler {
	return func(c *Ctx, args [][]byte) {
		keys := args[1:]
		var dst []byte
		if store {
			dst, keys = args[1], args[2:]
		}
		// Every key is type-checked before anything is computed; a missing
		// key is an empty set.
		srcs := make([]*sets, len(keys))
		missing := false
		for i, k := range keys {
			s, ok := lookupSet(c, k, store)
			if !ok {
				return
			}
			srcs[i] = s
			missing = missing || s == nil
		}

		var result []string
		switch op {
		case opInter:
			if !missing {
				result = intersect(srcs)
			}
		case opUnion:
			result = union(srcs)
		case opDiff:
			result = difference(srcs)
		}

		if !store {
			replySet(c, result)
			return
		}
		if len(result) == 0 {
			c.DB.Delete(dst, c.Now)
			c.Reply.Integer(0)
			return
		}
		s := setds.New(len(result))
		for _, m := range result {
			s.Add(m)
		}
		c.DB.SetKey(dst, db.NewSet(s), false, c.Now)
		c.Reply.Integer(int64(s.Len()))
	}
}

// intersect walks the smallest set and keeps the members found in every
// other one, checking the smaller sets first: the cost is
// O(smallest × number of sets), whatever the size of the big ones.
func intersect(srcs []*sets) []string {
	srcs = slices.Clone(srcs)
	slices.SortFunc(srcs, func(a, b *sets) int { return a.Len() - b.Len() })
	var out []string
next:
	for _, m := range srcs[0].Members() {
		for _, s := range srcs[1:] {
			if !s.HasString(m) {
				continue next
			}
		}
		out = append(out, m)
	}
	return out
}

func union(srcs []*sets) []string {
	acc := setds.New(0)
	for _, s := range srcs {
		if s == nil {
			continue
		}
		for _, m := range s.Members() {
			acc.Add(m)
		}
	}
	return acc.Members()
}

// difference returns the members of the first set found in none of the
// others.
func difference(srcs []*sets) []string {
	if srcs[0] == nil {
		return nil
	}
	var out []string
next:
	for _, m := range srcs[0].Members() {
		for _, s := range srcs[1:] {
			if s != nil && s.HasString(m) {
				continue next
			}
		}
		out = append(out, m)
	}
	return out
}
