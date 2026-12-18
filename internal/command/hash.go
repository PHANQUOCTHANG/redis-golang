package command

import (
	"math"
	"strconv"
	"strings"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/dict"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// Hash commands. Replies, error messages and the order of the checks
// follow Redis 7.4 (t_hash.c). A hash never exists empty: HDEL of the last
// field deletes the key.
//
// The hash is a dict (field → value), so HGETALL, HKEYS and HVALS come in
// no particular order, as for a large hash in Redis (small ones keep insertion order
// there; clients must not rely on either).

func registerHash(r *Registry) {
	w, ro, oom, fast := FlagWrite, FlagReadOnly, FlagDenyOOM, FlagFast
	key1 := func(c *Command) *Command { c.FirstKey, c.LastKey, c.Step = 1, 1, 1; return c }
	r.Register(key1(&Command{Name: "hset", Arity: -4, Flags: w | oom | fast, Handler: hset}))
	r.Register(key1(&Command{Name: "hmset", Arity: -4, Flags: w | oom | fast, Handler: hset}))
	r.Register(key1(&Command{Name: "hsetnx", Arity: 4, Flags: w | oom | fast, Handler: hsetnx}))
	r.Register(key1(&Command{Name: "hget", Arity: 3, Flags: ro | fast, Handler: hget}))
	r.Register(key1(&Command{Name: "hmget", Arity: -3, Flags: ro | fast, Handler: hmget}))
	r.Register(key1(&Command{Name: "hdel", Arity: -3, Flags: w | fast, Handler: hdel}))
	r.Register(key1(&Command{Name: "hlen", Arity: 2, Flags: ro | fast, Handler: hlen}))
	r.Register(key1(&Command{Name: "hstrlen", Arity: 3, Flags: ro | fast, Handler: hstrlen}))
	r.Register(key1(&Command{Name: "hexists", Arity: 3, Flags: ro | fast, Handler: hexists}))
	r.Register(key1(&Command{Name: "hgetall", Arity: 2, Flags: ro, Handler: hgetallHandler(true, true)}))
	r.Register(key1(&Command{Name: "hkeys", Arity: 2, Flags: ro, Handler: hgetallHandler(true, false)}))
	r.Register(key1(&Command{Name: "hvals", Arity: 2, Flags: ro, Handler: hgetallHandler(false, true)}))
	r.Register(key1(&Command{Name: "hincrby", Arity: 4, Flags: w | oom | fast, Handler: hincrby}))
	r.Register(key1(&Command{Name: "hincrbyfloat", Arity: 4, Flags: w | oom | fast, Handler: hincrbyfloat}))
}

// lookupHash returns the hash at key (nil if missing). If the key holds
// another type it replies WRONGTYPE and returns ok=false.
func lookupHash(c *Ctx, key []byte, write bool) (*dict.Dict[[]byte], bool) {
	var o *db.Object
	if write {
		o = c.DB.LookupWrite(key, c.Now)
	} else {
		o = c.DB.LookupRead(key, c.Now)
	}
	if o == nil {
		return nil, true
	}
	if o.Type != db.TypeHash {
		c.Reply.Error(ErrWrongType)
		return nil, false
	}
	return o.Hash(), true
}

// lookupOrCreateHash is Redis' hashTypeLookupWriteOrCreate.
func lookupOrCreateHash(c *Ctx, key []byte) (*dict.Dict[[]byte], bool) {
	h, ok := lookupHash(c, key, true)
	if !ok || h != nil {
		return h, ok
	}
	h = dict.New[[]byte]()
	c.DB.SetKey(key, db.NewHash(h), false, c.Now)
	return h, true
}

// HSET key field value [field value ...] → number of new fields.
// HMSET (deprecated alias) → OK.
func hset(c *Ctx, args [][]byte) {
	if len(args)%2 == 1 {
		c.Reply.Error(WrongArityError(strings.ToLower(string(args[0]))))
		return
	}
	h, ok := lookupOrCreateHash(c, args[1])
	if !ok {
		return
	}
	created := 0
	for i := 2; i < len(args); i += 2 {
		if h.Set(string(args[i]), args[i+1]) {
			created++
		}
	}
	c.Changed(args[1], (len(args)-2)/2)
	if equalFold(args[0], "hmset") {
		c.Reply.OK()
		return
	}
	c.Reply.Integer(int64(created))
}

// HSETNX key field value
func hsetnx(c *Ctx, args [][]byte) {
	h, ok := lookupOrCreateHash(c, args[1])
	if !ok {
		return
	}
	if _, exists := h.Get(args[2]); exists {
		c.Reply.Integer(0)
		return
	}
	h.Set(string(args[2]), args[3])
	c.Changed(args[1], 1)
	c.Reply.Integer(1)
}

// HGET key field
func hget(c *Ctx, args [][]byte) {
	h, ok := lookupHash(c, args[1], false)
	if !ok {
		return
	}
	v, exists := h.Get(args[2]) // a nil dict reads as empty
	if !exists {
		c.Reply.NullBulk()
		return
	}
	c.Reply.Bulk(v)
}

// HMGET key field [field ...]
func hmget(c *Ctx, args [][]byte) {
	h, ok := lookupHash(c, args[1], false)
	if !ok {
		return
	}
	c.Reply.ArrayHeader(len(args) - 2)
	for _, f := range args[2:] {
		if v, exists := h.Get(f); exists {
			c.Reply.Bulk(v)
		} else {
			c.Reply.NullBulk()
		}
	}
}

// HDEL key field [field ...]
func hdel(c *Ctx, args [][]byte) {
	h, ok := lookupHash(c, args[1], true)
	if !ok {
		return
	}
	if h == nil {
		c.Reply.Integer(0)
		return
	}
	deleted := 0
	for _, f := range args[2:] {
		if h.Delete(f) {
			deleted++
		}
	}
	c.Changed(args[1], deleted)
	if h.Len() == 0 {
		c.DB.Delete(args[1], c.Now)
	}
	c.Reply.Integer(int64(deleted))
}

// HLEN key
func hlen(c *Ctx, args [][]byte) {
	if h, ok := lookupHash(c, args[1], false); ok {
		c.Reply.Integer(int64(h.Len()))
	}
}

// HSTRLEN key field
func hstrlen(c *Ctx, args [][]byte) {
	if h, ok := lookupHash(c, args[1], false); ok {
		v, _ := h.Get(args[2])
		c.Reply.Integer(int64(len(v)))
	}
}

// HEXISTS key field
func hexists(c *Ctx, args [][]byte) {
	h, ok := lookupHash(c, args[1], false)
	if !ok {
		return
	}
	if _, exists := h.Get(args[2]); exists {
		c.Reply.Integer(1)
	} else {
		c.Reply.Integer(0)
	}
}

// HGETALL key (fields and values), HKEYS key, HVALS key.
func hgetallHandler(fields, values bool) Handler {
	return func(c *Ctx, args [][]byte) {
		h, ok := lookupHash(c, args[1], false)
		if !ok {
			return
		}
		if fields && values {
			c.Reply.MapHeader(h.Len())
		} else {
			c.Reply.ArrayHeader(h.Len())
		}
		h.ForEach(func(f string, v []byte) bool {
			if fields {
				c.Reply.BulkString(f)
			}
			if values {
				c.Reply.Bulk(v)
			}
			return true
		})
	}
}

// HINCRBY key field increment
func hincrby(c *Ctx, args [][]byte) {
	incr, ok := ParseInt(args[3])
	if !ok {
		c.Reply.Error(ErrNotInteger)
		return
	}
	h, ok := lookupOrCreateHash(c, args[1])
	if !ok {
		return
	}
	var cur int64
	if v, exists := h.Get(args[2]); exists {
		if cur, ok = ParseInt(v); !ok {
			c.Reply.Error("ERR hash value is not an integer")
			return
		}
	}
	if (incr < 0 && cur < 0 && incr < math.MinInt64-cur) ||
		(incr > 0 && cur > 0 && incr > math.MaxInt64-cur) {
		c.Reply.Error("ERR increment or decrement would overflow")
		return
	}
	cur += incr
	h.Set(string(args[2]), strconv.AppendInt(nil, cur, 10))
	c.Changed(args[1], 1)
	c.Reply.Integer(cur)
}

// HINCRBYFLOAT key field increment
func hincrbyfloat(c *Ctx, args [][]byte) {
	incr, ok := parseLongDouble(args[3])
	if !ok {
		c.Reply.Error(ErrNotFloat)
		return
	}
	if incr.IsInf() {
		c.Reply.Error("ERR value is NaN or Infinity")
		return
	}
	h, ok := lookupOrCreateHash(c, args[1])
	if !ok {
		return
	}
	cur := newLongDouble()
	if v, exists := h.Get(args[2]); exists {
		if cur, ok = parseLongDouble(v); !ok {
			c.Reply.Error("ERR hash value is not a float")
			return
		}
	}
	sum, ok := addLongDouble(cur, incr)
	if !ok {
		c.Reply.Error("ERR increment would produce NaN or Infinity")
		return
	}
	s := formatLongDouble(sum)
	h.Set(string(args[2]), s)
	c.Changed(args[1], 1)
	c.Reply.Bulk(s)
	c.Propagate(bulk("HSET"), args[1], args[2], s) // the result, as INCRBYFLOAT
}
