package command

import (
	"math"
	"strconv"

	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// String commands. Replies and error messages follow Redis 7.4.

func registerString(r *Registry) {
	w, ro := FlagWrite, FlagReadOnly
	key1 := func(c *Command) *Command { c.FirstKey, c.LastKey, c.Step = 1, 1, 1; return c }
	r.Register(key1(&Command{Name: "get", Arity: 2, Flags: ro | FlagFast, Handler: get}))
	r.Register(key1(&Command{Name: "set", Arity: -3, Flags: w | FlagDenyOOM, Handler: set}))
	r.Register(key1(&Command{Name: "setnx", Arity: 3, Flags: w | FlagDenyOOM | FlagFast, Handler: setnx}))
	r.Register(key1(&Command{Name: "setex", Arity: 4, Flags: w | FlagDenyOOM, Handler: setex}))
	r.Register(key1(&Command{Name: "psetex", Arity: 4, Flags: w | FlagDenyOOM, Handler: setex}))
	r.Register(key1(&Command{Name: "getdel", Arity: 2, Flags: w | FlagFast, Handler: getdel}))
	r.Register(key1(&Command{Name: "getex", Arity: -2, Flags: w | FlagFast, Handler: getex}))
	r.Register(&Command{Name: "mset", Arity: -3, Flags: w | FlagDenyOOM, Handler: mset, FirstKey: 1, LastKey: -1, Step: 2})
	r.Register(&Command{Name: "msetnx", Arity: -3, Flags: w | FlagDenyOOM, Handler: msetnx, FirstKey: 1, LastKey: -1, Step: 2})
	r.Register(&Command{Name: "mget", Arity: -2, Flags: ro | FlagFast, Handler: mget, FirstKey: 1, LastKey: -1, Step: 1})
	r.Register(key1(&Command{Name: "incr", Arity: 2, Flags: w | FlagDenyOOM | FlagFast, Handler: incr}))
	r.Register(key1(&Command{Name: "decr", Arity: 2, Flags: w | FlagDenyOOM | FlagFast, Handler: incr}))
	r.Register(key1(&Command{Name: "incrby", Arity: 3, Flags: w | FlagDenyOOM | FlagFast, Handler: incrby}))
	r.Register(key1(&Command{Name: "decrby", Arity: 3, Flags: w | FlagDenyOOM | FlagFast, Handler: incrby}))
	r.Register(key1(&Command{Name: "incrbyfloat", Arity: 3, Flags: w | FlagDenyOOM | FlagFast, Handler: incrbyfloat}))
	r.Register(key1(&Command{Name: "append", Arity: 3, Flags: w | FlagDenyOOM | FlagFast, Handler: appendCmd}))
	r.Register(key1(&Command{Name: "strlen", Arity: 2, Flags: ro | FlagFast, Handler: strlen}))
	r.Register(key1(&Command{Name: "getrange", Arity: 4, Flags: ro, Handler: getrange}))
	r.Register(key1(&Command{Name: "setrange", Arity: 4, Flags: w | FlagDenyOOM, Handler: setrange}))
}

// lookupString returns the string at key (nil if missing). If the key holds
// another type it replies WRONGTYPE and returns ok=false.
func lookupString(c *Ctx, key []byte, write bool) (o *db.Object, ok bool) {
	if write {
		o = c.DB.LookupWrite(key, c.Now)
	} else {
		o = c.DB.LookupRead(key, c.Now)
	}
	if o != nil && o.Type != db.TypeString {
		c.Reply.Error(ErrWrongType)
		return nil, false
	}
	return o, true
}

// GET key
func get(c *Ctx, args [][]byte) {
	o, ok := lookupString(c, args[1], false)
	if !ok {
		return
	}
	if o == nil {
		c.Reply.NullBulk()
		return
	}
	c.Reply.Bulk(o.Bytes())
}

// Options shared by SET and GETEX, with Redis' compatibility rules.
const (
	optNX = 1 << iota
	optXX
	optGET
	optKeepTTL
	optPersist
	optEX
	optPX
	optEXAT
	optPXAT

	optExpire = optEX | optPX | optEXAT | optPXAT
)

type stringOpts struct {
	flags  int
	expire []byte // argument of EX/PX/EXAT/PXAT
}

// parseStringOpts parses SET (forGetEx=false) or GETEX options. Like Redis,
// an option may repeat (the last value wins) but may not be combined with
// a conflicting one.
func parseStringOpts(args [][]byte, forGetEx bool) (stringOpts, bool) {
	var o stringOpts
	for j := 0; j < len(args); j++ {
		a := args[j]
		hasNext := j+1 < len(args)
		expireOK := o.flags&(optKeepTTL|optPersist) == 0
		switch {
		case !forGetEx && equalFold(a, "nx") && o.flags&optXX == 0:
			o.flags |= optNX
		case !forGetEx && equalFold(a, "xx") && o.flags&optNX == 0:
			o.flags |= optXX
		case !forGetEx && equalFold(a, "get"):
			o.flags |= optGET
		case !forGetEx && equalFold(a, "keepttl") && o.flags&(optPersist|optExpire) == 0:
			o.flags |= optKeepTTL
		case forGetEx && equalFold(a, "persist") && o.flags&(optKeepTTL|optExpire) == 0:
			o.flags |= optPersist
		case equalFold(a, "ex") && expireOK && o.flags&(optExpire&^optEX) == 0 && hasNext:
			o.flags |= optEX
			o.expire = args[j+1]
			j++
		case equalFold(a, "px") && expireOK && o.flags&(optExpire&^optPX) == 0 && hasNext:
			o.flags |= optPX
			o.expire = args[j+1]
			j++
		case equalFold(a, "exat") && expireOK && o.flags&(optExpire&^optEXAT) == 0 && hasNext:
			o.flags |= optEXAT
			o.expire = args[j+1]
			j++
		case equalFold(a, "pxat") && expireOK && o.flags&(optExpire&^optPXAT) == 0 && hasNext:
			o.flags |= optPXAT
			o.expire = args[j+1]
			j++
		default:
			return o, false
		}
	}
	return o, true
}

// expireAt converts an EX/PX/EXAT/PXAT argument to an absolute unix time in
// ms, replying with Redis' error on failure (getExpireMillisecondsOrReply).
func expireAt(c *Ctx, arg []byte, flags int, cmdName string) (int64, bool) {
	ms, ok := ParseInt(arg)
	if !ok {
		c.Reply.Error(ErrNotInteger)
		return 0, false
	}
	seconds := flags&(optEX|optEXAT) != 0
	if ms <= 0 || (seconds && ms > math.MaxInt64/1000) {
		c.Reply.Error(invalidExpireTime(cmdName))
		return 0, false
	}
	if seconds {
		ms *= 1000
	}
	if flags&(optEX|optPX) != 0 {
		ms += c.Now // may wrap negative on overflow: rejected below, as in Redis
	}
	if ms <= 0 {
		c.Reply.Error(invalidExpireTime(cmdName))
		return 0, false
	}
	return ms, true
}

func invalidExpireTime(cmdName string) string {
	return "ERR invalid expire time in '" + cmdName + "' command"
}

// SET key value [NX | XX] [GET] [EX seconds | PX ms | EXAT ts | PXAT ms-ts | KEEPTTL]
func set(c *Ctx, args [][]byte) {
	o, ok := parseStringOpts(args[3:], false)
	if !ok {
		c.Reply.Error(ErrSyntax)
		return
	}
	var when int64
	if o.flags&optExpire != 0 {
		if when, ok = expireAt(c, o.expire, o.flags, "set"); !ok {
			return
		}
	}
	setGeneric(c, args[1], args[2], o.flags, when)
}

// setGeneric is Redis' setGenericCommand. when is used if flags has an
// expire option.
func setGeneric(c *Ctx, key, val []byte, flags int, when int64) {
	var old *db.Object
	if flags&optGET != 0 {
		var ok bool
		if old, ok = lookupString(c, key, false); !ok {
			return // WRONGTYPE: nothing is set
		}
	}
	found := c.DB.LookupWrite(key, c.Now) != nil
	if (flags&optNX != 0 && found) || (flags&optXX != 0 && !found) {
		replyOldValue(c, flags, old)
		return
	}
	hasExpire := flags&optExpire != 0
	c.DB.SetKey(key, db.NewString(val), flags&optKeepTTL != 0 || hasExpire, c.Now)
	if hasExpire {
		c.DB.SetExpire(key, when)
		// EX/PX are relative to this server's clock: propagate the
		// absolute time, so a replay later or elsewhere ends the same.
		c.Propagate(bulk("SET"), key, val, bulk("PXAT"), bulkInt(when))
	}
	if flags&optGET != 0 {
		replyOldValue(c, flags, old)
		return
	}
	c.Reply.OK()
}

func replyOldValue(c *Ctx, flags int, old *db.Object) {
	if flags&optGET == 0 || old == nil {
		c.Reply.NullBulk()
		return
	}
	c.Reply.Bulk(old.Bytes())
}

// SETNX key value
func setnx(c *Ctx, args [][]byte) {
	if c.DB.LookupWrite(args[1], c.Now) != nil {
		c.Reply.Integer(0)
		return
	}
	c.DB.SetKey(args[1], db.NewString(args[2]), false, c.Now)
	c.Reply.Integer(1)
}

// SETEX key seconds value / PSETEX key milliseconds value
func setex(c *Ctx, args [][]byte) {
	flags, name := optEX, "setex"
	if equalFold(args[0], "psetex") {
		flags, name = optPX, "psetex"
	}
	when, ok := expireAt(c, args[2], flags, name)
	if !ok {
		return
	}
	setGeneric(c, args[1], args[3], flags, when)
}

// GETDEL key
func getdel(c *Ctx, args [][]byte) {
	o, ok := lookupString(c, args[1], false)
	if !ok {
		return
	}
	if o == nil {
		c.Reply.NullBulk()
		return
	}
	c.Reply.Bulk(o.Bytes())
	c.DB.Delete(args[1], c.Now)
	c.Propagate(bulk("DEL"), args[1])
}

// GETEX key [EX seconds | PX ms | EXAT ts | PXAT ms-ts | PERSIST]
func getex(c *Ctx, args [][]byte) {
	o, ok := parseStringOpts(args[2:], true)
	if !ok {
		c.Reply.Error(ErrSyntax)
		return
	}
	// Redis looks the key up before it validates the expire time: GETEX on
	// a missing key replies nil even with an invalid time.
	obj, ok := lookupString(c, args[1], false)
	if !ok {
		return
	}
	if obj == nil {
		c.Reply.NullBulk()
		return
	}
	var when int64
	if o.flags&optExpire != 0 {
		if when, ok = expireAt(c, o.expire, o.flags, "getex"); !ok {
			return
		}
	}
	c.Reply.Bulk(obj.Bytes())
	switch {
	case o.flags&optExpire != 0 && when <= c.Now && c.Keyspace.ExpiresKeys():
		c.DB.Delete(args[1], c.Now) // already expired: delete now
		c.Propagate(bulk("DEL"), args[1])
	case o.flags&optExpire != 0:
		c.DB.SetExpire(args[1], when)
		c.Propagate(bulk("PEXPIREAT"), args[1], bulkInt(when))
	case o.flags&optPersist != 0:
		if c.DB.Persist(args[1]) {
			c.Propagate(bulk("PERSIST"), args[1])
		}
	}
}

// MSET key value [key value ...]: overwrites any type and clears TTLs.
func mset(c *Ctx, args [][]byte) {
	if len(args)%2 == 0 {
		c.Reply.Error(WrongArityError("mset"))
		return
	}
	for j := 1; j < len(args); j += 2 {
		c.DB.SetKey(args[j], db.NewString(args[j+1]), false, c.Now)
	}
	c.Reply.OK()
}

// MSETNX key value [key value ...]: all or nothing.
func msetnx(c *Ctx, args [][]byte) {
	if len(args)%2 == 0 {
		c.Reply.Error(WrongArityError("msetnx"))
		return
	}
	for j := 1; j < len(args); j += 2 {
		if c.DB.LookupWrite(args[j], c.Now) != nil {
			c.Reply.Integer(0)
			return
		}
	}
	for j := 1; j < len(args); j += 2 {
		c.DB.SetKey(args[j], db.NewString(args[j+1]), false, c.Now)
	}
	c.Reply.Integer(1)
}

// MGET key [key ...]: a key that is missing or not a string gives nil.
func mget(c *Ctx, args [][]byte) {
	c.Reply.ArrayHeader(len(args) - 1)
	for _, k := range args[1:] {
		o := c.DB.LookupRead(k, c.Now)
		if o == nil || o.Type != db.TypeString {
			c.Reply.NullBulk()
			continue
		}
		c.Reply.Bulk(o.Bytes())
	}
}

// INCR key / DECR key
func incr(c *Ctx, args [][]byte) {
	by := int64(1)
	if equalFold(args[0], "decr") {
		by = -1
	}
	incrDecr(c, args[1], by)
}

// INCRBY key increment / DECRBY key decrement
func incrby(c *Ctx, args [][]byte) {
	by, ok := ParseInt(args[2])
	if !ok {
		c.Reply.Error(ErrNotInteger)
		return
	}
	if equalFold(args[0], "decrby") {
		if by == math.MinInt64 {
			c.Reply.Error("ERR decrement would overflow")
			return
		}
		by = -by
	}
	incrDecr(c, args[1], by)
}

// incrDecr adds by to the integer at key. The TTL is kept, as in Redis.
func incrDecr(c *Ctx, key []byte, by int64) {
	o, ok := lookupString(c, key, true)
	if !ok {
		return
	}
	var cur int64
	if o != nil {
		if cur, ok = ParseInt(o.Bytes()); !ok {
			c.Reply.Error(ErrNotInteger)
			return
		}
	}
	if (by < 0 && cur < 0 && by < math.MinInt64-cur) || (by > 0 && cur > 0 && by > math.MaxInt64-cur) {
		c.Reply.Error("ERR increment or decrement would overflow")
		return
	}
	n := cur + by
	c.DB.SetKey(key, db.NewString(strconv.AppendInt(nil, n, 10)), true, c.Now)
	c.Reply.Integer(n)
}

// INCRBYFLOAT key increment, computed in 80-bit long double precision like
// Redis (see longdouble.go). The TTL is kept.
func incrbyfloat(c *Ctx, args [][]byte) {
	o, ok := lookupString(c, args[1], true)
	if !ok {
		return
	}
	cur := newLongDouble()
	if o != nil {
		if cur, ok = parseLongDouble(o.Bytes()); !ok {
			c.Reply.Error(ErrNotFloat)
			return
		}
	}
	inc, ok := parseLongDouble(args[2])
	if !ok {
		c.Reply.Error(ErrNotFloat)
		return
	}
	sum, ok := addLongDouble(cur, inc)
	if !ok {
		c.Reply.Error("ERR increment would produce NaN or Infinity")
		return
	}
	s := formatLongDouble(sum)
	c.DB.SetKey(args[1], db.NewString(s), true, c.Now)
	c.Reply.Bulk(s)
	// Propagate the result, not the increment: float formatting must not
	// be redone on another machine or version.
	c.Propagate(bulk("SET"), args[1], s, bulk("KEEPTTL"))
}

// APPEND key value
func appendCmd(c *Ctx, args [][]byte) {
	o, ok := lookupString(c, args[1], true)
	if !ok {
		return
	}
	if o == nil {
		c.DB.SetKey(args[1], db.NewString(args[2]), false, c.Now)
		c.Reply.Integer(int64(len(args[2])))
		return
	}
	cur := o.Bytes()
	if int64(len(cur))+int64(len(args[2])) > MaxStringLen {
		c.Reply.Error(ErrStringTooLarge)
		return
	}
	o.Value = append(cur, args[2]...) // writes past len(cur) only: a snapshot holding cur still sees it whole
	c.Changed(args[1], 1)
	c.Reply.Integer(int64(len(cur) + len(args[2])))
}

// STRLEN key
func strlen(c *Ctx, args [][]byte) {
	o, ok := lookupString(c, args[1], false)
	if !ok {
		return
	}
	if o == nil {
		c.Reply.Integer(0)
		return
	}
	c.Reply.Integer(int64(len(o.Bytes())))
}

// GETRANGE key start end, with Redis 7.4's index rules.
func getrange(c *Ctx, args [][]byte) {
	start, ok1 := ParseInt(args[2])
	end, ok2 := ParseInt(args[3])
	if !ok1 || !ok2 {
		c.Reply.Error(ErrNotInteger)
		return
	}
	o, ok := lookupString(c, args[1], false)
	if !ok {
		return
	}
	if o == nil {
		c.Reply.BulkString("")
		return
	}
	s := o.Bytes()
	n := int64(len(s))
	if start < 0 && end < 0 && start > end {
		c.Reply.BulkString("")
		return
	}
	if start < 0 {
		start += n
	}
	if end < 0 {
		end += n
	}
	start, end = max(start, 0), max(end, 0)
	if end >= n {
		end = n - 1
	}
	if start > end || n == 0 {
		c.Reply.BulkString("")
		return
	}
	c.Reply.Bulk(s[start : end+1])
}

// SETRANGE key offset value: overwrite from offset, padding with zero bytes.
func setrange(c *Ctx, args [][]byte) {
	offset, ok := ParseInt(args[2])
	if !ok {
		c.Reply.Error(ErrNotInteger)
		return
	}
	if offset < 0 {
		c.Reply.Error("ERR offset is out of range")
		return
	}
	val := args[3]
	o, ok := lookupString(c, args[1], true)
	if !ok {
		return
	}
	if len(val) == 0 {
		if o == nil {
			c.Reply.Integer(0)
		} else {
			c.Reply.Integer(int64(len(o.Bytes())))
		}
		return
	}
	// Not offset+len(val) > MaxStringLen: the sum could overflow.
	if offset > MaxStringLen-int64(len(val)) {
		c.Reply.Error(ErrStringTooLarge)
		return
	}
	var cur []byte
	if o != nil {
		cur = o.Bytes()
	}
	// Copy on write: string bytes are never modified in place, so a
	// background snapshot (BGSAVE, AOF rewrite) can share them safely.
	out := make([]byte, max(int(offset)+len(val), len(cur)))
	copy(out, cur)
	copy(out[offset:], val)
	if o == nil {
		c.DB.SetKey(args[1], db.NewString(out), false, c.Now)
	} else {
		o.Value = out
		c.Changed(args[1], 1)
	}
	c.Reply.Integer(int64(len(out)))
}
