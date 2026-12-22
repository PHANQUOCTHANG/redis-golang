package command

import "math"

// TTL commands. Every expire time is stored as an absolute unix time in ms;
// EXPIRE, PEXPIRE and EXPIREAT are converted to it here.

func registerExpire(r *Registry) {
	w, ro := FlagWrite, FlagReadOnly
	reg := func(name string, arity int, flags Flags, h Handler) {
		r.Register(&Command{Name: name, Arity: arity, Flags: flags, Handler: h, FirstKey: 1, LastKey: 1, Step: 1})
	}
	reg("expire", -3, w|FlagFast, expireCmd(false, false))
	reg("pexpire", -3, w|FlagFast, expireCmd(true, false))
	reg("expireat", -3, w|FlagFast, expireCmd(false, true))
	reg("pexpireat", -3, w|FlagFast, expireCmd(true, true))
	reg("ttl", 2, ro|FlagFast, ttlCmd(false, false))
	reg("pttl", 2, ro|FlagFast, ttlCmd(true, false))
	reg("expiretime", 2, ro|FlagFast, ttlCmd(false, true))
	reg("pexpiretime", 2, ro|FlagFast, ttlCmd(true, true))
	reg("persist", 2, w|FlagFast, persist)
}

const (
	expireNX = 1 << iota
	expireXX
	expireGT
	expireLT
)

// expireCmd builds EXPIRE / PEXPIRE / EXPIREAT / PEXPIREAT key time [NX|XX|GT|LT].
func expireCmd(ms, absolute bool) Handler {
	return func(c *Ctx, args [][]byte) {
		flags, ok := parseExpireFlags(c, args[3:])
		if !ok {
			return
		}
		when, ok := ParseInt(args[2])
		if !ok {
			c.Reply.Error(ErrNotInteger)
			return
		}
		name := commandName(args[0])
		// Negative times are allowed (they delete the key); only overflow is an error.
		if !ms {
			if when > math.MaxInt64/1000 || when < math.MinInt64/1000 {
				c.Reply.Error(invalidExpireTime(name))
				return
			}
			when *= 1000
		}
		var base int64
		if !absolute {
			base = c.Now
		}
		if when > math.MaxInt64-base {
			c.Reply.Error(invalidExpireTime(name))
			return
		}
		when += base

		key := args[1]
		if c.DB.LookupWrite(key, c.Now) == nil {
			c.Reply.Integer(0)
			return
		}
		if flags != 0 {
			cur, has := c.DB.Expire(key)
			switch {
			case flags&expireNX != 0 && has,
				flags&expireXX != 0 && !has,
				// No TTL counts as an infinite one: GT always fails, LT passes.
				flags&expireGT != 0 && (!has || when <= cur),
				flags&expireLT != 0 && has && when >= cur:
				c.Reply.Integer(0)
				return
			}
		}
		// While loading or on a replica, a time in the past is stored as is (Redis'
		// checkAlreadyExpired): the key may still be used by the commands
		// that follow in the file.
		if when <= c.Now && c.Keyspace.ExpiresKeys() {
			c.DB.Delete(key, c.Now) // a time in the past deletes the key at once
			c.Propagate(bulk("DEL"), key)
		} else {
			c.DB.SetExpire(key, when)
			// Relative times depend on this server's clock: always
			// propagate the absolute time in ms.
			c.Propagate(bulk("PEXPIREAT"), key, bulkInt(when))
		}
		c.Reply.Integer(1)
	}
}

func parseExpireFlags(c *Ctx, opts [][]byte) (int, bool) {
	flags := 0
	for _, o := range opts {
		switch {
		case equalFold(o, "nx"):
			flags |= expireNX
		case equalFold(o, "xx"):
			flags |= expireXX
		case equalFold(o, "gt"):
			flags |= expireGT
		case equalFold(o, "lt"):
			flags |= expireLT
		default:
			c.Reply.Error("ERR Unsupported option " + string(o))
			return 0, false
		}
	}
	if flags&expireNX != 0 && flags&(expireXX|expireGT|expireLT) != 0 {
		c.Reply.Error("ERR NX and XX, GT or LT options at the same time are not compatible")
		return 0, false
	}
	if flags&expireGT != 0 && flags&expireLT != 0 {
		c.Reply.Error("ERR GT and LT options at the same time are not compatible")
		return 0, false
	}
	return flags, true
}

// ttlCmd builds TTL / PTTL / EXPIRETIME / PEXPIRETIME key: -2 if the key
// does not exist, -1 if it has no TTL. Seconds are rounded, as in Redis.
func ttlCmd(ms, absolute bool) Handler {
	return func(c *Ctx, args [][]byte) {
		if c.DB.LookupReadNoTouch(args[1], c.Now) == nil {
			c.Reply.Integer(-2)
			return
		}
		when, ok := c.DB.Expire(args[1])
		if !ok {
			c.Reply.Integer(-1)
			return
		}
		v := when
		if !absolute {
			v = max(when-c.Now, 0)
		}
		if !ms {
			v = (v + 500) / 1000
		}
		c.Reply.Integer(v)
	}
}

// PERSIST key
func persist(c *Ctx, args [][]byte) {
	if c.DB.LookupWrite(args[1], c.Now) != nil && c.DB.Persist(args[1]) {
		c.Reply.Integer(1)
		return
	}
	c.Reply.Integer(0)
}

// commandName returns the lowercase command name for error messages.
func commandName(arg []byte) string {
	b := make([]byte, len(arg))
	for i, ch := range arg {
		if 'A' <= ch && ch <= 'Z' {
			ch += 'a' - 'A'
		}
		b[i] = ch
	}
	return string(b)
}
