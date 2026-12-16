package command

import (
	"strconv"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/glob"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// SCAN, HSCAN, SSCAN, ZSCAN: Redis' scanGenericCommand (db.c, 7.4).
//
// The cursor is the dict's reverse-binary bucket cursor, so the server
// keeps no state between calls: any client can continue any cursor, and an
// element present for the whole iteration is returned at least once even
// if the table is resized in between. Elements may be returned twice, and
// COUNT is a hint, not a limit: a call returns whole buckets.
//
// Unlike Redis, small hashes, sets and sorted sets are not kept in a
// listpack (which Redis returns in a single call): every container is a
// dict here, so COUNT applies to them too. Clients loop until cursor 0
// either way.

func registerScan(r *Registry) {
	ro := FlagReadOnly
	key1 := func(c *Command) *Command { c.FirstKey, c.LastKey, c.Step = 1, 1, 1; return c }
	r.Register(&Command{Name: "scan", Arity: -2, Flags: ro, Handler: scan})
	r.Register(key1(&Command{Name: "hscan", Arity: -3, Flags: ro, Handler: hscan}))
	r.Register(key1(&Command{Name: "sscan", Arity: -3, Flags: ro, Handler: sscan}))
	r.Register(key1(&Command{Name: "zscan", Arity: -3, Flags: ro, Handler: zscan}))
}

type scanKind uint8

const (
	scanKeys scanKind = iota
	scanHash
	scanSet
	scanZSet
)

type scanOptions struct {
	count    int
	pattern  []byte // nil: match everything
	typ      []byte // SCAN only: keep keys of this type
	noValues bool   // HSCAN only: fields without their values
}

// parseScanCursor is Redis' parseScanCursorOrReply.
func parseScanCursor(c *Ctx, b []byte) (uint64, bool) {
	cursor, err := strconv.ParseUint(string(b), 10, 64)
	if err != nil {
		c.Reply.Error("ERR invalid cursor")
		return 0, false
	}
	return cursor, true
}

// parseScanOptions parses [MATCH pattern] [COUNT n] [TYPE t] [NOVALUES].
func parseScanOptions(c *Ctx, args [][]byte, kind scanKind) (scanOptions, bool) {
	o := scanOptions{count: 10}
	for i := 0; i < len(args); {
		left := len(args) - i
		switch {
		case equalFold(args[i], "count") && left >= 2:
			n, ok := ParseInt(args[i+1])
			if !ok {
				c.Reply.Error(ErrNotInteger)
				return o, false
			}
			if n < 1 {
				c.Reply.Error(ErrSyntax)
				return o, false
			}
			o.count = int(min(n, 1<<30))
			i += 2
		case equalFold(args[i], "match") && left >= 2:
			o.pattern = args[i+1]
			if string(o.pattern) == "*" {
				o.pattern = nil
			}
			i += 2
		case equalFold(args[i], "type") && left >= 2 && kind == scanKeys:
			o.typ = args[i+1]
			i += 2
		case equalFold(args[i], "novalues"):
			if kind != scanHash {
				c.Reply.Error("ERR NOVALUES option can only be used in HSCAN")
				return o, false
			}
			o.noValues = true
			i++
		default:
			c.Reply.Error(ErrSyntax)
			return o, false
		}
	}
	return o, true
}

// scanLoop calls step (one dict.Scan call, which returns the number of
// elements gathered so far and the next cursor) until COUNT elements are
// gathered, the walk ends, or 10×COUNT buckets were visited, so a sparse
// table cannot make one call run long.
func scanLoop(cursor uint64, count int, step func(uint64) (int, uint64)) uint64 {
	n := 0
	for budget := count * 10; ; budget-- {
		n, cursor = step(cursor)
		if cursor == 0 || budget <= 0 || n >= count {
			return cursor
		}
	}
}

func replyScan(c *Ctx, cursor uint64, elems [][]byte) {
	c.Reply.ArrayHeader(2)
	c.Reply.Bulk(strconv.AppendUint(nil, cursor, 10))
	c.Reply.ArrayHeader(len(elems))
	for _, e := range elems {
		c.Reply.Bulk(e)
	}
}

func (o *scanOptions) match(s string) bool {
	return o.pattern == nil || glob.Match(o.pattern, []byte(s))
}

// SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]
func scan(c *Ctx, args [][]byte) {
	cursor, ok := parseScanCursor(c, args[1])
	if !ok {
		return
	}
	o, ok := parseScanOptions(c, args[2:], scanKeys)
	if !ok {
		return
	}
	// MATCH and TYPE filter during the walk, so COUNT counts keys that
	// pass them (as in Redis 7.4).
	var keys []string
	cursor = scanLoop(cursor, o.count, func(cur uint64) (int, uint64) {
		next := c.DB.Scan(cur, func(k string, obj *db.Object) {
			if o.match(k) && (o.typ == nil || equalFold(o.typ, obj.Type.String())) {
				keys = append(keys, k)
			}
		})
		return len(keys), next
	})
	// Expiration is checked after the walk: Peek deletes an expired key,
	// which must not happen while the dict is being walked.
	out := make([][]byte, 0, len(keys))
	for _, k := range keys {
		if c.DB.Peek([]byte(k), c.Now) != nil {
			out = append(out, []byte(k))
		}
	}
	replyScan(c, cursor, out)
}

// lookupScan parses the cursor, then looks the key up: a missing key
// replies an empty scan without looking at the options, as in Redis.
func lookupScan(c *Ctx, args [][]byte, t db.Type) (*db.Object, uint64, bool) {
	cursor, ok := parseScanCursor(c, args[2])
	if !ok {
		return nil, 0, false
	}
	obj := c.DB.LookupRead(args[1], c.Now)
	if obj == nil {
		replyScan(c, 0, nil)
		return nil, 0, false
	}
	if obj.Type != t {
		c.Reply.Error(ErrWrongType)
		return nil, 0, false
	}
	return obj, cursor, true
}

// HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]
func hscan(c *Ctx, args [][]byte) {
	obj, cursor, ok := lookupScan(c, args, db.TypeHash)
	if !ok {
		return
	}
	o, ok := parseScanOptions(c, args[3:], scanHash)
	if !ok {
		return
	}
	h := obj.Hash()
	var out [][]byte
	n := 0
	cursor = scanLoop(cursor, o.count, func(cur uint64) (int, uint64) {
		next := h.Scan(cur, func(f string, v []byte) {
			if !o.match(f) {
				return
			}
			n++
			out = append(out, []byte(f))
			if !o.noValues {
				out = append(out, v)
			}
		})
		return n, next
	})
	replyScan(c, cursor, out)
}

// SSCAN key cursor [MATCH pattern] [COUNT count]
func sscan(c *Ctx, args [][]byte) {
	obj, cursor, ok := lookupScan(c, args, db.TypeSet)
	if !ok {
		return
	}
	o, ok := parseScanOptions(c, args[3:], scanSet)
	if !ok {
		return
	}
	s := obj.Set()
	var out [][]byte
	n := 0
	cursor = scanLoop(cursor, o.count, func(cur uint64) (int, uint64) {
		next := s.Scan(cur, func(m string) {
			if o.match(m) {
				n++
				out = append(out, []byte(m))
			}
		})
		return n, next
	})
	replyScan(c, cursor, out)
}

// ZSCAN key cursor [MATCH pattern] [COUNT count]
func zscan(c *Ctx, args [][]byte) {
	obj, cursor, ok := lookupScan(c, args, db.TypeZSet)
	if !ok {
		return
	}
	o, ok := parseScanOptions(c, args[3:], scanZSet)
	if !ok {
		return
	}
	z := obj.ZSet()
	var out [][]byte
	n := 0
	cursor = scanLoop(cursor, o.count, func(cur uint64) (int, uint64) {
		next := z.Scan(cur, func(m string, score float64) {
			if o.match(m) {
				n++
				out = append(out, []byte(m), appendDouble(nil, score))
			}
		})
		return n, next
	})
	replyScan(c, cursor, out)
}
