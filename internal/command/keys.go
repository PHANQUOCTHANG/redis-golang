package command

import (
	"strconv"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/glob"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// Keyspace commands: DEL UNLINK EXISTS TYPE RENAME RENAMENX KEYS SCAN
// DBSIZE FLUSHDB FLUSHALL RANDOMKEY.

func registerKeys(r *Registry) {
	w, ro := FlagWrite, FlagReadOnly
	allKeys := func(c *Command) *Command { c.FirstKey, c.LastKey, c.Step = 1, -1, 1; return c }
	r.Register(allKeys(&Command{Name: "del", Arity: -2, Flags: w, Handler: del}))
	r.Register(allKeys(&Command{Name: "unlink", Arity: -2, Flags: w | FlagFast, Handler: del}))
	r.Register(allKeys(&Command{Name: "exists", Arity: -2, Flags: ro | FlagFast, Handler: exists}))
	r.Register(&Command{Name: "type", Arity: 2, Flags: ro | FlagFast, Handler: typeCmd, FirstKey: 1, LastKey: 1, Step: 1})
	r.Register(&Command{Name: "rename", Arity: 3, Flags: w, Handler: rename, FirstKey: 1, LastKey: 2, Step: 1})
	r.Register(&Command{Name: "renamenx", Arity: 3, Flags: w | FlagFast, Handler: rename, FirstKey: 1, LastKey: 2, Step: 1})
	r.Register(&Command{Name: "keys", Arity: 2, Flags: ro, Handler: keysCmd})
	r.Register(&Command{Name: "scan", Arity: -2, Flags: ro, Handler: scan})
	r.Register(&Command{Name: "dbsize", Arity: 1, Flags: ro | FlagFast, Handler: dbsize})
	r.Register(&Command{Name: "randomkey", Arity: 1, Flags: ro, Handler: randomkey})
	r.Register(&Command{Name: "flushdb", Arity: -1, Flags: w, Handler: flush(false)})
	r.Register(&Command{Name: "flushall", Arity: -1, Flags: w, Handler: flush(true)})
}

// DEL key [key ...] / UNLINK: the number of keys removed. UNLINK frees
// memory in the background in Redis; here the GC does that anyway.
func del(c *Ctx, args [][]byte) {
	n := 0
	for _, k := range args[1:] {
		if c.DB.Delete(k, c.Now) {
			n++
		}
	}
	c.Reply.Integer(int64(n))
}

// EXISTS key [key ...]: a key named twice is counted twice.
func exists(c *Ctx, args [][]byte) {
	n := 0
	for _, k := range args[1:] {
		if c.DB.LookupReadNoTouch(k, c.Now) != nil {
			n++
		}
	}
	c.Reply.Integer(int64(n))
}

// TYPE key
func typeCmd(c *Ctx, args [][]byte) {
	o := c.DB.LookupReadNoTouch(args[1], c.Now)
	if o == nil {
		c.Reply.SimpleString("none")
		return
	}
	c.Reply.SimpleString(o.Type.String())
}

// RENAME key newkey / RENAMENX key newkey. The value moves with its TTL.
func rename(c *Ctx, args [][]byte) {
	nx := equalFold(args[0], "renamenx")
	src, dst := args[1], args[2]
	o := c.DB.LookupWrite(src, c.Now)
	if o == nil {
		c.Reply.Error(ErrNoSuchKey)
		return
	}
	if string(src) == string(dst) {
		if nx {
			c.Reply.Integer(0)
		} else {
			c.Reply.OK()
		}
		return
	}
	when, hasTTL := c.DB.Expire(src)
	if c.DB.LookupWrite(dst, c.Now) != nil {
		if nx {
			c.Reply.Integer(0)
			return
		}
		c.DB.Delete(dst, c.Now)
	}
	c.DB.SetKey(dst, o, false, c.Now)
	if hasTTL {
		c.DB.SetExpire(dst, when)
	}
	c.DB.Delete(src, c.Now)
	if nx {
		c.Reply.Integer(1)
	} else {
		c.Reply.OK()
	}
}

// KEYS pattern: walks the whole database, like Redis (avoid in production).
func keysCmd(c *Ctx, args [][]byte) {
	pattern := args[1]
	all := string(pattern) == "*"
	var keys []string
	c.DB.ForEach(c.Now, func(k string, _ *db.Object) bool {
		if all || glob.Match(pattern, []byte(k)) {
			keys = append(keys, k)
		}
		return true
	})
	c.Reply.ArrayHeader(len(keys))
	for _, k := range keys {
		c.Reply.BulkString(k)
	}
}

// scanSnapshot is the MVP behind SCAN: SCAN 0 copies the list of keys,
// and the cursor is a position in that copy. Every key that exists for the
// whole iteration is returned exactly once. Costs: memory for the copy,
// and a cursor is only valid on the connection that started it. Phase 2
// replaces this with Redis' stateless reverse-binary cursor over the
// custom dict.
type scanSnapshot struct {
	db   int
	keys []string
}

// SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]
func scan(c *Ctx, args [][]byte) {
	cursor, err := strconv.ParseUint(string(args[1]), 10, 64)
	if err != nil {
		c.Reply.Error("ERR invalid cursor")
		return
	}
	count := int64(10)
	var pattern, typ []byte
	for j := 2; j < len(args); j += 2 {
		if j+1 >= len(args) {
			c.Reply.Error(ErrSyntax)
			return
		}
		switch {
		case equalFold(args[j], "count"):
			n, ok := ParseInt(args[j+1])
			if !ok {
				c.Reply.Error(ErrNotInteger)
				return
			}
			if n < 1 {
				c.Reply.Error(ErrSyntax)
				return
			}
			count = n
		case equalFold(args[j], "match"):
			pattern = args[j+1]
		case equalFold(args[j], "type"):
			typ = args[j+1]
		default:
			c.Reply.Error(ErrSyntax)
			return
		}
	}
	if string(pattern) == "*" {
		pattern = nil
	}

	s := &c.Client.scan
	if cursor == 0 {
		s.db = c.Client.DB
		s.keys = s.keys[:0]
		c.DB.ForEach(c.Now, func(k string, _ *db.Object) bool {
			s.keys = append(s.keys, k)
			return true
		})
	}
	start := cursor
	if s.db != c.Client.DB || start > uint64(len(s.keys)) {
		start = uint64(len(s.keys)) // unknown cursor: end the iteration
	}
	end := min(start+uint64(count), uint64(len(s.keys)))

	var out []string
	for _, k := range s.keys[start:end] {
		o := c.DB.Peek([]byte(k), c.Now)
		if o == nil {
			continue // deleted since the snapshot
		}
		if pattern != nil && !glob.Match(pattern, []byte(k)) {
			continue
		}
		if typ != nil && !equalFold(typ, o.Type.String()) {
			continue
		}
		out = append(out, k)
	}
	next := end
	if end == uint64(len(s.keys)) {
		next = 0
		s.keys = nil // iteration over: release the snapshot
	}
	c.Reply.ArrayHeader(2)
	c.Reply.BulkString(strconv.FormatUint(next, 10))
	c.Reply.ArrayHeader(len(out))
	for _, k := range out {
		c.Reply.BulkString(k)
	}
}

// DBSIZE: includes expired keys not yet deleted, like Redis.
func dbsize(c *Ctx, _ [][]byte) {
	c.Reply.Integer(int64(c.DB.Len()))
}

// RANDOMKEY
func randomkey(c *Ctx, _ [][]byte) {
	k, ok := c.DB.RandomKey(c.Now)
	if !ok {
		c.Reply.NullBulk()
		return
	}
	c.Reply.BulkString(k)
}

// FLUSHDB [ASYNC | SYNC] / FLUSHALL [ASYNC | SYNC]. Both modes free memory
// at once (the GC reclaims it).
func flush(all bool) Handler {
	return func(c *Ctx, args [][]byte) {
		if len(args) > 2 || (len(args) == 2 && !equalFold(args[1], "async") && !equalFold(args[1], "sync")) {
			c.Reply.Error(ErrSyntax)
			return
		}
		if all {
			c.Keyspace.FlushAll()
		} else {
			c.DB.Flush()
		}
		c.Reply.OK()
	}
}
