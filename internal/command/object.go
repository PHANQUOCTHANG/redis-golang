package command

import (
	"strconv"

	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// OBJECT ENCODING / IDLETIME / FREQ / HELP: look inside a key without
// counting as an access to it.

func registerObject(r *Registry) {
	ro := FlagReadOnly
	key2 := func(c *Command) *Command { c.FirstKey, c.LastKey, c.Step = 2, 2, 1; return c }
	r.Register(&Command{
		Name: "object", Arity: -2,
		Subcommands: map[string]*Command{
			"encoding": key2(&Command{Name: "encoding", Arity: 3, Flags: ro, Handler: objectEncoding}),
			"idletime": key2(&Command{Name: "idletime", Arity: 3, Flags: ro, Handler: objectIdletime}),
			"freq":     key2(&Command{Name: "freq", Arity: 3, Flags: ro, Handler: objectFreq}),
			"help":     {Name: "help", Arity: 2, Flags: ro | FlagLoading | FlagStale, Handler: objectHelp},
		},
	})
}

// objectLookup finds the key without refreshing its access time.
func objectLookup(c *Ctx, key []byte) *db.Object {
	o := c.DB.LookupReadNoTouch(key, c.Now)
	if o == nil {
		c.Reply.NullBulk()
	}
	return o
}

// OBJECT ENCODING key. Strings report what Redis would choose for the
// value: "int" for a number that fits in 64 bits, "embstr" up to 44 bytes,
// "raw" above. Redis keeps small containers in a compact listpack; this
// server has one representation per type and reports it: quicklist,
// hashtable (hashes and sets) and skiplist. They match Redis once a
// container passes its listpack limits (Redis 7.4: a list over 8 KB, a
// hash over 512 fields, a set or sorted set over 128 members, or an
// element over 64 bytes).
func objectEncoding(c *Ctx, args [][]byte) {
	o := objectLookup(c, args[2])
	if o == nil {
		return
	}
	c.Reply.BulkString(Encoding(o))
}

// Encoding is the name OBJECT ENCODING reports for o.
func Encoding(o *db.Object) string {
	switch o.Type {
	case db.TypeString:
		return stringEncoding(o.Bytes())
	case db.TypeList:
		return "quicklist"
	case db.TypeHash, db.TypeSet:
		return "hashtable"
	case db.TypeZSet:
		return "skiplist"
	}
	return "unknown"
}

// embstrLimit is Redis' OBJ_ENCODING_EMBSTR_SIZE_LIMIT.
const embstrLimit = 44

func stringEncoding(b []byte) string {
	if len(b) <= 20 {
		if n, err := strconv.ParseInt(string(b), 10, 64); err == nil && strconv.FormatInt(n, 10) == string(b) {
			return "int"
		}
	}
	if len(b) <= embstrLimit {
		return "embstr"
	}
	return "raw"
}

const policySwitchNote = " Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust."

// OBJECT IDLETIME key: seconds since the last access (LRU policies only).
func objectIdletime(c *Ctx, args [][]byte) {
	o := objectLookup(c, args[2])
	if o == nil {
		return
	}
	if c.Keyspace.LFU {
		c.Reply.Error("ERR An LRU maxmemory policy is not selected, access time not tracked." + policySwitchNote)
		return
	}
	c.Reply.Integer(db.IdleTime(o, c.Now) / 1000)
}

// OBJECT FREQ key: the logarithmic access counter (LFU policies only).
func objectFreq(c *Ctx, args [][]byte) {
	o := objectLookup(c, args[2])
	if o == nil {
		return
	}
	if !c.Keyspace.LFU {
		c.Reply.Error("ERR An LFU maxmemory policy is not selected, access frequency not tracked." + policySwitchNote)
		return
	}
	c.Reply.Integer(int64(c.Keyspace.Frequency(o, c.Now)))
}

func objectHelp(c *Ctx, _ [][]byte) {
	lines := []string{
		"OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
		"ENCODING <key>",
		"    Return the kind of internal representation used in order to store the value",
		"    associated with a <key>.",
		"FREQ <key>",
		"    Return the access frequency index of the <key>. The returned integer is",
		"    proportional to the logarithm of the recent access frequency of the key.",
		"IDLETIME <key>",
		"    Return the idle time of the <key>, that is the approximated number of",
		"    seconds elapsed since the last access to the key.",
		"HELP",
		"    Print this help.",
	}
	c.Reply.ArrayHeader(len(lines))
	for _, l := range lines {
		c.Reply.SimpleString(l)
	}
}
