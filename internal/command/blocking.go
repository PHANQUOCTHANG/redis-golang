package command

import (
	"math"
	"math/big"

	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

// Blocking list commands: BLPOP, BRPOP, BLMOVE, BRPOPLPUSH. When a key
// has data they behave like their non-blocking twin, and propagate as it
// (LPOP, RPOP, LMOVE, RPOPLPUSH): the AOF and replicas never block.
// Otherwise the handler asks the executor to block the client (BlockOn);
// the executor runs the same command again when one of the keys receives
// data, or sends the timeout reply.

// BlockRequest is what a handler gives the executor to block its client.
type BlockRequest struct {
	Keys [][]byte
	// Deadline is when to give up (unix ms); 0 waits forever.
	Deadline int64
	// TimeoutReply writes the reply sent when the deadline passes.
	TimeoutReply func(w *resp.Writer)
}

// BlockOn blocks the client on keys: the command produced no reply, and
// the executor will run it again once a key may serve it. A client that
// may not block (inside MULTI) gets deniedReply at once instead. Every
// list command times out with a null array, as in Redis.
func (c *Ctx) BlockOn(keys [][]byte, deadline int64, deniedReply func(w *resp.Writer)) {
	if c.DenyBlocking {
		deniedReply(&c.Reply)
		return
	}
	c.Block = &BlockRequest{Keys: keys, Deadline: deadline, TimeoutReply: nullArrayReply}
}

func nullArrayReply(w *resp.Writer) { w.NullArray() }
func nullBulkReply(w *resp.Writer)  { w.NullBulk() }

var (
	ldThousand = newLongDouble().SetInt64(1000)
	ldMaxInt64 = newLongDouble().SetInt64(math.MaxInt64)
)

// ParseTimeoutMs parses a timeout in integer milliseconds (WAIT) into an
// absolute deadline in unix ms, 0 for none, replying with Redis' error on
// failure.
func ParseTimeoutMs(c *Ctx, b []byte) (int64, bool) {
	ms, ok := ParseInt(b)
	switch {
	case !ok:
		c.Reply.Error("ERR timeout is not an integer or out of range")
	case ms < 0:
		c.Reply.Error("ERR timeout is negative")
	case ms == 0:
		return 0, true
	case ms > math.MaxInt64-c.Now:
		c.Reply.Error("ERR timeout is out of range")
	default:
		return c.Now + ms, true
	}
	return 0, false
}

// parseBlockTimeout parses a timeout in seconds (a float) into an
// absolute deadline in unix ms, 0 for none, replying with Redis' error
// on failure (getTimeoutFromObjectOrReply).
func parseBlockTimeout(c *Ctx, b []byte) (int64, bool) {
	f, ok := parseLongDouble(b)
	if !ok {
		c.Reply.Error("ERR timeout is not a float or out of range")
		return 0, false
	}
	ms := newLongDouble().Mul(f, ldThousand)
	if ms.Cmp(ldMaxInt64) > 0 {
		c.Reply.Error("ERR timeout is out of range")
		return 0, false
	}
	if ms.Sign() < 0 {
		c.Reply.Error("ERR timeout is negative")
		return 0, false
	}
	// Round up: a timeout of 0.0001s still waits.
	whole, acc := ms.Int64()
	if acc == big.Below {
		whole++
	}
	if whole == 0 {
		return 0, true
	}
	if whole > math.MaxInt64-c.Now {
		c.Reply.Error("ERR timeout is out of range")
		return 0, false
	}
	return c.Now + whole, true
}

func registerBlocking(r *Registry) {
	flags := FlagWrite | FlagBlocking
	r.Register(&Command{Name: "blpop", Arity: -3, Flags: flags, FirstKey: 1, LastKey: -2, Step: 1, Handler: blockingPop(true)})
	r.Register(&Command{Name: "brpop", Arity: -3, Flags: flags, FirstKey: 1, LastKey: -2, Step: 1, Handler: blockingPop(false)})
	r.Register(&Command{Name: "blmove", Arity: 6, Flags: flags | FlagDenyOOM, FirstKey: 1, LastKey: 2, Step: 1, Handler: blmove})
	r.Register(&Command{Name: "brpoplpush", Arity: 4, Flags: flags | FlagDenyOOM, FirstKey: 1, LastKey: 2, Step: 1, Handler: brpoplpush})
}

// BLPOP/BRPOP key [key ...] timeout: pop from the first non-empty list,
// in the order the keys are given; reply [key, element].
func blockingPop(front bool) Handler {
	popName := "RPOP"
	if front {
		popName = "LPOP"
	}
	return func(c *Ctx, args [][]byte) {
		deadline, ok := parseBlockTimeout(c, args[len(args)-1])
		if !ok {
			return
		}
		keys := args[1 : len(args)-1]
		for _, key := range keys {
			l, ok := lookupList(c, key, true)
			if !ok {
				return // WRONGTYPE: an error even if a later key has data
			}
			if l == nil {
				continue
			}
			v := pop(l, front)
			c.Changed(key, 1)
			deleteIfEmpty(c, key, l)
			c.Reply.ArrayHeader(2)
			c.Reply.Bulk(key)
			c.Reply.Bulk(v)
			c.Propagate(bulk(popName), key)
			return
		}
		c.BlockOn(keys, deadline, nullArrayReply)
	}
}

// BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout
func blmove(c *Ctx, args [][]byte) {
	from, ok1 := parseSide(args[3])
	to, ok2 := parseSide(args[4])
	if !ok1 || !ok2 {
		c.Reply.Error(ErrSyntax)
		return
	}
	blockingMove(c, args, from, to, args[3], args[4], args[5])
}

// BRPOPLPUSH source destination timeout: BLMOVE source destination RIGHT LEFT.
func brpoplpush(c *Ctx, args [][]byte) {
	blockingMove(c, args, false, true, nil, nil, args[3])
}

func blockingMove(c *Ctx, args [][]byte, from, to bool, fromArg, toArg, timeout []byte) {
	deadline, ok := parseBlockTimeout(c, timeout)
	if !ok {
		return
	}
	src, ok := lookupList(c, args[1], true)
	if !ok {
		return
	}
	if src == nil {
		c.BlockOn(args[1:2], deadline, nullBulkReply)
		return
	}
	if !moveGeneric(c, args[1], args[2], from, to) {
		return
	}
	if fromArg == nil {
		c.Propagate(bulk("RPOPLPUSH"), args[1], args[2])
	} else {
		c.Propagate(bulk("LMOVE"), args[1], args[2], fromArg, toArg)
	}
}
