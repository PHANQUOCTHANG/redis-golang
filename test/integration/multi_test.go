package integration

import (
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
)

func TestTxPipelined(t *testing.T) {
	t.Parallel()
	rdb, k, l := client(t), key(t, "n"), key(t, "l")
	rdb.Del(ctx, l) // the shared server outlives a run (-count)

	var incr *redis.IntCmd
	cmds, err := rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, k, "10", 0)
		incr = p.IncrBy(ctx, k, 5)
		p.RPush(ctx, l, "a", "b")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(cmds) != 3 || incr.Val() != 15 {
		t.Fatalf("cmds = %d, INCRBY = %d", len(cmds), incr.Val())
	}
	if n := rdb.LLen(ctx, l).Val(); n != 2 {
		t.Fatalf("LLEN = %d", n)
	}
}

// A command failing at run time reports its error; the others still ran.
func TestTxRuntimeErrorKeepsOtherCommands(t *testing.T) {
	t.Parallel()
	rdb, s, other := client(t), key(t, "s"), key(t, "o")
	rdb.Set(ctx, s, "text", 0)

	cmds, err := rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Incr(ctx, s)
		p.Set(ctx, other, "1", 0)
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "not an integer") {
		t.Fatalf("err = %v", err)
	}
	if cmds[1].Err() != nil {
		t.Fatalf("SET in the transaction failed: %v", cmds[1].Err())
	}
	if got := rdb.Get(ctx, other).Val(); got != "1" {
		t.Fatalf("GET = %q", got)
	}
}

// An error while queuing (wrong arity) discards the whole transaction.
func TestTxQueuingErrorDiscardsAll(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "k")

	_, err := rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, k, "1", 0)
		p.Do(ctx, "get") // wrong number of arguments
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "EXECABORT") {
		t.Fatalf("err = %v, want EXECABORT", err)
	}
	if n := rdb.Exists(ctx, k).Val(); n != 0 {
		t.Fatal("a discarded transaction wrote its key")
	}
}
