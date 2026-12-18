package core

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Many clients run a random mix of everything at once: plain writes,
// commands whose effect depends on the clock or on chance, transactions,
// WATCH, blocking pops served by other clients, Pub/Sub, in several
// databases. The AOF (appendfsync always) must then rebuild the exact same
// dataset: every effect was propagated, in an order that replays to the
// same result, transactions whole.
func TestConcurrentWorkloadReplaysFromAOF(t *testing.T) {
	dir := t.TempDir()
	s := aofServer(t, dir, nil)
	addr := s.Addr().String()
	ctx := context.Background()

	const workers, opsPerWorker = 12, 300
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rdb := redis.NewClient(&redis.Options{Addr: addr, DB: w % 3, ReadTimeout: 5 * time.Second})
			defer rdb.Close()
			rng := rand.New(rand.NewPCG(uint64(w), 42))
			for i := range opsPerWorker {
				if err := randomOp(ctx, rdb, rng, w, i); err != nil && err != redis.Nil && err != redis.TxFailedErr {
					errs <- fmt.Errorf("worker %d op %d: %w", w, i, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	want := s.keyspace.Digest(now)
	s2 := aofServer(t, dir, nil)
	waitLoaded(t, s2)
	_ = s2.Close()
	if got := s2.keyspace.Digest(now); got != want {
		t.Fatalf("dataset after AOF replay differs:\n%s\nwant\n%s", got, want)
	}
}

func randomOp(ctx context.Context, rdb *redis.Client, rng *rand.Rand, w, i int) error {
	k := func(prefix string) string { return fmt.Sprintf("%s%d", prefix, rng.IntN(5)) }
	switch rng.IntN(14) {
	case 0:
		return rdb.Set(ctx, k("s"), fmt.Sprint(w, i), 0).Err()
	case 1:
		return rdb.IncrByFloat(ctx, k("f"), rng.Float64()).Err()
	case 2:
		return rdb.RPush(ctx, k("l"), i).Err()
	case 3:
		// Blocking pop that another worker's RPUSH may serve.
		return rdb.Do(ctx, "BLPOP", k("l"), k("l"), "0.02").Err()
	case 4:
		return rdb.Do(ctx, "BLMOVE", k("l"), k("l"), "LEFT", "RIGHT", "0.02").Err()
	case 5:
		return rdb.SAdd(ctx, k("set"), rng.IntN(10)).Err()
	case 6:
		return rdb.SPop(ctx, k("set")).Err()
	case 7:
		return rdb.ZIncrBy(ctx, k("z"), rng.Float64(), fmt.Sprint(rng.IntN(4))).Err()
	case 8:
		return rdb.HIncrBy(ctx, k("h"), fmt.Sprint(rng.IntN(3)), 1).Err()
	case 9:
		// A key whose expiry is decided while the workload runs.
		return rdb.Set(ctx, k("ttl"), i, time.Duration(rng.IntN(20)+1)*time.Millisecond).Err()
	case 10:
		_, err := rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.Incr(ctx, k("n"))
			p.LPush(ctx, k("l"), "tx")
			p.SAdd(ctx, k("set"), "tx")
			p.Expire(ctx, k("n"), time.Hour)
			return nil
		})
		return err
	case 11:
		key := k("n")
		return rdb.Watch(ctx, func(tx *redis.Tx) error {
			n, err := tx.Get(ctx, key).Int()
			if err != nil && err != redis.Nil {
				return err
			}
			_, err = tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
				p.Set(ctx, key, n+10, 0)
				return nil
			})
			return err
		}, key)
	case 12:
		return rdb.Publish(ctx, "events", i).Err()
	default:
		return rdb.Del(ctx, k("s"), k("l")).Err()
	}
}
