package integration

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"
)

// Transfers between accounts run in MULTI ... EXEC while auditors read
// every balance in one transaction. Since EXEC is atomic, every audit sees
// the same total; a transfer half done would show up as a wrong sum.
func TestTransfersKeepTotalUnderConcurrency(t *testing.T) {
	t.Parallel()
	const accounts, initial = 10, 1000
	keys := make([]string, accounts)
	setup := client(t)
	for i := range keys {
		keys[i] = key(t, "acct"+strconv.Itoa(i))
		setup.Set(ctx, keys[i], initial, 0)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rdb := client(t)
			rng := rand.New(rand.NewPCG(uint64(w), 7))
			for range 300 {
				from, to := keys[rng.IntN(accounts)], keys[rng.IntN(accounts)]
				amount := rng.IntN(50)
				if _, err := rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
					p.DecrBy(ctx, from, int64(amount))
					p.IncrBy(ctx, to, int64(amount))
					return nil
				}); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	audits := atomic.Int64{}
	var awg sync.WaitGroup
	for range 3 {
		awg.Add(1)
		go func() {
			defer awg.Done()
			rdb := client(t)
			for !stop.Load() {
				var mget *redis.SliceCmd
				if _, err := rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
					mget = p.MGet(ctx, keys...)
					return nil
				}); err != nil {
					errs <- err
					return
				}
				total := 0
				for _, v := range mget.Val() {
					n, _ := strconv.Atoi(v.(string))
					total += n
				}
				if total != accounts*initial {
					errs <- fmt.Errorf("audit saw a total of %d, want %d", total, accounts*initial)
					return
				}
				audits.Add(1)
			}
		}()
	}
	wg.Wait()
	stop.Store(true)
	awg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if audits.Load() == 0 {
		t.Fatal("no audit ran")
	}
}

// Pipelined INCRs from many clients: none is lost, every reply is a
// distinct value.
func TestConcurrentPipelinedIncrements(t *testing.T) {
	t.Parallel()
	k := key(t, "n")
	client(t).Del(ctx, k) // the shared server outlives a run (-count)
	const workers, batches, perBatch = 16, 20, 25
	seen := make(chan int64, workers*batches*perBatch)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rdb := client(t)
			for range batches {
				cmds, err := rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
					for range perBatch {
						p.Incr(ctx, k)
					}
					return nil
				})
				if err != nil {
					t.Error(err)
					return
				}
				for _, c := range cmds {
					seen <- c.(*redis.IntCmd).Val()
				}
			}
		}()
	}
	wg.Wait()
	close(seen)
	total := workers * batches * perBatch
	got := make(map[int64]bool, total)
	for v := range seen {
		if got[v] {
			t.Fatalf("INCR returned %d twice", v)
		}
		got[v] = true
	}
	if len(got) != total || !got[int64(total)] {
		t.Fatalf("%d distinct replies, want 1..%d", len(got), total)
	}
}
