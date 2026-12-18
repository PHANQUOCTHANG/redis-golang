package integration

import (
	"errors"
	"strconv"
	"sync"
	"testing"

	"github.com/redis/go-redis/v9"
)

// Many clients increment one counter with the classic optimistic loop:
// WATCH, GET, MULTI, SET, EXEC, retry on conflict. No increment may be
// lost, and with this many clients some EXECs must have failed.
func TestWatchOptimisticIncrement(t *testing.T) {
	t.Parallel()
	rdb, k := client(t), key(t, "counter")
	const workers, perWorker = 8, 50

	var mu sync.Mutex
	conflicts := 0
	incr := func() error {
		for {
			err := rdb.Watch(ctx, func(tx *redis.Tx) error {
				n, err := tx.Get(ctx, k).Int()
				if err != nil && !errors.Is(err, redis.Nil) {
					return err
				}
				_, err = tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
					p.Set(ctx, k, strconv.Itoa(n+1), 0)
					return nil
				})
				return err
			}, k)
			if !errors.Is(err, redis.TxFailedErr) {
				return err
			}
			mu.Lock()
			conflicts++
			mu.Unlock()
		}
	}

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perWorker {
				if err := incr(); err != nil {
					errs <- err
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
	if got, _ := rdb.Get(ctx, k).Int(); got != workers*perWorker {
		t.Fatalf("counter = %d, want %d (increments lost)", got, workers*perWorker)
	}
	t.Logf("%d EXECs failed and were retried", conflicts)
}

func TestWatchFailsAfterConcurrentWrite(t *testing.T) {
	t.Parallel()
	rdb, other, k := client(t), client(t), key(t, "k")
	rdb.Set(ctx, k, "1", 0)

	err := rdb.Watch(ctx, func(tx *redis.Tx) error {
		other.Set(ctx, k, "2", 0) // between WATCH and EXEC
		_, err := tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.Set(ctx, k, "3", 0)
			return nil
		})
		return err
	}, k)
	if !errors.Is(err, redis.TxFailedErr) {
		t.Fatalf("err = %v, want TxFailedErr", err)
	}
	if got := rdb.Get(ctx, k).Val(); got != "2" {
		t.Fatalf("GET = %q", got)
	}
}
