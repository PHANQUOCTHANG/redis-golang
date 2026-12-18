package integration

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// A work queue: producers RPUSH jobs, consumers BLPOP them. Every job is
// taken exactly once.
func TestBLPOPWorkQueue(t *testing.T) {
	t.Parallel()
	q := key(t, "jobs")
	const producers, consumers, perProducer = 4, 6, 200
	total := producers * perProducer

	results := make(chan string, total)
	var cwg sync.WaitGroup
	for range consumers {
		cwg.Add(1)
		go func() {
			defer cwg.Done()
			rdb := client(t)
			for {
				v, err := rdb.BLPop(ctx, 2*time.Second, q).Result()
				if errors.Is(err, redis.Nil) {
					return // queue drained, producers done
				}
				if err != nil {
					t.Error(err)
					return
				}
				results <- v[1]
			}
		}()
	}

	var pwg sync.WaitGroup
	for p := range producers {
		pwg.Add(1)
		go func() {
			defer pwg.Done()
			rdb := client(t)
			for i := range perProducer {
				rdb.RPush(ctx, q, fmt.Sprintf("%d-%d", p, i))
			}
		}()
	}
	pwg.Wait()
	cwg.Wait()
	close(results)

	var got []string
	for r := range results {
		got = append(got, r)
	}
	if len(got) != total {
		t.Fatalf("consumed %d jobs, want %d", len(got), total)
	}
	sort.Strings(got)
	for i := 1; i < len(got); i++ {
		if got[i] == got[i-1] {
			t.Fatalf("job %s consumed twice", got[i])
		}
	}
}

func TestBLPOPTimeoutWithGoRedis(t *testing.T) {
	t.Parallel()
	rdb := client(t)
	start := time.Now()
	// go-redis sends whole seconds.
	_, err := rdb.BLPop(ctx, time.Second, key(t, "empty")).Result()
	if !errors.Is(err, redis.Nil) {
		t.Fatalf("err = %v, want redis.Nil", err)
	}
	if d := time.Since(start); d < time.Second || d > 3*time.Second {
		t.Fatalf("timed out after %v", d)
	}
}

// A reliable queue: BLMOVE takes a job into a processing list.
func TestBLMoveReliableQueue(t *testing.T) {
	t.Parallel()
	rdb, waiter := client(t), client(t)
	src, processing := key(t, "src"), key(t, "processing")

	got := make(chan string, 1)
	go func() {
		v, err := waiter.BLMove(ctx, src, processing, "LEFT", "RIGHT", 5*time.Second).Result()
		if err != nil {
			t.Error(err)
		}
		got <- v
	}()
	time.Sleep(50 * time.Millisecond)
	rdb.RPush(ctx, src, "job")
	if v := <-got; v != "job" {
		t.Fatalf("BLMOVE = %q", v)
	}
	if v := rdb.LRange(ctx, processing, 0, -1).Val(); len(v) != 1 || v[0] != "job" {
		t.Fatalf("processing = %q", v)
	}
}
