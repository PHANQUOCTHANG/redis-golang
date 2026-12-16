package integration

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"
)

// The SCAN guarantee under load: while one client walks the keyspace,
// another keeps adding and deleting thousands of keys, so the table grows,
// shrinks and is often caught mid-rehash between two SCAN calls. Every key
// that existed for the whole walk must still be returned.
func TestScanWhileKeysChange(t *testing.T) {
	rdb := isolatedClient(t)
	const stable = 2000
	pipe := rdb.Pipeline()
	for i := range stable {
		pipe.Set(ctx, fmt.Sprintf("stable:%d", i), i, 0)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var waves atomic.Int32 // finished waves of churn
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // churn: waves of 20k keys added, then removed
		defer wg.Done()
		other := redis.NewClient(&redis.Options{Addr: rdb.Options().Addr})
		defer other.Close()
		for wave := 0; ; wave++ {
			for i := 0; i < 20_000; i += 500 {
				select {
				case <-stop:
					return
				default:
				}
				p := other.Pipeline()
				for j := i; j < i+500; j++ {
					if wave%2 == 0 {
						p.Set(ctx, fmt.Sprintf("tmp:%d", j), j, 0)
					} else {
						p.Del(ctx, fmt.Sprintf("tmp:%d", j))
					}
				}
				if _, err := p.Exec(ctx); err != nil {
					t.Error(err)
					return
				}
			}
			waves.Add(1)
		}
	}()

	seen := map[string]bool{}
	// Keep walking until the churn has grown and shrunk the table a few
	// times underneath the walks.
	for round := 0; round < 5 || waves.Load() < 4; round++ {
		clear(seen)
		var cursor uint64
		calls := 0
		for {
			keys, next, err := rdb.Scan(ctx, cursor, "stable:*", 20).Result()
			if err != nil {
				t.Fatal(err)
			}
			for _, k := range keys {
				seen[k] = true
			}
			calls++
			if cursor = next; cursor == 0 {
				break
			}
		}
		if len(seen) != stable {
			t.Fatalf("round %d: SCAN returned %d of %d stable keys in %d calls", round, len(seen), stable, calls)
		}
	}
	close(stop)
	wg.Wait()
}

func TestContainerScans(t *testing.T) {
	rdb := client(t)
	h, s, z := key(t, "h"), key(t, "s"), key(t, "z")
	for i := range 1000 {
		rdb.HSet(ctx, h, fmt.Sprintf("f%d", i), i)
		rdb.SAdd(ctx, s, fmt.Sprintf("m%d", i))
		rdb.ZAdd(ctx, z, redis.Z{Score: float64(i) + 0.5, Member: fmt.Sprintf("m%d", i)})
	}

	fields := map[string]string{}
	iter := rdb.HScan(ctx, h, 0, "", 50).Iterator()
	for iter.Next(ctx) {
		f := iter.Val()
		if !iter.Next(ctx) {
			t.Fatal("HSCAN: field without value")
		}
		fields[f] = iter.Val()
	}
	if iter.Err() != nil || len(fields) != 1000 || fields["f7"] != "7" {
		t.Fatalf("HSCAN: %d fields, f7=%q, err %v", len(fields), fields["f7"], iter.Err())
	}

	members := map[string]bool{}
	iter = rdb.SScan(ctx, s, 0, "m1*", 30).Iterator()
	for iter.Next(ctx) {
		members[iter.Val()] = true
	}
	if iter.Err() != nil || len(members) != 111 { // m1, m10–m19, m100–m199
		t.Fatalf("SSCAN MATCH m1*: %d members, err %v", len(members), iter.Err())
	}

	scores := map[string]string{}
	iter = rdb.ZScan(ctx, z, 0, "", 100).Iterator()
	for iter.Next(ctx) {
		m := iter.Val()
		iter.Next(ctx)
		scores[m] = iter.Val()
	}
	if iter.Err() != nil || len(scores) != 1000 || scores["m3"] != "3.5" {
		t.Fatalf("ZSCAN: %d members, m3=%q, err %v", len(scores), scores["m3"], iter.Err())
	}
}
