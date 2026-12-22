package integration

import (
	"strconv"
	"strings"
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// Continuous writes under maxmemory with allkeys-lru: no write fails and
// the estimated memory stays at the limit. Which keys survive is tested in
// internal/db with a fake clock (the LRU clock ticks once a second, and
// this test lasts less); docs/BENCHMARK.md runs the scenario at scale,
// against Redis.
func TestContinuousWritesUnderMaxMemory(t *testing.T) {
	t.Parallel()
	const limit = 2 << 20
	rdb := configuredClient(t, func(c *core.Config) {
		c.MaxMemory = limit
		c.MaxMemoryPolicy = db.AllKeysLRU
	})
	value := strings.Repeat("v", 100)
	const batches, perBatch = 50, 1000
	for batch := range batches {
		pipe := rdb.Pipeline()
		for i := range perBatch {
			pipe.Set(ctx, "key:"+strconv.Itoa(batch*perBatch+i), value, 0)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			t.Fatalf("batch %d: %v", batch, err)
		}
		used := infoInt(t, rdb.Info(ctx, "memory").Val(), "used_memory")
		// Eviction runs before each command, so the limit holds between
		// commands; one SET may pass it by its own size.
		if used > limit+4096 {
			t.Fatalf("batch %d: used_memory %d over maxmemory %d", batch, used, limit)
		}
	}
	evicted := infoInt(t, rdb.Info(ctx, "stats").Val(), "evicted_keys")
	keys := rdb.DBSize(ctx).Val()
	if evicted == 0 || keys+evicted != batches*perBatch {
		t.Fatalf("%d keys kept, %d evicted, want %d in all", keys, evicted, batches*perBatch)
	}
	t.Logf("%d keys kept, %d evicted", keys, evicted)
}

func infoInt(t *testing.T, info, field string) int64 {
	t.Helper()
	for _, line := range strings.Split(info, "\r\n") {
		if v, ok := strings.CutPrefix(line, field+":"); ok {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				t.Fatalf("%s = %q", field, v)
			}
			return n
		}
	}
	t.Fatalf("INFO has no %s", field)
	return 0
}
