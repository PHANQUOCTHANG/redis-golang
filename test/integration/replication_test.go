package integration

import (
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
)

// One master, two replicas, one real client per server: writes go to the
// master, WAIT confirms them, reads come from the replicas.
func TestReplicationWithGoRedis(t *testing.T) {
	start := func(configure func(*core.Config)) (*core.Server, *redis.Client) {
		dir := t.TempDir()
		srv, err := startServerWith(func(c *core.Config) {
			c.Dir = dir
			if configure != nil {
				configure(c)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = srv.Close() })
		return srv, newClient(t, srv.Addr().String())
	}
	srv, master := start(nil)
	if err := master.HSet(ctx, "user:1", "name", "an", "age", 30).Err(); err != nil {
		t.Fatal(err)
	}
	host, port, _ := strings.Cut(srv.Addr().String(), ":")
	_, r1 := start(func(c *core.Config) { c.ReplicaOf = host + " " + port })
	_, r2 := start(nil)
	if err := r2.SlaveOf(ctx, host, port).Err(); err != nil {
		t.Fatal(err)
	}

	// WAIT concerns the writes of its own connection.
	conn := master.Conn()
	defer conn.Close()
	deadline := time.Now().Add(15 * time.Second)
	for {
		conn.Set(ctx, "k", "v", 0)
		if n := conn.Wait(ctx, 2, time.Second).Val(); n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the replicas never acknowledged")
		}
	}
	for i, r := range []*redis.Client{r1, r2} {
		if got := r.HGetAll(ctx, "user:1").Val(); got["name"] != "an" || got["age"] != "30" {
			t.Errorf("replica %d: user:1 = %v", i+1, got)
		}
		if got := r.Get(ctx, "k").Val(); got != "v" {
			t.Errorf("replica %d: k = %q", i+1, got)
		}
		if err := r.Set(ctx, "k", "x", 0).Err(); !strings.HasPrefix(errText(err), "READONLY") {
			t.Errorf("replica %d: SET = %v", i+1, err)
		}
	}

	if err := r1.SlaveOf(ctx, "NO", "ONE").Err(); err != nil {
		t.Fatal(err)
	}
	if err := r1.Set(ctx, "k", "promoted", 0).Err(); err != nil {
		t.Fatalf("write after the promotion: %v", err)
	}
}
