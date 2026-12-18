package integration

import (
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
)

func protoClient(t *testing.T, addr string, proto int, password string) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{
		Addr: addr, Protocol: proto, Password: password,
		DialTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
	})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// The same commands through a RESP2 and a RESP3 go-redis client give the
// same results: go-redis decodes maps, sets, doubles and nested score
// pairs, which only RESP3 sends.
func TestRESP2AndRESP3Agree(t *testing.T) {
	t.Parallel()
	results := map[int][]any{}
	for _, proto := range []int{2, 3} {
		rdb := protoClient(t, sharedAddr, proto, "")
		k := key(t, "p") + itoa(proto)
		rdb.HSet(ctx, k+"h", "a", "1", "b", "2")
		rdb.SAdd(ctx, k+"s", "x")
		rdb.ZAdd(ctx, k+"z", redis.Z{Score: 1.5, Member: "m"}, redis.Z{Score: 2, Member: "n"})
		results[proto] = []any{
			rdb.HGetAll(ctx, k+"h").Val(),
			rdb.SMembers(ctx, k+"s").Val(),
			rdb.ZScore(ctx, k+"z", "m").Val(),
			rdb.ZRangeWithScores(ctx, k+"z", 0, -1).Val(),
			rdb.ZIncrBy(ctx, k+"z", 1, "m").Val(),
			rdb.ZMScore(ctx, k+"z", "m", "nope").Val(),
			rdb.ZPopMin(ctx, k+"z", 1).Val(),
			rdb.Get(ctx, k+"missing").Err(),
		}
	}
	if !reflect.DeepEqual(results[2], results[3]) {
		t.Fatalf("RESP2 and RESP3 disagree:\nRESP2: %v\nRESP3: %v", results[2], results[3])
	}
}

// go-redis authenticates with HELLO 3 AUTH when a password is set.
func TestRESP3WithPassword(t *testing.T) {
	t.Parallel()
	cfg := core.DefaultConfig()
	cfg.Port = 0
	cfg.RequirePass = "s3cret"
	srv := core.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	addr := srv.Addr().String()

	for _, proto := range []int{2, 3} {
		ok := protoClient(t, addr, proto, "s3cret")
		if err := ok.Set(ctx, "k", "v", 0).Err(); err != nil {
			t.Fatalf("RESP%d with the right password: %v", proto, err)
		}
	}
	bad := protoClient(t, addr, 3, "wrong")
	if err := bad.Ping(ctx).Err(); err == nil || err.Error() != "WRONGPASS invalid username-password pair or user is disabled." {
		t.Fatalf("wrong password: err = %v", err)
	}
}
