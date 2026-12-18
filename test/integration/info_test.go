package integration

import (
	"strings"
	"testing"
)

func TestInfoWithGoRedis(t *testing.T) {
	t.Parallel()
	rdb := isolatedClient(t)
	rdb.Set(ctx, "k", "v", 0)
	// go-redis negotiates RESP3: INFO comes back as a verbatim string.
	info, err := rdb.Info(ctx, "keyspace", "memory").Result()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(info, "# Keyspace\r\ndb0:keys=1,expires=0,avg_ttl=0\r\n") || !strings.Contains(info, "used_memory:") {
		t.Fatalf("INFO = %q", info)
	}
	m, err := rdb.InfoMap(ctx, "stats").Result()
	if err != nil || m["Stats"]["total_connections_received"] == "" {
		t.Fatalf("InfoMap = %v, %v", m, err)
	}
}

func TestSlowlogWithGoRedis(t *testing.T) {
	t.Parallel()
	rdb := isolatedClient(t)
	rdb.ConfigSet(ctx, "slowlog-log-slower-than", "0")
	rdb.Set(ctx, "k", "v", 0)
	logs, err := rdb.SlowLogGet(ctx, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, l := range logs {
		if len(l.Args) == 3 && l.Args[0] == "set" && l.ClientName == "" && strings.HasPrefix(l.ClientAddr, "127.0.0.1:") {
			found = true
		}
	}
	if !found {
		t.Fatalf("SET not in the slowlog: %+v", logs)
	}
}
