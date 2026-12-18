package core

import (
	"strconv"
	"strings"
	"testing"
)

// parseInfo reads INFO's text the way monitoring tools do: "# Section"
// headers, "key:value" lines, CRLF line ends.
func parseInfo(t *testing.T, raw string) map[string]map[string]string {
	t.Helper()
	raw = strings.TrimPrefix(strings.TrimSuffix(raw, `"`), `"`)
	raw, _ = strconv.Unquote(`"` + raw + `"`)
	out := map[string]map[string]string{}
	var cur map[string]string
	for _, line := range strings.Split(raw, "\r\n") {
		switch {
		case line == "":
		case strings.HasPrefix(line, "# "):
			cur = map[string]string{}
			out[strings.ToLower(line[2:])] = cur
		default:
			k, v, ok := strings.Cut(line, ":")
			if !ok || cur == nil || strings.ContainsAny(k, " \t") {
				t.Fatalf("bad INFO line %q", line)
			}
			cur[k] = v
		}
	}
	return out
}

func TestInfo(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	c.do("SET", "a", "1")
	c.do("SET", "b", "2", "EX", "100")
	c.do("SELECT", "3")
	c.do("SET", "c", "3")
	c.do("GET", "c")
	c.do("GET", "missing")

	all := parseInfo(t, c.do("INFO"))
	for _, sec := range []string{"server", "clients", "memory", "persistence", "stats", "replication", "keyspace"} {
		if all[sec] == nil {
			t.Fatalf("section %s missing: %v", sec, all)
		}
	}
	if got := all["keyspace"]["db0"]; got != "keys=2,expires=1,avg_ttl=0" {
		t.Errorf("db0 = %q", got)
	}
	if got := all["keyspace"]["db3"]; got != "keys=1,expires=0,avg_ttl=0" {
		t.Errorf("db3 = %q", got)
	}
	st := all["stats"]
	if st["keyspace_hits"] != "1" || st["keyspace_misses"] != "1" || st["total_connections_received"] != "1" {
		t.Errorf("stats = %v", st)
	}
	if n, _ := strconv.Atoi(st["total_commands_processed"]); n != 6 {
		t.Errorf("total_commands_processed = %s, want 6 (INFO counts once it ran)", st["total_commands_processed"])
	}
	if all["clients"]["connected_clients"] != "1" || all["replication"]["role"] != "master" {
		t.Errorf("clients %v, replication %v", all["clients"], all["replication"])
	}
	if used, _ := strconv.Atoi(all["memory"]["used_memory"]); used <= 0 {
		t.Errorf("used_memory = %q", all["memory"]["used_memory"])
	}
	if port := all["server"]["tcp_port"]; port != strings.Split(s.Addr().String(), ":")[1] {
		t.Errorf("tcp_port = %s", port)
	}

	// Sections by name, any case; unknown names are ignored.
	some := parseInfo(t, c.do("INFO", "MEMORY", "keyspace", "nosuch"))
	if len(some) != 2 || some["memory"] == nil || some["keyspace"] == nil {
		t.Fatalf("INFO memory keyspace: %v", some)
	}
	if got := c.do("INFO", "nosuch"); got != `""` {
		t.Fatalf("INFO nosuch = %s", got)
	}

	// CONFIG RESETSTAT zeroes the counters.
	c.do("CONFIG", "RESETSTAT")
	st = parseInfo(t, c.do("INFO", "stats"))["stats"]
	if st["keyspace_hits"] != "0" || st["keyspace_misses"] != "0" || st["total_connections_received"] != "0" {
		t.Errorf("after RESETSTAT: %v", st)
	}
}

func TestInfoRESP3IsVerbatim(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	c.do("HELLO", "3")
	if got := c.do("INFO", "replication"); !strings.HasPrefix(got, `="txt:# Replication\r\nrole:master`) {
		t.Fatalf("INFO in RESP3 = %s", got)
	}
}

func TestSlowlog(t *testing.T) {
	s := startServer(t, func(c *Config) { c.SlowlogLogSlowerThan = 0 })
	c := dial(t, s)
	c.do("SET", "k", "v")
	c.do("AUTH", "secret") // never logged: it carries a password
	long := strings.Repeat("x", 200)
	args := []string{"RPUSH", "list", long}
	for i := range 40 {
		args = append(args, strconv.Itoa(i))
	}
	c.do(args...)
	if got := c.do("SLOWLOG", "LEN"); got != ":2" {
		t.Fatalf("SLOWLOG LEN = %s", got)
	}
	// SLOWLOG LEN was logged too, after it ran.
	got := c.do("SLOWLOG", "GET", "2")
	// Newest first; at most 32 arguments, each at most 128 bytes.
	want := `"RPUSH" "list" "` + strings.Repeat("x", 128) + `... (72 more bytes)" "0" "1"`
	if !strings.Contains(got, want) || !strings.Contains(got, `"... (12 more arguments)"]`) {
		t.Fatalf("SLOWLOG GET 1 = %s", got)
	}
	if !strings.HasPrefix(got, "[[:2 ") || !strings.Contains(got, `["SLOWLOG" "LEN"]`) {
		t.Fatalf("newest entry should be SLOWLOG LEN, id 2: %s", got)
	}
	if got := c.do("SLOWLOG", "GET", "-1"); !strings.Contains(got, `["SET" "k" "v"]`) {
		t.Fatalf("SLOWLOG GET -1 = %s", got)
	}
	// slowlog-max-len trims the oldest entries.
	c.do("CONFIG", "SET", "slowlog-max-len", "1")
	if got := c.do("SLOWLOG", "GET", "-1"); !strings.HasPrefix(got, `[[:`) || strings.Count(got, `"127.0.0.1:`) != 1 {
		t.Fatalf("after max-len 1: %s", got)
	}
	c.do("CONFIG", "SET", "slowlog-log-slower-than", "-1")
	c.do("SLOWLOG", "RESET")
	c.do("PING")
	if got := c.do("SLOWLOG", "LEN"); got != ":0" {
		t.Fatalf("disabled slowlog has %s entries", got)
	}
}
