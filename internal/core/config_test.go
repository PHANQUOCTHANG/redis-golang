package core

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
)

func TestSplitArgs(t *testing.T) {
	for _, c := range []struct {
		line string
		want []string
	}{
		{`port 6380`, []string{"port", "6380"}},
		{`  save   900 1  `, []string{"save", "900", "1"}},
		{`save ""`, []string{"save", ""}},
		{`requirepass "a b\"c\n\x41"`, []string{"requirepass", "a b\"c\nA"}},
		{`requirepass 'a "b' x`, []string{"requirepass", `a "b`, "x"}},
	} {
		got, err := SplitArgs(c.line)
		if err != nil || strings.Join(got, "|") != strings.Join(c.want, "|") {
			t.Errorf("SplitArgs(%q) = %q, %v; want %q", c.line, got, err, c.want)
		}
	}
	for _, bad := range []string{`a "b`, `a 'b`, `a "b"c`} {
		if _, err := SplitArgs(bad); err == nil {
			t.Errorf("SplitArgs(%q) accepted", bad)
		}
	}
}

func TestLoadConfigFileThenOptions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "redis.conf")
	conf := `# a comment
port 7000
bind 0.0.0.0
appendonly yes
appendfsync always
maxmemory 100mb
maxmemory-policy ALLKEYS-LRU
save 900 1
save 300 10
requirepass "secret pass"
client-output-buffer-limit pubsub 64mb 16mb 30
`
	if err := os.WriteFile(path, []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.Save, _ = ParseSaveParams("3600 1")
	err := LoadConfig(&cfg, []string{path, "--port", "7001", "--maxmemory-samples", "10", "--save", "60", "100"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConfigFile != path || cfg.Port != 7001 || cfg.Bind != "0.0.0.0" || !cfg.AppendOnly ||
		cfg.AppendFsync != aof.FsyncAlways || cfg.MaxMemory != 100<<20 || cfg.MaxMemoryPolicy != db.AllKeysLRU ||
		cfg.MaxMemorySamples != 10 || cfg.RequirePass != "secret pass" {
		t.Fatalf("config: %+v", cfg)
	}
	// The first save line replaces the default rules, the next ones add up.
	if got := formatSaveParams(cfg.Save); got != "900 1 300 10 60 100" {
		t.Fatalf("save = %q", got)
	}
	if l := cfg.OutputLimitPubSub; l.Hard != 64<<20 || l.Soft != 16<<20 || l.SoftFor.Seconds() != 30 {
		t.Fatalf("pubsub limit = %+v", l)
	}

	// save "" on the command line removes every rule.
	cfg = DefaultConfig()
	if err := LoadConfig(&cfg, []string{"--save", "900 1", "--save", ""}); err != nil || len(cfg.Save) != 0 {
		t.Fatalf("save \"\": %v, %v", cfg.Save, err)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	for _, args := range [][]string{
		{"--nosuchoption", "1"},
		{"--port", "x"},
		{"--port", "70000"},
		{"--maxmemory", "lots"},
		{"--maxmemory-policy", "lru"},
		{"--appendonly", "maybe"},
		{"--port"},
		{"/no/such/file.conf"},
		{"--port", "1", "2"}, // the words after an option are its value: "1 2"
		{"port", "1"},        // options start with --
	} {
		cfg := DefaultConfig()
		if err := LoadConfig(&cfg, args); err == nil {
			t.Errorf("%q accepted", args)
		}
	}
}

func TestConfigGetSet(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	if got := c.do("CONFIG", "GET", "maxmemory"); got != `["maxmemory" "0"]` {
		t.Fatalf("CONFIG GET maxmemory = %s", got)
	}
	if got := c.do("CONFIG", "GET", "MAXMEMORY-*"); got != `["maxmemory-policy" "noeviction" "maxmemory-samples" "5"]` {
		t.Fatalf("CONFIG GET MAXMEMORY-* = %s", got)
	}
	if got := c.do("CONFIG", "GET", "port", "nosuch"); !strings.HasPrefix(got, `["port" "`) {
		t.Fatalf("CONFIG GET port nosuch = %s", got)
	}
	if got := c.do("CONFIG", "SET", "maxmemory", "10mb", "maxmemory-policy", "allkeys-lfu"); got != "+OK" {
		t.Fatalf("CONFIG SET = %s", got)
	}
	if got := c.do("CONFIG", "GET", "maxmemory"); got != `["maxmemory" "10485760"]` {
		t.Fatalf("after SET: %s", got)
	}
	// The keyspace follows the policy: LFU tracking.
	if lfu := onExecutor(s, func() bool { return s.keyspace.LFU }); !lfu {
		t.Fatal("allkeys-lfu did not switch the keyspace to LFU")
	}
	// All or nothing: a bad value leaves the others unchanged.
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"CONFIG", "SET", "maxmemory", "1mb", "maxmemory-policy", "nope"},
			"-ERR CONFIG SET failed (possibly related to argument 'maxmemory-policy') - argument(s) must be one of the following: " +
				"volatile-lru, volatile-lfu, volatile-random, volatile-ttl, allkeys-lru, allkeys-lfu, allkeys-random, noeviction"},
		{[]string{"CONFIG", "SET", "port", "1"}, "-ERR CONFIG SET failed (possibly related to argument 'port') - can't set immutable config"},
		{[]string{"CONFIG", "SET", "nosuch", "1"}, "-ERR Unknown option or number of arguments for CONFIG SET - 'nosuch'"},
		{[]string{"CONFIG", "SET", "maxmemory", "1", "maxmemory", "2"},
			"-ERR CONFIG SET failed (possibly related to argument 'maxmemory') - duplicate parameter"},
		{[]string{"CONFIG", "SET", "maxmemory-samples", "0"},
			"-ERR CONFIG SET failed (possibly related to argument 'maxmemory-samples') - argument must be between 1 and 64 inclusive"},
		{[]string{"CONFIG", "SET", "maxmemory", "1", "x"}, "-ERR syntax error"},
	} {
		if got := c.do(tc.args...); got != tc.want {
			t.Errorf("%q = %s\nwant %s", tc.args, got, tc.want)
		}
	}
	if got := c.do("CONFIG", "GET", "maxmemory"); got != `["maxmemory" "10485760"]` {
		t.Fatalf("a failed CONFIG SET changed maxmemory: %s", got)
	}
}

// CONFIG SET maxmemory below the dataset starts evicting at once, even
// with no command coming: the cron goes on until it fits.
func TestConfigSetMaxMemoryEvicts(t *testing.T) {
	s := startServer(t, func(c *Config) { c.MaxMemoryPolicy = db.AllKeysRandom })
	c := dial(t, s)
	var pipe strings.Builder
	for i := range 5000 {
		pipe.WriteString(encode("SET", "k"+strconv.Itoa(i), strings.Repeat("v", 200)))
	}
	c.send(pipe.String())
	for range 5000 {
		c.read()
	}
	if got := c.do("CONFIG", "SET", "maxmemory", "200kb"); got != "+OK" {
		t.Fatal(got)
	}
	// Each turn evicts for a limited time, so a slow machine needs more of
	// them: wait on the result, not on a number of turns.
	waitFor(t, func() bool { return usedMemory(s) <= 200<<10 })
}
