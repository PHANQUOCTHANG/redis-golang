package core

import (
	"math"
	"strings"
	"testing"
)

func TestParseMemoryLimits(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want int64
	}{
		{"0", 0},
		{"1k", 1000},
		{"1kb", 1024},
		{"64MB", 64 << 20},
		{"8589934591gb", 8589934591 << 30}, // the largest whole number of GB
		{"9223372036854775807", 1<<63 - 1},
	} {
		if got, err := ParseMemory(tc.in); err != nil || got != tc.want {
			t.Errorf("ParseMemory(%q) = %d, %v, want %d", tc.in, got, err, tc.want)
		}
	}
	// The product does not fit in 64 bits.
	for _, in := range []string{"8589934592gb", "9999999999gb", "9223372036854775807kb", "18014398509481985kb", "9223372036854775808"} {
		if got, err := ParseMemory(in); err == nil {
			t.Errorf("ParseMemory(%q) = %d, want an error", in, got)
		}
	}
}

func TestConfigSetRefusesHugeMaxMemory(t *testing.T) {
	c := dial(t, startServer(t, nil))
	c.do("CONFIG", "SET", "maxmemory", "100mb")
	if got := c.do("CONFIG", "SET", "maxmemory", "9999999999gb"); !strings.Contains(got, "argument must be a memory value") {
		t.Errorf("CONFIG SET maxmemory 9999999999gb = %q", got)
	}
	if got := c.do("CONFIG", "GET", "maxmemory"); !strings.Contains(got, "104857600") {
		t.Errorf("maxmemory changed: %q", got)
	}
}

// The backlog is allocated at once, so a size the machine cannot hold used
// to kill a master that has a replica.
func TestConfigSetBacklogSize(t *testing.T) {
	master := replServer(t, nil)
	rep := replServer(t, replicaOfServer(master))
	waitLink(t, rep)
	c := dial(t, master)
	c.do("SET", "k", "before")

	for _, size := range []string{"8000000gb", "9999999999gb", "1025mb", "0"} {
		if got := c.do("CONFIG", "SET", "repl-backlog-size", size); !strings.HasPrefix(got, "-ERR CONFIG SET failed") {
			t.Errorf("CONFIG SET repl-backlog-size %s = %q, want an error", size, got)
		}
	}
	if got := c.do("CONFIG", "GET", "repl-backlog-size"); !strings.Contains(got, "1048576") {
		t.Errorf("repl-backlog-size changed: %q", got)
	}

	// Valid sizes apply, and the replica keeps following.
	for _, size := range []string{"2mb", "16kb"} {
		if got := c.do("CONFIG", "SET", "repl-backlog-size", size); got != "+OK" {
			t.Fatalf("CONFIG SET repl-backlog-size %s = %q", size, got)
		}
		want, _ := ParseMemory(size)
		if got := onExecutor(master, func() int { return master.repl.backlog.Size() }); int64(got) != want {
			t.Errorf("backlog of %d bytes after setting %s", got, size)
		}
		c.do("SET", "k", size)
	}
	waitSame(t, master, rep)
	if n := syncs(master); n.full != 1 {
		t.Errorf("%d full resynchronizations, want 1", n.full)
	}
}

func TestLoadConfigRefusesHugeSizes(t *testing.T) {
	for _, args := range [][]string{
		{"--repl-backlog-size", "8000000gb"},
		{"--maxmemory", "9999999999gb"},
		{"--client-output-buffer-limit", "normal 9999999999gb 0 0"},
	} {
		cfg := DefaultConfig()
		if err := LoadConfig(&cfg, args); err == nil {
			t.Errorf("LoadConfig(%q) succeeded", args)
		}
	}
}

func TestGoMemoryLimit(t *testing.T) {
	const noLimit = math.MaxInt64
	for _, tc := range []struct{ maxMemory, want int64 }{
		{0, noLimit},
		{100 << 20, 125<<20 + goMemoryHeadroom},
		{math.MaxInt64, noLimit}, // the sum would overflow
		{math.MaxInt64 / 5 * 4, noLimit},
	} {
		if got := goMemoryLimit(tc.maxMemory); got != tc.want {
			t.Errorf("goMemoryLimit(%d) = %d, want %d", tc.maxMemory, got, tc.want)
		}
	}
}
