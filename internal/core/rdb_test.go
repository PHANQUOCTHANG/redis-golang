package core

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
)

func rdbServer(t *testing.T, dir string, mutate func(*Config)) *Server {
	t.Helper()
	return startServer(t, func(c *Config) {
		c.Dir = dir
		if mutate != nil {
			mutate(c)
		}
	})
}

func waitFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !fileExists(path) {
		if time.Now().After(deadline) {
			t.Fatalf("%s not written", path)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSaveAndRestartFromRDB(t *testing.T) {
	dir := t.TempDir()
	s := rdbServer(t, dir, nil)
	c := dial(t, s)
	c.do("SET", "s", "v")
	c.do("SET", "ttl", "v", "EX", "1000")
	c.do("SET", "short", "v", "PX", "300")
	c.do("RPUSH", "l", "a", "b")
	c.do("SELECT", "7")
	c.do("HSET", "h", "f", "1")
	c.do("SADD", "set", "x", "y")
	c.do("ZADD", "z", "1.5", "a", "-inf", "b")
	if got := c.do("SAVE"); got != "+OK" {
		t.Fatalf("SAVE = %s", got)
	}
	if got := c.do("LASTSAVE"); !strings.HasPrefix(got, ":") {
		t.Fatalf("LASTSAVE = %s", got)
	}
	c.do("SET", "after", "not saved")
	_ = s.Close()

	time.Sleep(350 * time.Millisecond) // "short" expires before the restart
	now := time.Now().UnixMilli()
	want := s.keyspace.Digest(now)
	want = strings.Replace(want, "\"after\" string \"not saved\"\n", "", 1)

	s2 := rdbServer(t, dir, nil)
	waitLoaded(t, s2)
	_ = s2.Close()
	if got := s2.keyspace.Digest(now); got != want {
		t.Fatalf("after restart:\n%s\nwant\n%s", got, want)
	}
	if s2.keyspace.DB(0).Len() != 3 {
		t.Fatalf("expired key loaded: %d keys in db0", s2.keyspace.DB(0).Len())
	}
}

// BGSAVE writes the dataset as it was when the command ran, while clients
// keep modifying the same keys (run with -race: the background goroutine
// must never read what the executor writes).
func TestBGSaveIsAPointInTimeSnapshot(t *testing.T) {
	dir := t.TempDir()
	s := rdbServer(t, dir, nil)
	c := dial(t, s)
	var b strings.Builder
	for i := range 20000 {
		k := fmt.Sprint(i)
		b.WriteString(encode("SET", "s"+k, "v"))
		b.WriteString(encode("RPUSH", "l", k))
		b.WriteString(encode("HSET", "h", k, "v"))
	}
	b.WriteString(encode("ECHO", "done"))
	c.send(b.String())
	for c.read() != `"done"` {
	}

	// BGSAVE and, in the same pipeline, writes to the keys being saved.
	b.Reset()
	b.WriteString(encode("BGSAVE"))
	b.WriteString(encode("BGSAVE")) // a save is running
	for i := range 2000 {
		k := fmt.Sprint(i)
		b.WriteString(encode("APPEND", "s"+k, "x"))
		b.WriteString(encode("SETRANGE", "s"+k, "0", "Z"))
		b.WriteString(encode("LSET", "l", k, "changed"))
		b.WriteString(encode("HSET", "h", k, "changed"))
		b.WriteString(encode("DEL", "s"+fmt.Sprint(i+10000)))
	}
	b.WriteString(encode("ECHO", "done"))
	c.send(b.String())
	if got := c.read(); got != "+Background saving started" {
		t.Fatalf("BGSAVE = %s", got)
	}
	if got := c.read(); got != "-ERR Background save already in progress" {
		t.Fatalf("second BGSAVE = %s", got)
	}
	for c.read() != `"done"` {
	}
	waitFile(t, filepath.Join(dir, "dump.rdb"))
	_ = s.Close()

	s2 := rdbServer(t, dir, nil)
	waitLoaded(t, s2)
	_ = s2.Close()
	got := s2.keyspace.Digest(time.Now().UnixMilli())
	if strings.Contains(got, "changed") || strings.Contains(got, `string "vx"`) || strings.Contains(got, `string "Z`) {
		t.Fatal("the snapshot contains writes made after BGSAVE")
	}
	if n := s2.keyspace.DB(0).Len(); n != 20002 {
		t.Fatalf("%d keys in the snapshot, want 20002", n)
	}
	for _, line := range []string{`"s5" string "v"`, `"s10500" string "v"`} {
		if !strings.Contains(got, line) {
			t.Fatalf("snapshot lacks %s", line)
		}
	}
}

func TestSavePointTriggersBGSave(t *testing.T) {
	dir := t.TempDir()
	s := rdbServer(t, dir, func(c *Config) { c.Save = []SaveParam{{Seconds: 1, Changes: 2}} })
	c := dial(t, s)
	c.do("SET", "a", "1")
	time.Sleep(1200 * time.Millisecond)
	if fileExists(filepath.Join(dir, "dump.rdb")) {
		t.Fatal("saved after 1 change; the rule asks for 2")
	}
	c.do("SET", "b", "2")
	waitFile(t, filepath.Join(dir, "dump.rdb"))
}

func TestFailedBGSaveStopsWrites(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing") // cannot create files there
	s := rdbServer(t, dir, func(c *Config) { c.Save = []SaveParam{{Seconds: 3600, Changes: 1}} })
	c := dial(t, s)
	if got := c.do("SAVE"); got != "-ERR" {
		t.Fatalf("SAVE in a missing directory = %s", got)
	}
	if got := c.do("SET", "k", "v"); got != "+OK" {
		t.Fatalf("a failed SAVE does not stop writes (only BGSAVE does): SET = %s", got)
	}
	c.do("DEL", "k")
	if got := c.do("BGSAVE"); got != "+Background saving started" {
		t.Fatalf("BGSAVE = %s", got)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := c.do("SET", "k", "v")
		if strings.HasPrefix(got, "-MISCONF Redis is configured to save RDB snapshots") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("SET after a failed BGSAVE = %s", got)
		}
		c.do("DEL", "k")
		time.Sleep(5 * time.Millisecond)
	}
	if got := c.do("GET", "k"); strings.HasPrefix(got, "-") {
		t.Fatalf("reads must still work: GET = %s", got)
	}
	// Once a save works again, writes are accepted.
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if got := c.do("SAVE"); got != "+OK" {
		t.Fatalf("SAVE = %s", got)
	}
	if got := c.do("SET", "k", "v"); got != "+OK" {
		t.Fatalf("SET = %s", got)
	}
}

func TestAOFIsPreferredOverRDB(t *testing.T) {
	dir := t.TempDir()
	s := rdbServer(t, dir, nil)
	c := dial(t, s)
	c.do("SET", "from", "rdb")
	c.do("SAVE")
	_ = s.Close()

	s = aofServer(t, dir, nil) // no AOF yet: loads the RDB, then starts the AOF
	waitLoaded(t, s)
	c = dial(t, s)
	if got := c.do("GET", "from"); got != `"rdb"` {
		t.Fatalf("GET from = %s", got)
	}
	c.do("SET", "from", "aof")
	_ = s.Close()

	s = aofServer(t, dir, nil)
	waitLoaded(t, s)
	if got := dial(t, s).do("GET", "from"); got != `"aof"` {
		t.Fatalf("with both files: GET from = %s, want the AOF's value", got)
	}
}

func TestDamagedRDBStopsTheServer(t *testing.T) {
	dir := t.TempDir()
	s := rdbServer(t, dir, nil)
	dial(t, s).do("SET", "k", "v")
	dial(t, s).do("SAVE")
	_ = s.Close()
	path := filepath.Join(dir, "dump.rdb")
	data, _ := os.ReadFile(path)
	data[len(data)-12] ^= 1
	os.WriteFile(path, data, 0o644)

	s = rdbServer(t, dir, nil)
	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("server started on a damaged RDB file")
	}
	if s.Err() == nil {
		t.Fatal("no error")
	}
}

var _ = aof.FsyncNo
