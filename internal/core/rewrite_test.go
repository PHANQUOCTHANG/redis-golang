package core

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
)

func readManifest(t *testing.T, dir string) *aof.Manifest {
	t.Helper()
	m, ok, err := aof.ReadManifest(aof.Config{Dir: filepath.Join(dir, "appendonlydir"), Prefix: "appendonly.aof"})
	if err != nil || !ok {
		t.Fatalf("manifest: ok=%v err=%v", ok, err)
	}
	return m
}

// waitBase waits until a rewrite to base seq has finished. That takes two
// manifest writes: the first names the new base and marks the replaced files
// as history, the second drops them once they are deleted, so a manifest
// that still lists history is not finished yet.
func waitBase(t *testing.T, dir string, seq int64) *aof.Manifest {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		m, ok, _ := aof.ReadManifest(aof.Config{Dir: filepath.Join(dir, "appendonlydir"), Prefix: "appendonly.aof"})
		if ok && m.Base != nil && m.Base.Seq >= seq && len(m.History) == 0 {
			return m
		}
		if time.Now().After(deadline) {
			t.Fatalf("no base %d in the manifest", seq)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func aofFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, "appendonlydir"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestFirstStartWritesABase(t *testing.T) {
	dir := t.TempDir()
	aofServer(t, dir, nil)
	m := readManifest(t, dir)
	if m.Base == nil || m.Base.Seq != 1 || len(m.Incrs) != 1 || m.Incrs[0].Seq != 1 {
		t.Fatalf("manifest:\n%s", m.Encode())
	}
}

// Writes keep coming in during the rewrite, in several databases; none of
// them may be lost, whether they landed before or after the snapshot.
func TestRewriteWhileWriting(t *testing.T) {
	dir := t.TempDir()
	s := aofServer(t, dir, func(c *Config) { c.AppendFsync = aof.FsyncEverySec })
	c := dial(t, s)
	var b strings.Builder
	for i := range 30000 {
		b.WriteString(encode("SET", fmt.Sprint("k", i), "v"))
	}
	b.WriteString(encode("BGREWRITEAOF"))
	for i := range 3000 {
		b.WriteString(encode("SELECT", fmt.Sprint(i%3)))
		b.WriteString(encode("INCR", "counter"))
		b.WriteString(encode("RPUSH", "list", fmt.Sprint(i)))
		b.WriteString(encode("DEL", fmt.Sprint("k", i)))
		b.WriteString(encode("SET", fmt.Sprint("k", i), "new", "EX", "1000"))
	}
	b.WriteString(encode("ECHO", "done"))
	c.send(b.String())
	for c.read() != `"done"` {
	}
	m := waitBase(t, dir, 2)
	if len(m.Incrs) != 1 || m.Incrs[0].Seq != 2 || len(m.History) != 0 {
		t.Fatalf("manifest after rewrite:\n%s", m.Encode())
	}
	// The replaced files are deleted.
	for _, name := range aofFiles(t, dir) {
		if strings.Contains(name, ".1.") {
			t.Fatalf("%s left behind: %v", name, aofFiles(t, dir))
		}
	}
	c.do("SELECT", "5")
	c.do("SET", "after", "rewrite")
	_ = s.Close()
	now := time.Now().UnixMilli()
	want := s.keyspace.Digest(now)

	s2 := aofServer(t, dir, nil)
	waitLoaded(t, s2)
	_ = s2.Close()
	if got := s2.keyspace.Digest(now); got != want {
		t.Fatal("dataset after restart differs from the one before")
	}
}

// A rewrite that never completes (server stopped meanwhile) leaves an AOF
// that still loads completely: old base, old incr, and the new incr file.
func TestInterruptedRewriteLosesNothing(t *testing.T) {
	dir := t.TempDir()
	s := aofServer(t, dir, nil)
	hold := make(chan struct{})
	s.testBGJob = func() { <-hold }
	c := dial(t, s)
	c.do("SET", "before", "1")
	if got := c.do("BGREWRITEAOF"); got != "+Background append only file rewriting started" {
		t.Fatalf("BGREWRITEAOF = %s", got)
	}
	if got := c.do("BGREWRITEAOF"); got != "-ERR Background append only file rewriting already in progress" {
		t.Fatalf("second BGREWRITEAOF = %s", got)
	}
	if got := c.do("BGSAVE"); !strings.HasPrefix(got, "-ERR Another child process is active") {
		t.Fatalf("BGSAVE during rewrite = %s", got)
	}
	c.do("SET", "during", "2")
	m := readManifest(t, dir)
	if m.Base.Seq != 1 || len(m.Incrs) != 2 {
		t.Fatalf("manifest during the rewrite:\n%s", m.Encode())
	}
	close(hold)
	_ = s.Close() // cancels the job: the new base is dropped
	for _, name := range aofFiles(t, dir) {
		if strings.Contains(name, ".2.base") || strings.HasPrefix(name, "temp-") {
			t.Fatalf("%s left behind", name)
		}
	}

	s2 := aofServer(t, dir, nil)
	waitLoaded(t, s2)
	c = dial(t, s2)
	if got := c.do("MGET", "before", "during"); got != `["1" "2"]` {
		t.Fatalf("MGET = %s", got)
	}
}

func TestRewriteScheduledAfterBGSave(t *testing.T) {
	dir := t.TempDir()
	s := aofServer(t, dir, nil)
	hold := make(chan struct{})
	var jobs atomic.Int32
	s.testBGJob = func() { // hold the BGSAVE only
		if jobs.Add(1) == 1 {
			<-hold
		}
	}
	c := dial(t, s)
	c.do("SET", "k", "v")
	c.do("BGSAVE")
	if got := c.do("BGREWRITEAOF"); got != "+Background append only file rewriting scheduled" {
		t.Fatalf("BGREWRITEAOF during BGSAVE = %s", got)
	}
	close(hold)
	waitBase(t, dir, 2)
}

func TestAutomaticRewrite(t *testing.T) {
	dir := t.TempDir()
	s := aofServer(t, dir, func(c *Config) {
		c.AppendFsync = aof.FsyncNo
		c.AutoAOFRewritePercentage = 100
		c.AutoAOFRewriteMinSize = 16 << 10
	})
	c := dial(t, s)
	// The same key over and over: the AOF grows, the dataset does not.
	var b strings.Builder
	for i := range 2000 {
		b.WriteString(encode("SET", "k", fmt.Sprint(i)))
	}
	b.WriteString(encode("ECHO", "done"))
	c.send(b.String())
	for c.read() != `"done"` {
	}
	waitBase(t, dir, 2)
	if got := c.do("GET", "k"); got != `"1999"` {
		t.Fatalf("GET k = %s", got)
	}
}

func TestRewriteWithAOFOff(t *testing.T) {
	dir := t.TempDir()
	s := rdbServer(t, dir, nil)
	c := dial(t, s)
	c.do("SET", "k", "v")
	if got := c.do("BGREWRITEAOF"); got != "+Background append only file rewriting started" {
		t.Fatalf("BGREWRITEAOF = %s", got)
	}
	waitBase(t, dir, 1)
	_ = s.Close()

	s = aofServer(t, dir, nil)
	waitLoaded(t, s)
	if got := dial(t, s).do("GET", "k"); got != `"v"` {
		t.Fatalf("GET k = %s", got)
	}
}

// Turning the AOF on keeps what only the RDB file had: the first AOF base
// is a snapshot of the loaded dataset.
func TestTurningAOFOnKeepsRDBData(t *testing.T) {
	dir := t.TempDir()
	s := rdbServer(t, dir, nil)
	dial(t, s).do("SET", "only-in-rdb", "1")
	dial(t, s).do("SAVE")
	_ = s.Close()

	for range 2 { // the second start loads the AOF alone
		s = aofServer(t, dir, nil)
		waitLoaded(t, s)
		if got := dial(t, s).do("GET", "only-in-rdb"); got != `"1"` {
			t.Fatalf("GET = %s", got)
		}
		_ = s.Close()
		os.Remove(filepath.Join(dir, "dump.rdb"))
	}
}
