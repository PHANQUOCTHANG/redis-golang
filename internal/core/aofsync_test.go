package core

import (
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
)

// With appendfsync everysec, writes are refused while the background fsync
// fails, reads go on, and writes are accepted again once an fsync works.
func TestEverysecFsyncErrorRefusesWrites(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 0
	cfg.Dir = t.TempDir()
	cfg.AppendOnly = true
	cfg.AppendFsync = aof.FsyncEverySec
	s := New(cfg, quietLogger())
	var broken atomic.Bool
	s.testAOFSync = func(f *os.File) error {
		if broken.Load() {
			return errors.New("input/output error")
		}
		return f.Sync()
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	c := dial(t, s)
	// waitSet repeats SET k <val> until its reply is want.
	waitSet := func(val, want string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			got := c.do("SET", "k", val)
			if got == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("SET = %s, want %s", got, want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	const misconf = "MISCONF Errors writing to the AOF file: input/output error"

	c.do("SET", "k", "before")
	c.do("MULTI")
	c.do("SET", "k", "queued")
	broken.Store(true)
	d := dial(t, s)
	d.do("SET", "other", "v") // something to fsync
	deadline := time.Now().Add(5 * time.Second)
	for !strings.HasPrefix(d.do("SET", "other", "v"), "-MISCONF") {
		if time.Now().After(deadline) {
			t.Fatal("the background fsync fails and writes are still accepted")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := c.do("EXEC"); got != "-EXECABORT Transaction discarded because of: "+misconf {
		t.Fatalf("EXEC = %s", got)
	}
	waitSet("during", "-"+misconf)
	if got := c.do("GET", "k"); got != `"before"` {
		t.Fatalf("GET = %s", got)
	}
	if got := c.do("INFO", "persistence"); !strings.Contains(got, "aof_last_write_status:err") {
		t.Fatalf("INFO persistence = %s", got)
	}

	broken.Store(false)
	waitSet("after", "+OK")
	if got := c.do("INFO", "persistence"); !strings.Contains(got, "aof_last_write_status:ok") {
		t.Fatalf("INFO persistence after recovery = %s", got)
	}
}
