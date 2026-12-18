package core

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

// aofServer starts a server with appendonly yes in dir.
func aofServer(t *testing.T, dir string, mutate func(*Config)) *Server {
	t.Helper()
	return startServer(t, func(c *Config) {
		c.Dir = dir
		c.AppendOnly = true
		c.AppendFsync = aof.FsyncAlways
		if mutate != nil {
			mutate(c)
		}
	})
}

// waitLoaded polls with PING until the server is out of the loading state.
func waitLoaded(t *testing.T, s *Server) {
	t.Helper()
	c := dial(t, s)
	deadline := time.Now().Add(10 * time.Second)
	for {
		got := c.do("PING")
		if got == "+PONG" {
			return
		}
		if !strings.HasPrefix(got, "-LOADING") || time.Now().After(deadline) {
			t.Fatalf("PING = %s", got)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func incrFile(dir string) string {
	return filepath.Join(dir, "appendonlydir", "appendonly.aof.1.incr.aof")
}

func TestAOFRestartRebuildsTheDataset(t *testing.T) {
	dir := t.TempDir()
	s := aofServer(t, dir, nil)
	c := dial(t, s)
	c.do("SET", "s", "v", "EX", "1000")
	c.do("RPUSH", "l", "a", "b", "c")
	c.do("LPOP", "l")
	c.do("SELECT", "4")
	c.do("HSET", "h", "f", "1", "g", "2")
	c.do("HINCRBYFLOAT", "h", "f", "0.5")
	c.do("SADD", "set", "a", "b", "c")
	c.do("SPOP", "set")
	c.do("ZADD", "z", "1", "a", "2", "b")
	c.do("ZINCRBY", "z", "5", "a")
	c.do("SELECT", "9")
	c.do("INCRBYFLOAT", "f", "1.1")
	c.do("SET", "gone", "x")
	c.do("DEL", "gone")
	c.do("SET", "short", "x", "PX", "1")
	time.Sleep(5 * time.Millisecond)
	c.do("GET", "short") // expired: propagated as DEL
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	want := s.keyspace.Digest(now)

	s2 := aofServer(t, dir, nil)
	waitLoaded(t, s2)
	_ = s2.Close()
	if got := s2.keyspace.Digest(now); got != want {
		t.Fatalf("after restart:\n%s\nwant\n%s", got, want)
	}
	if !strings.Contains(want, "db4") || !strings.Contains(want, "db9") {
		t.Fatalf("test data incomplete:\n%s", want)
	}
}

func TestAOFReplayIsNotWrittenBack(t *testing.T) {
	dir := t.TempDir()
	s := aofServer(t, dir, nil)
	c := dial(t, s)
	for i := range 100 {
		c.do("SET", fmt.Sprint("k", i), "v")
	}
	_ = s.Close()
	st, _ := os.Stat(incrFile(dir))

	s2 := aofServer(t, dir, nil)
	waitLoaded(t, s2)
	_ = s2.Close()
	st2, _ := os.Stat(incrFile(dir))
	if st2.Size() != st.Size() {
		t.Fatalf("loading changed the AOF: %d → %d bytes", st.Size(), st2.Size())
	}
}

// With appendfsync always, one fsync covers the commands of every client
// handled in the same loop iteration.
func TestAOFAlwaysGroupCommit(t *testing.T) {
	s := aofServer(t, t.TempDir(), nil)
	const clients, perClient = 20, 200
	var wg sync.WaitGroup
	for id := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			nc, err := net.Dial("tcp", s.Addr().String())
			if err != nil {
				t.Error(err)
				return
			}
			defer nc.Close()
			r := resp.NewReader(nc)
			key := fmt.Sprint("counter", id)
			// Small pipelines from many clients at once.
			for range perClient / 10 {
				var b strings.Builder
				for range 10 {
					b.WriteString(encode("INCR", key))
				}
				if _, err := nc.Write([]byte(b.String())); err != nil {
					t.Error(err)
					return
				}
				for range 10 {
					if _, err := r.ReadValue(); err != nil {
						t.Error(err)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	writes := int64(clients * perClient)
	fsyncs := s.aof.Fsyncs()
	t.Logf("%d writes, %d fsyncs (%.1f writes per fsync)", writes, fsyncs, float64(writes)/float64(fsyncs))
	if fsyncs == 0 || fsyncs > writes/10 {
		t.Fatalf("%d fsyncs for %d writes: no group commit", fsyncs, writes)
	}
	c := dial(t, s)
	if got := c.do("GET", "counter7"); got != fmt.Sprintf("%q", fmt.Sprint(perClient)) {
		t.Fatalf("counter7 = %s", got)
	}
}

func writeAOF(t *testing.T, dir string, n int) {
	t.Helper()
	s := aofServer(t, dir, func(c *Config) { c.AppendFsync = aof.FsyncNo })
	c := dial(t, s)
	var b strings.Builder
	for i := range n {
		b.WriteString(encode("RPUSH", "list", fmt.Sprint(i)))
	}
	b.WriteString(encode("ECHO", "done"))
	c.send(b.String())
	for c.read() != `"done"` {
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAOFTruncatedTailIsCut(t *testing.T) {
	dir := t.TempDir()
	writeAOF(t, dir, 10)
	st, _ := os.Stat(incrFile(dir))
	// A crash in the middle of writing the next command.
	f, _ := os.OpenFile(incrFile(dir), os.O_WRONLY|os.O_APPEND, 0)
	f.WriteString("*3\r\n$5\r\nRPUSH\r\n$4\r\nlist\r\n$2\r\n1")
	f.Close()

	s := aofServer(t, dir, nil)
	waitLoaded(t, s)
	c := dial(t, s)
	if got := c.do("LLEN", "list"); got != ":10" {
		t.Fatalf("LLEN = %s", got)
	}
	c.do("RPUSH", "list", "after")
	_ = s.Close()
	st2, _ := os.Stat(incrFile(dir))
	if st2.Size() <= st.Size() {
		t.Fatal("nothing appended after the cut")
	}

	// The file is valid again: one more restart sees everything.
	s = aofServer(t, dir, nil)
	waitLoaded(t, s)
	if got := dial(t, s).do("LLEN", "list"); got != ":11" {
		t.Fatalf("LLEN after second restart = %s", got)
	}
}

func TestAOFTruncatedTailRefusedWhenConfigured(t *testing.T) {
	dir := t.TempDir()
	writeAOF(t, dir, 3)
	f, _ := os.OpenFile(incrFile(dir), os.O_WRONLY|os.O_APPEND, 0)
	f.WriteString("*2\r\n$3\r\nDEL")
	f.Close()

	s := aofServer(t, dir, func(c *Config) { c.AOFLoadTruncated = false })
	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("server kept running on a truncated AOF")
	}
	if s.Err() == nil || !strings.Contains(s.Err().Error(), "incomplete command") {
		t.Fatalf("Err = %v", s.Err())
	}
}

func TestAOFCorruptFileStopsTheServer(t *testing.T) {
	dir := t.TempDir()
	writeAOF(t, dir, 3)
	f, _ := os.OpenFile(incrFile(dir), os.O_WRONLY|os.O_APPEND, 0)
	f.WriteString("*1\r\n$7\r\nNOTACMD\r\n")
	f.Close()
	s := aofServer(t, dir, nil)
	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("server kept running on a corrupt AOF")
	}
	if s.Err() == nil || !strings.Contains(s.Err().Error(), "unknown command") {
		t.Fatalf("Err = %v", s.Err())
	}
}

// While the AOF loads, the server accepts connections and answers -LOADING
// to commands that need the data.
func TestClientsGetLoadingWhileTheAOFLoads(t *testing.T) {
	dir := t.TempDir()
	writeAOF(t, dir, 5000)

	cfg := DefaultConfig()
	cfg.Port = 0
	cfg.Dir = dir
	cfg.AppendOnly = true
	s := New(cfg, quietLogger())
	hold := make(chan struct{})
	steps := 0
	s.testLoadStep = func() bool {
		steps++
		if steps == 1 {
			<-hold // keep the server loading until the test has checked
		}
		return false
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	c := dial(t, s)
	// Replies arrive while the executor is held inside the first step: the
	// command waits, so send it from a goroutine and release after.
	got := make(chan string, 3)
	go func() {
		c.send(encode("GET", "list") + encode("SELECT", "1") + encode("SET", "k", "v"))
		got <- c.read()
		got <- c.read()
		got <- c.read()
	}()
	close(hold)
	want := []string{"-LOADING Redis is loading the dataset in memory", "+OK", "-LOADING Redis is loading the dataset in memory"}
	for _, w := range want {
		select {
		case g := <-got:
			if g != w {
				t.Fatalf("reply %s, want %s", g, w)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no reply while loading")
		}
	}
	waitLoaded(t, s)
	if got := dial(t, s).do("LLEN", "list"); got != ":5000" {
		t.Fatalf("LLEN = %s", got)
	}
}
