package core

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
)

func waitDone(t *testing.T, s *Server) {
	t.Helper()
	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("server did not stop")
	}
}

func TestShutdownSaveAndRestart(t *testing.T) {
	dir := t.TempDir()
	s := rdbServer(t, dir, nil) // no save rules
	c := dial(t, s)
	c.do("SET", "k", "v")
	c.send(encode("SHUTDOWN", "SAVE"))
	c.expectClosed() // no reply: the connection just closes
	waitDone(t, s)
	if s.Err() != nil {
		t.Fatalf("Err = %v", s.Err())
	}

	s = rdbServer(t, dir, nil)
	waitLoaded(t, s)
	if got := dial(t, s).do("GET", "k"); got != `"v"` {
		t.Fatalf("GET after SHUTDOWN SAVE = %s", got)
	}
}

func TestShutdownSavesOnlyWithSaveRules(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rules []SaveParam
		args  []string
		saved bool
	}{
		{"default without rules", nil, []string{"SHUTDOWN"}, false},
		{"default with rules", []SaveParam{{3600, 1}}, []string{"SHUTDOWN"}, true},
		{"NOSAVE with rules", []SaveParam{{3600, 1}}, []string{"SHUTDOWN", "NOSAVE"}, false},
		{"SAVE without rules", nil, []string{"shutdown", "save", "now"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s := rdbServer(t, dir, func(c *Config) { c.Save = tc.rules })
			c := dial(t, s)
			c.do("SET", "k", "v")
			c.send(encode(tc.args...))
			c.expectClosed()
			waitDone(t, s)
			if got := fileExists(filepath.Join(dir, "dump.rdb")); got != tc.saved {
				t.Fatalf("dump.rdb written = %v, want %v", got, tc.saved)
			}
		})
	}
}

func TestShutdownFlushesTheAOF(t *testing.T) {
	dir := t.TempDir()
	s := aofServer(t, dir, func(c *Config) { c.AppendFsync = aof.FsyncEverySec })
	c := dial(t, s)
	// Writes and SHUTDOWN in one pipeline: nothing before it is lost,
	// nothing after it runs.
	c.send(encode("SET", "a", "1") + encode("INCR", "a") + encode("SHUTDOWN", "NOSAVE") + encode("SET", "b", "x"))
	if got := c.read(); got != "+OK" {
		t.Fatalf("SET = %s", got)
	}
	if got := c.read(); got != ":2" {
		t.Fatalf("INCR = %s", got)
	}
	c.expectClosed()
	waitDone(t, s)

	s = aofServer(t, dir, nil)
	waitLoaded(t, s)
	if got := dial(t, s).do("MGET", "a", "b"); got != `["2" $nil]` {
		t.Fatalf("MGET after restart = %s", got)
	}
}

func TestShutdownAbortedWhenSaveFails(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	s := rdbServer(t, dir, func(c *Config) { c.Save = []SaveParam{{3600, 1}} })
	c := dial(t, s)
	if got := c.do("SHUTDOWN"); got != "-ERR Errors trying to SHUTDOWN. Check logs." {
		t.Fatalf("SHUTDOWN = %s", got)
	}
	if got := c.do("PING"); got != "+PONG" {
		t.Fatalf("server stopped after a failed shutdown: PING = %s", got)
	}
	if got := c.do("SHUTDOWN", "SAVE", "NOSAVE"); got != "-ERR syntax error" {
		t.Fatalf("SHUTDOWN SAVE NOSAVE = %s", got)
	}
	// What a signal does: the API reports the failure, then FORCE stops.
	if err := s.Shutdown(ShutdownOptions{}); err == nil {
		t.Fatal("Shutdown succeeded although saving fails")
	}
	if err := s.Shutdown(ShutdownOptions{Force: true}); err != nil {
		t.Fatalf("forced Shutdown: %v", err)
	}
	waitDone(t, s)
}

func TestShutdownWhileLoadingDoesNotSave(t *testing.T) {
	dir := t.TempDir()
	writeAOF(t, dir, 2000)
	cfg := DefaultConfig()
	cfg.Port = 0
	cfg.Dir = dir
	cfg.AppendOnly = true
	cfg.Save = []SaveParam{{1, 1}}
	s := New(cfg, quietLogger())
	s.testLoadStep = func() bool { return true } // never finishes loading
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Shutdown(ShutdownOptions{}); err != nil {
		t.Fatal(err)
	}
	waitDone(t, s)
	if fileExists(filepath.Join(dir, "dump.rdb")) {
		t.Fatal("a partly loaded dataset was saved")
	}
}
