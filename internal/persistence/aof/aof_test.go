package aof

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/propagate"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func argv(s ...string) [][]byte {
	out := make([][]byte, len(s))
	for i, a := range s {
		out[i] = []byte(a)
	}
	return out
}

func TestManifestRoundTrip(t *testing.T) {
	m := &Manifest{
		Base:    &File{Name: "appendonly.aof.2.base.rdb", Seq: 2, Type: TypeBase},
		History: []File{{Name: "appendonly.aof.1.incr.aof", Seq: 1, Type: TypeHistory}},
		Incrs: []File{
			{Name: "appendonly.aof.2.incr.aof", Seq: 2, Type: TypeIncr},
			{Name: "appendonly.aof.3.incr.aof", Seq: 3, Type: TypeIncr},
		},
	}
	want := "file appendonly.aof.2.base.rdb seq 2 type b\n" +
		"file appendonly.aof.1.incr.aof seq 1 type h\n" +
		"file appendonly.aof.2.incr.aof seq 2 type i\n" +
		"file appendonly.aof.3.incr.aof seq 3 type i\n"
	if got := string(m.Encode()); got != want {
		t.Fatalf("Encode:\n%s\nwant\n%s", got, want)
	}
	back, err := ParseManifest(strings.NewReader(want))
	if err != nil {
		t.Fatal(err)
	}
	if string(back.Encode()) != want {
		t.Fatalf("round trip:\n%s", back.Encode())
	}
}

func TestManifestRejectsBadInput(t *testing.T) {
	for _, in := range []string{
		"",
		"file a seq 1\n",
		"file a seq x type i\n",
		"file a seq 1 type z\n",
		"file ../evil seq 1 type i\n",
		"file a seq 2 type i\nfile b seq 1 type i\n",
		"file a seq 1 type b\nfile b seq 2 type b\n",
	} {
		if _, err := ParseManifest(strings.NewReader(in)); err == nil {
			t.Errorf("%q: no error", in)
		}
	}
}

func TestOpenCreatesTheLayout(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "appendonlydir")
	a, err := Open(Config{Dir: dir, Prefix: "appendonly.aof", Fsync: FsyncAlways, Logger: quiet()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	a.Feed(0, argv("SET", "k", "v"))
	a.Feed(2, argv("INCR", "n"))
	if err := a.Flush(); err != nil {
		t.Fatal(err)
	}
	if a.Fsyncs() != 1 {
		t.Fatalf("always: %d fsyncs after one Flush, want 1", a.Fsyncs())
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	m, ok, err := ReadManifest(Config{Dir: dir, Prefix: "appendonly.aof"})
	if err != nil || !ok {
		t.Fatalf("manifest: ok=%v err=%v", ok, err)
	}
	if m.Base != nil || len(m.Incrs) != 1 || m.Incrs[0].Name != "appendonly.aof.1.incr.aof" {
		t.Fatalf("manifest %s", m.Encode())
	}
	data, err := os.ReadFile(filepath.Join(dir, "appendonly.aof.1.incr.aof"))
	if err != nil {
		t.Fatal(err)
	}
	want := propagate.AppendCommandStrings(nil, "SELECT", "0")
	want = propagate.AppendCommandStrings(want, "SET", "k", "v")
	want = propagate.AppendCommandStrings(want, "SELECT", "2")
	want = propagate.AppendCommandStrings(want, "INCR", "n")
	if !bytes.Equal(data, want) {
		t.Fatalf("file:\n%q\nwant\n%q", data, want)
	}

	// Reopening appends to the same file, starting with a SELECT again.
	a, err = Open(Config{Dir: dir, Prefix: "appendonly.aof", Fsync: FsyncNo, Logger: quiet()}, m)
	if err != nil {
		t.Fatal(err)
	}
	if a.Size() != int64(len(want)) {
		t.Fatalf("Size = %d, want %d", a.Size(), len(want))
	}
	a.Feed(2, argv("INCR", "n"))
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	data, _ = os.ReadFile(filepath.Join(dir, "appendonly.aof.1.incr.aof"))
	want = propagate.AppendCommandStrings(want, "SELECT", "2")
	want = propagate.AppendCommandStrings(want, "INCR", "n")
	if !bytes.Equal(data, want) {
		t.Fatalf("after reopen:\n%q\nwant\n%q", data, want)
	}
}

func TestEverysecFsyncsInTheBackground(t *testing.T) {
	a, err := Open(Config{Dir: t.TempDir(), Prefix: "appendonly.aof", Fsync: FsyncEverySec, Logger: quiet()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	a.Feed(0, argv("SET", "k", "v"))
	if err := a.Flush(); err != nil {
		t.Fatal(err)
	}
	if a.Fsyncs() != 0 {
		t.Fatal("everysec must not fsync in Flush")
	}
	deadline := time.Now().Add(3 * time.Second)
	for a.Fsyncs() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no background fsync within 3s")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Nothing new written: the worker does not fsync again.
	n := a.Fsyncs()
	time.Sleep(1500 * time.Millisecond)
	if a.Fsyncs() != n {
		t.Fatalf("fsync without new data: %d → %d", n, a.Fsyncs())
	}
}

func writeFile(t *testing.T, data string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "x.incr.aof")
	if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func readAll(t *testing.T, p string) (cmds []string, err error) {
	t.Helper()
	rd, err := OpenReader(p)
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	for {
		args, err := rd.Next()
		if err != nil {
			return cmds, err
		}
		cmds = append(cmds, string(bytes.Join(args, []byte(" "))))
	}
}

func TestReaderStopsCleanlyAtTheEnd(t *testing.T) {
	data := string(propagate.AppendCommandStrings(nil, "SET", "a", "1")) +
		string(propagate.AppendCommandStrings(nil, "DEL", "a"))
	cmds, err := readAll(t, writeFile(t, data))
	if !errors.Is(err, io.EOF) || len(cmds) != 2 {
		t.Fatalf("cmds %q err %v", cmds, err)
	}
}

func TestReaderDetectsTruncatedTail(t *testing.T) {
	good := string(propagate.AppendCommandStrings(nil, "SET", "a", "1"))
	full := string(propagate.AppendCommandStrings(nil, "SET", "b", "2"))
	// Cut the second command at every possible byte.
	for cut := 1; cut < len(full); cut++ {
		p := writeFile(t, good+full[:cut])
		rd, err := OpenReader(p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rd.Next(); err != nil {
			t.Fatalf("cut %d: first command: %v", cut, err)
		}
		if _, err := rd.Next(); !errors.Is(err, ErrTruncated) {
			t.Fatalf("cut %d: err %v, want ErrTruncated", cut, err)
		}
		if rd.ValidSize() != int64(len(good)) {
			t.Fatalf("cut %d: ValidSize %d, want %d", cut, rd.ValidSize(), len(good))
		}
		rd.Close()
		if err := Truncate(p, rd.ValidSize()); err != nil {
			t.Fatal(err)
		}
		if cmds, err := readAll(t, p); !errors.Is(err, io.EOF) || len(cmds) != 1 {
			t.Fatalf("cut %d after truncate: %q %v", cut, cmds, err)
		}
	}
}

func TestReaderRejectsGarbage(t *testing.T) {
	data := string(propagate.AppendCommandStrings(nil, "SET", "a", "1")) + "*2\r\n$3\r\nGET\r\n:5\r\n"
	_, err := readAll(t, writeFile(t, data))
	if err == nil || errors.Is(err, io.EOF) || errors.Is(err, ErrTruncated) {
		t.Fatalf("err %v, want a format error", err)
	}
}

func TestOpenRemovesOrphanFiles(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Dir: dir, Prefix: "appendonly.aof", Fsync: FsyncNo, Logger: quiet()}
	a, err := Open(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	a.Close()
	// What a rewrite killed at various points leaves behind.
	for _, name := range []string{"temp-appendonly.aof.2.base.rdb", "appendonly.aof.2.base.rdb", "unrelated.txt"} {
		os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644)
	}
	m, _, _ := ReadManifest(cfg)
	a, err = Open(cfg, m)
	if err != nil {
		t.Fatal(err)
	}
	a.Close()
	entries, _ := os.ReadDir(dir)
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	want := "appendonly.aof.1.incr.aof appendonly.aof.manifest unrelated.txt"
	if strings.Join(names, " ") != want {
		t.Fatalf("files: %v, want %s", names, want)
	}
}

// openBreakable opens an everysec AOF whose fsync fails while the returned
// flag is set.
func openBreakable(t *testing.T) (*AOF, *atomic.Bool) {
	t.Helper()
	broken := new(atomic.Bool)
	a, err := Open(Config{
		Dir: t.TempDir(), Prefix: "appendonly.aof", Fsync: FsyncEverySec, Logger: quiet(),
		SyncFile: func(f *os.File) error {
			if broken.Load() {
				return errors.New("disk error")
			}
			return f.Sync()
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { broken.Store(false); a.Close() })
	return a, broken
}

func waitSyncErr(t *testing.T, a *AOF, want bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for (a.SyncErr() != nil) != want {
		if time.Now().After(deadline) {
			t.Fatalf("SyncErr = %v, want an error: %v", a.SyncErr(), want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A failed background fsync is reported, and retried without new data.
func TestEverysecReportsFsyncErrors(t *testing.T) {
	t.Parallel()
	a, broken := openBreakable(t)
	broken.Store(true)
	a.Feed(0, argv("SET", "k", "v"))
	if err := a.Flush(); err != nil {
		t.Fatal(err)
	}
	waitSyncErr(t, a, true)
	broken.Store(false)
	waitSyncErr(t, a, false)
}

// A rewrite while the fsync fails: it is refused and the error stays until
// an fsync works. One that works fsyncs the old file, so nothing is left to
// retry and the error must be cleared there.
func TestRewriteWithFsyncErrors(t *testing.T) {
	t.Parallel()
	a, broken := openBreakable(t)
	broken.Store(true)
	a.Feed(0, argv("SET", "k", "v"))
	if _, err := a.BeginRewrite(); err == nil {
		t.Fatal("BeginRewrite worked without a working fsync")
	}
	if a.SyncErr() == nil {
		t.Fatal("the failed fsync of BeginRewrite was not recorded")
	}
	broken.Store(false)
	if _, err := a.BeginRewrite(); err != nil {
		t.Fatal(err)
	}
	if err := a.SyncErr(); err != nil {
		t.Fatalf("SyncErr after a rewrite that fsynced = %v", err)
	}
	// The worker may find the old file closed: that is no disk error.
	old, err := os.Create(filepath.Join(t.TempDir(), "old"))
	if err != nil {
		t.Fatal(err)
	}
	old.Close()
	if err := a.fsync(old); err == nil || a.SyncErr() != nil {
		t.Fatalf("closed file: %v, SyncErr = %v", err, a.SyncErr())
	}
}
