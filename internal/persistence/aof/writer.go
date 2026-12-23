package aof

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/propagate"
)

// Fsync is the appendfsync policy.
type Fsync int

const (
	// FsyncEverySec writes before replying and fsyncs once a second in the
	// background: a power loss may lose about the last second (Redis'
	// default).
	FsyncEverySec Fsync = iota
	// FsyncAlways writes and fsyncs before any reply of the batch is sent.
	FsyncAlways
	// FsyncNo writes before replying and lets the OS flush.
	FsyncNo
)

func (f Fsync) String() string {
	switch f {
	case FsyncAlways:
		return "always"
	case FsyncNo:
		return "no"
	}
	return "everysec"
}

// ParseFsync parses an appendfsync value.
func ParseFsync(s string) (Fsync, error) {
	switch s {
	case "always":
		return FsyncAlways, nil
	case "everysec":
		return FsyncEverySec, nil
	case "no":
		return FsyncNo, nil
	}
	return 0, fmt.Errorf("appendfsync must be always, everysec or no, not %q", s)
}

// Config locates and tunes the AOF.
type Config struct {
	Dir    string // the append-only directory (appenddirname inside dir)
	Prefix string // appendfilename, e.g. "appendonly.aof"
	Fsync  Fsync
	Logger *slog.Logger
	// SyncFile fsyncs an incr file; nil means (*os.File).Sync. Tests use it
	// to simulate a failing disk.
	SyncFile func(*os.File) error
}

// AOF appends the propagated stream to the current incr file. It is owned
// by the executor: Feed and Flush run there. Only the background fsync of
// everysec runs elsewhere, on the file handle guarded by mu.
type AOF struct {
	cfg    Config
	m      *Manifest
	stream propagate.Stream

	mu sync.Mutex // guards f for the background fsync
	f  *os.File   // current incr file, opened for append

	size     int64 // bytes of base + incr files: drives automatic rewrite
	baseSize int64 // size right after the last rewrite (or at startup)

	unsynced atomic.Bool  // data written but not fsynced yet (everysec)
	fsyncs   atomic.Int64 // number of fsyncs done, for tests and INFO
	// syncErr is the error of the last fsync, nil if it worked (everysec).
	syncErr  atomic.Pointer[error]
	stop     chan struct{}
	syncDone chan struct{}
}

// Paths returns the files to load, in order: the base (if any) then every
// incr file.
func (m *Manifest) Paths(dir string) (base string, incrs []string) {
	if m.Base != nil {
		base = filepath.Join(dir, m.Base.Name)
	}
	for _, f := range m.Incrs {
		incrs = append(incrs, filepath.Join(dir, f.Name))
	}
	return base, incrs
}

// ReadManifest returns the manifest in cfg.Dir; ok=false when there is no
// AOF yet.
func ReadManifest(cfg Config) (*Manifest, bool, error) {
	return readManifest(cfg.Dir, cfg.Prefix)
}

// Open starts appending. With m == nil (no AOF yet) it creates the
// directory, a first incr file and the manifest; otherwise it appends to the
// last incr file of m, which the caller has just loaded.
func Open(cfg Config, m *Manifest) (*AOF, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.SyncFile == nil {
		cfg.SyncFile = (*os.File).Sync
	}
	a := &AOF{cfg: cfg, m: m, stop: make(chan struct{}), syncDone: make(chan struct{})}
	if m == nil {
		if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
			return nil, err
		}
		a.m = &Manifest{}
		incr := a.m.nextIncr(cfg.Prefix)
		f, err := openAppend(filepath.Join(cfg.Dir, incr.Name))
		if err != nil {
			return nil, err
		}
		a.m.Incrs = append(a.m.Incrs, incr)
		if err := writeManifest(cfg.Dir, cfg.Prefix, a.m); err != nil {
			_ = f.Close()
			return nil, err
		}
		a.f = f
	} else {
		if len(m.Incrs) == 0 {
			// A manifest with only a base: start an incr file after it.
			incr := m.nextIncr(cfg.Prefix)
			m.Incrs = append(m.Incrs, incr)
			if err := writeManifest(cfg.Dir, cfg.Prefix, m); err != nil {
				return nil, err
			}
		}
		last := m.Incrs[len(m.Incrs)-1]
		f, err := openAppend(filepath.Join(cfg.Dir, last.Name))
		if err != nil {
			return nil, err
		}
		a.f = f
		a.removeOrphans()
	}
	a.size = a.diskSize()
	a.baseSize = a.size
	go a.syncLoop()
	return a, nil
}

// removeOrphans deletes the files a crash left behind: temporary files and
// bases or incr files that no manifest lists (a rewrite killed before its
// manifest swap). The manifest is the only source of truth, and nothing
// else writes in the directory at startup.
func (a *AOF) removeOrphans() {
	keep := map[string]bool{manifestName(a.cfg.Prefix): true}
	for _, f := range a.m.Incrs {
		keep[f.Name] = true
	}
	for _, f := range a.m.History {
		keep[f.Name] = true
	}
	if a.m.Base != nil {
		keep[a.m.Base.Name] = true
	}
	entries, err := os.ReadDir(a.cfg.Dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		ours := strings.HasPrefix(name, "temp-") || strings.HasPrefix(name, a.cfg.Prefix+".")
		if e.IsDir() || keep[name] || !ours {
			continue
		}
		if err := os.Remove(filepath.Join(a.cfg.Dir, name)); err == nil {
			a.cfg.Logger.Info("removed a file left by an interrupted AOF operation", "file", name)
		}
	}
	a.deleteHistory()
}

func openAppend(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
}

// diskSize adds up the sizes of the files in the manifest.
func (a *AOF) diskSize() int64 {
	var n int64
	base, incrs := a.m.Paths(a.cfg.Dir)
	paths := incrs
	if base != "" {
		paths = append(paths, base)
	}
	for _, p := range paths {
		if st, err := os.Stat(p); err == nil {
			n += st.Size()
		}
	}
	return n
}

// Feed appends one propagated command; it reaches the file at Flush.
func (a *AOF) Feed(db int, argv [][]byte) { a.stream.Feed(db, argv) }

// Pending is the number of bytes fed but not yet written.
func (a *AOF) Pending() int { return len(a.stream.Buf) }

// Flush writes what was fed since the last Flush and, with appendfsync
// always, fsyncs it. The executor calls it once per loop iteration, after a
// batch of commands and before their replies are handed to the clients:
// a reply never reaches a client before its command reached the file
// (and the disk, with always). One fsync covers every command of the
// batch, of every client: that is group commit.
//
// On a write error the bytes not written stay buffered and are retried by
// the next Flush; a partial write is not undone, the retry continues the
// same byte stream.
func (a *AOF) Flush() error {
	if len(a.stream.Buf) == 0 {
		return nil
	}
	n, err := a.f.Write(a.stream.Buf)
	a.size += int64(n)
	if err != nil {
		a.stream.Buf = append(a.stream.Buf[:0], a.stream.Buf[n:]...)
		return err
	}
	a.stream.Buf = a.stream.Buf[:0]
	if cap(a.stream.Buf) > maxKeptBuffer {
		a.stream.Buf = nil
	}
	switch a.cfg.Fsync {
	case FsyncAlways:
		if err := a.fsync(a.f); err != nil {
			return err
		}
	case FsyncEverySec:
		a.unsynced.Store(true)
	}
	return nil
}

// maxKeptBuffer: a buffer that grew for a huge batch is not kept.
const maxKeptBuffer = 1 << 20

// syncLoop is the everysec worker: once a second it fsyncs the current file
// if something was written since the last fsync. The executor never waits
// for it.
func (a *AOF) syncLoop() {
	defer close(a.syncDone)
	if a.cfg.Fsync != FsyncEverySec {
		<-a.stop
		return
	}
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			a.syncNow()
		case <-a.stop:
			return
		}
	}
}

func (a *AOF) syncNow() {
	if !a.unsynced.Swap(false) {
		return
	}
	a.mu.Lock()
	f := a.f
	a.mu.Unlock()
	_ = a.fsync(f) // kept in syncErr, and tried again at the next tick
}

// fsync syncs f, the current file or one just replaced. With everysec it
// also records the result for SyncErr; after a failure the worker tries
// again every second, so the error goes away once the disk works.
//
// As in Redis, a later fsync that works clears the error. Linux may have
// dropped the pages of the failed one, so a power loss could still lose
// them; the next AOF rewrite writes the whole dataset again.
func (a *AOF) fsync(f *os.File) error {
	err := a.cfg.SyncFile(f)
	if err == nil {
		a.fsyncs.Add(1)
		if a.syncErr.Swap(nil) != nil {
			a.cfg.Logger.Info("AOF fsync works again")
		}
		return nil
	}
	// The executor may close f under the worker (rotation); it fsyncs a
	// file itself before closing it, so that error is harmless.
	if a.cfg.Fsync == FsyncEverySec && !errors.Is(err, os.ErrClosed) {
		if a.syncErr.Swap(&err) == nil {
			a.cfg.Logger.Error("AOF fsync failed, retrying every second", "err", err)
		}
		a.unsynced.Store(true)
	}
	return err
}

// SyncErr is the error of the last fsync with appendfsync everysec, nil if
// it worked: until then, what was written may not be on disk. With always,
// Flush returns the error itself.
func (a *AOF) SyncErr() error {
	if p := a.syncErr.Load(); p != nil {
		return *p
	}
	return nil
}

// Fsyncs is the number of fsyncs done so far.
func (a *AOF) Fsyncs() int64 { return a.fsyncs.Load() }

// Size is the current size of the AOF (base + incr files) in bytes.
func (a *AOF) Size() int64 { return a.size }

// BaseSize is the size after the last rewrite, or at startup.
func (a *AOF) BaseSize() int64 { return a.baseSize }

// Manifest returns the files in effect.
func (a *AOF) Manifest() *Manifest { return a.m }

// Close flushes, fsyncs and closes the file, whatever the policy: a clean
// shutdown loses nothing.
func (a *AOF) Close() error {
	err := a.Flush()
	close(a.stop)
	<-a.syncDone
	if serr := a.cfg.SyncFile(a.f); err == nil {
		err = serr
	}
	if cerr := a.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// Sync fsyncs the current file now, whatever the policy.
func (a *AOF) Sync() error {
	if err := a.fsync(a.f); err != nil {
		return err
	}
	a.unsynced.Store(false)
	return nil
}
