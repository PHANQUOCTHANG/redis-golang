package aof

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/fsutil"
)

// Rewrite (BGREWRITEAOF), multi-part, as in Redis 7:
//
//  1. BeginRewrite, on the executor: flush and fsync the current incr
//     file, open a new one for the commands that follow, and persist a
//     manifest listing the old base, every old incr file and the new one.
//     The caller takes its snapshot right after, still on the executor,
//     so the snapshot plus the new incr file is exactly the dataset.
//  2. A background goroutine writes the snapshot as the new base file.
//  3. CompleteRewrite, on the executor: a manifest with the new base and
//     the incr files opened since step 1 replaces the old one (atomic
//     rename); the files it no longer lists are deleted.
//
// The manifest on disk is valid at every step: a crash during the rewrite
// loads the old base and all the incr files; a crash after step 3 loads
// the new base and the new incr file. No write is ever lost, because
// commands never go to a file that the next manifest drops.

// RewriteStart is what BeginRewrite returns: the base file to write and
// the first incr file that must be kept with it.
type RewriteStart struct {
	Base    File
	IncrSeq int64
}

// BeginRewrite switches to a new incr file (step 1).
func (a *AOF) BeginRewrite() (RewriteStart, error) {
	if err := a.Flush(); err != nil {
		return RewriteStart{}, err
	}
	if err := a.fsync(a.f); err != nil {
		return RewriteStart{}, err
	}
	incr := a.m.nextIncr(a.cfg.Prefix)
	f, err := openAppend(filepath.Join(a.cfg.Dir, incr.Name))
	if err != nil {
		return RewriteStart{}, err
	}
	next := *a.m
	next.Incrs = append(append([]File(nil), a.m.Incrs...), incr)
	if err := writeManifest(a.cfg.Dir, a.cfg.Prefix, &next); err != nil {
		_ = f.Close()
		os.Remove(filepath.Join(a.cfg.Dir, incr.Name))
		return RewriteStart{}, err
	}
	a.m = &next
	a.mu.Lock()
	old := a.f
	a.f = f
	a.mu.Unlock()
	_ = old.Close() // synced above
	// A new file: its first command must select its database.
	a.stream.ResetDB()
	return RewriteStart{Base: a.m.nextBase(a.cfg.Prefix), IncrSeq: incr.Seq}, nil
}

// CompleteRewrite installs the base written for start (step 3).
func (a *AOF) CompleteRewrite(start RewriteStart) error {
	next := Manifest{Base: &start.Base}
	if a.m.Base != nil {
		next.History = append(next.History, File{Name: a.m.Base.Name, Seq: a.m.Base.Seq, Type: TypeHistory})
	}
	for _, f := range a.m.Incrs {
		if f.Seq >= start.IncrSeq {
			next.Incrs = append(next.Incrs, f)
		} else {
			next.History = append(next.History, File{Name: f.Name, Seq: f.Seq, Type: TypeHistory})
		}
	}
	if err := writeManifest(a.cfg.Dir, a.cfg.Prefix, &next); err != nil {
		return err
	}
	a.m = &next
	a.deleteHistory()
	a.size = a.diskSize()
	a.baseSize = a.size
	return nil
}

// deleteHistory removes the files a rewrite replaced. A file that cannot
// be removed stays listed as history (ignored by loading) until next time.
// The manifest that marks them as history is on disk before any is
// deleted, so a crash in between never loses a file that is still needed.
func (a *AOF) deleteHistory() {
	var left []File
	for _, f := range a.m.History {
		if err := os.Remove(filepath.Join(a.cfg.Dir, f.Name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			a.cfg.Logger.Warn("cannot delete old AOF file", "file", f.Name, "err", err)
			left = append(left, f)
		}
	}
	if len(left) == len(a.m.History) {
		return
	}
	a.m.History = left
	// Drop the deleted files from the manifest too. If this write fails,
	// the old manifest only lists them as history, which loading ignores.
	if err := writeManifest(a.cfg.Dir, a.cfg.Prefix, a.m); err != nil {
		a.cfg.Logger.Warn("cannot update the AOF manifest", "err", err)
	}
}

// Create starts a new AOF whose base is written by writeBase (the
// snapshot of the dataset loaded at startup, possibly empty), followed by
// an empty incr file. Redis 7 does the same when appendonly is turned on.
func Create(cfg Config, writeBase func(w io.Writer) error) (*AOF, error) {
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	m := &Manifest{}
	base := m.nextBase(cfg.Prefix)
	if err := fsutil.WriteAtomic(filepath.Join(cfg.Dir, base.Name), writeBase); err != nil {
		return nil, fmt.Errorf("write AOF base: %w", err)
	}
	m.Base = &base
	return Open(cfg, m) // adds the first incr file and writes the manifest
}

// Offline rewrite: BGREWRITEAOF with appendonly no still produces an AOF
// (a base and a manifest), like Redis.

// OfflineBase returns the base file a rewrite should write when the AOF is
// not open, creating the directory if needed.
func OfflineBase(cfg Config) (File, error) {
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return File{}, err
	}
	m, ok, err := readManifest(cfg.Dir, cfg.Prefix)
	if err != nil {
		return File{}, err
	}
	if !ok {
		m = &Manifest{}
	}
	return m.nextBase(cfg.Prefix), nil
}

// InstallOfflineBase makes base the whole AOF and deletes what it replaces.
func InstallOfflineBase(cfg Config, base File) error {
	old, ok, err := readManifest(cfg.Dir, cfg.Prefix)
	if err != nil {
		return err
	}
	if err := writeManifest(cfg.Dir, cfg.Prefix, &Manifest{Base: &base}); err != nil {
		return err
	}
	if ok {
		for _, f := range append(append(old.History, old.Incrs...), fileOrNone(old.Base)...) {
			if f.Name != base.Name {
				os.Remove(filepath.Join(cfg.Dir, f.Name))
			}
		}
	}
	return nil
}

func fileOrNone(f *File) []File {
	if f == nil {
		return nil
	}
	return []File{*f}
}
