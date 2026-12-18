// Package fsutil makes file replacements durable: data goes to a temporary
// file in the same directory, is fsynced, then renamed over the target, and
// the directory is fsynced so the rename itself survives a crash. A reader
// (or a restart after a crash) sees the old file or the new one, never a
// mix of both.
package fsutil

import (
	"bufio"
	"io"
	"os"
	"path/filepath"
	"runtime"
)

// WriteFileAtomic replaces path with data.
func WriteFileAtomic(path string, data []byte) error {
	return WriteAtomic(path, func(w io.Writer) error {
		_, err := w.Write(data)
		return err
	})
}

// WriteAtomic replaces path with what write produces, through a temporary
// file "temp-<name>" that is removed if anything fails.
func WriteAtomic(path string, write func(w io.Writer) error) error {
	tmp := filepath.Join(filepath.Dir(path), "temp-"+filepath.Base(path))
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(f, 64<<10)
	err = write(bw)
	if err == nil {
		err = bw.Flush()
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	// Windows refuses to rename over a file that is open; every file
	// replaced this way is closed by its readers once loaded.
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return SyncDir(filepath.Dir(path))
}

// SyncDir makes a rename or a file creation in dir durable. On Windows a
// directory cannot be opened for fsync; durability claims are only made
// for Linux (see docs/PLAN.md §8).
func SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
