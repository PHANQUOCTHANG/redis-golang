// Package aof is the append-only file, in Redis 7's multi-part layout:
//
//	appendonlydir/
//	  appendonly.aof.1.base.rdb    snapshot taken by the last rewrite
//	  appendonly.aof.1.incr.aof    commands written since then
//	  appendonly.aof.manifest      the files in effect, in order
//
// Loading reads the base, then every incr file in manifest order. A rewrite
// opens a new incr file first, writes a new base in the background, then
// swaps the manifest atomically (see rewrite.go): at every instant the
// manifest on disk describes a complete dataset.
package aof

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

// File types in the manifest, as in Redis.
const (
	TypeBase    = 'b' // snapshot (RDB format)
	TypeIncr    = 'i' // commands
	TypeHistory = 'h' // replaced by a rewrite, deleted once the new manifest is on disk
)

// File is one entry of the manifest.
type File struct {
	Name string
	Seq  int64
	Type byte
}

// Manifest lists the files of the AOF.
type Manifest struct {
	Base    *File  // nil until the first rewrite
	Incrs   []File // in load order
	History []File
}

// Naming, after Redis: <prefix>.<seq>.base.rdb, <prefix>.<seq>.incr.aof.

func baseName(prefix string, seq int64) string {
	return prefix + "." + strconv.FormatInt(seq, 10) + ".base.rdb"
}

func incrName(prefix string, seq int64) string {
	return prefix + "." + strconv.FormatInt(seq, 10) + ".incr.aof"
}

func manifestName(prefix string) string { return prefix + ".manifest" }

// nextIncr returns a new incr file entry, numbered after the last one.
func (m *Manifest) nextIncr(prefix string) File {
	seq := int64(1)
	if n := len(m.Incrs); n > 0 {
		seq = m.Incrs[n-1].Seq + 1
	}
	return File{Name: incrName(prefix, seq), Seq: seq, Type: TypeIncr}
}

// nextBase returns a new base file entry, numbered after the current one.
func (m *Manifest) nextBase(prefix string) File {
	seq := int64(1)
	if m.Base != nil {
		seq = m.Base.Seq + 1
	}
	return File{Name: baseName(prefix, seq), Seq: seq, Type: TypeBase}
}

// Encode returns the manifest text: one "file <name> seq <n> type <t>"
// line per file, base first, history, then incr files in order.
func (m *Manifest) Encode() []byte {
	var b bytes.Buffer
	line := func(f File) {
		fmt.Fprintf(&b, "file %s seq %d type %c\n", f.Name, f.Seq, f.Type)
	}
	if m.Base != nil {
		line(*m.Base)
	}
	for _, f := range m.History {
		line(f)
	}
	for _, f := range m.Incrs {
		line(f)
	}
	return b.Bytes()
}

// ParseManifest reads a manifest. Unknown keys are ignored (Redis may add
// some), a malformed line is an error.
func ParseManifest(r io.Reader) (*Manifest, error) {
	m := &Manifest{}
	sc := bufio.NewScanner(r)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		fields := strings.Fields(line)
		if len(fields)%2 != 0 {
			return nil, fmt.Errorf("manifest line %d: odd number of fields", n)
		}
		var f File
		for i := 0; i < len(fields); i += 2 {
			k, v := fields[i], fields[i+1]
			switch k {
			case "file":
				f.Name = v
			case "seq":
				seq, err := strconv.ParseInt(v, 10, 64)
				if err != nil || seq <= 0 {
					return nil, fmt.Errorf("manifest line %d: bad seq %q", n, v)
				}
				f.Seq = seq
			case "type":
				if len(v) != 1 {
					return nil, fmt.Errorf("manifest line %d: bad type %q", n, v)
				}
				f.Type = v[0]
			}
		}
		if f.Name == "" || f.Seq == 0 || strings.ContainsAny(f.Name, `/\`) {
			return nil, fmt.Errorf("manifest line %d: bad file entry", n)
		}
		switch f.Type {
		case TypeBase:
			if m.Base != nil {
				return nil, fmt.Errorf("manifest line %d: more than one base file", n)
			}
			m.Base = &f
		case TypeIncr:
			if k := len(m.Incrs); k > 0 && m.Incrs[k-1].Seq >= f.Seq {
				return nil, fmt.Errorf("manifest line %d: incr files out of order", n)
			}
			m.Incrs = append(m.Incrs, f)
		case TypeHistory:
			m.History = append(m.History, f)
		default:
			return nil, fmt.Errorf("manifest line %d: unknown type %q", n, f.Type)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if m.Base == nil && len(m.Incrs) == 0 {
		return nil, errors.New("manifest lists no base and no incr file")
	}
	return m, nil
}

// readManifest loads dir/<prefix>.manifest; ok=false if there is none.
func readManifest(dir, prefix string) (m *Manifest, ok bool, err error) {
	f, err := os.Open(filepath.Join(dir, manifestName(prefix)))
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	m, err = ParseManifest(f)
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", manifestName(prefix), err)
	}
	return m, true, nil
}

// writeManifest replaces the manifest atomically: temp file, fsync, rename,
// fsync of the directory. A crash leaves either the old or the new one.
func writeManifest(dir, prefix string, m *Manifest) error {
	return WriteFileAtomic(filepath.Join(dir, manifestName(prefix)), m.Encode())
}

// WriteFileAtomic writes data to path through a temporary file in the same
// directory, made durable before it replaces path.
func WriteFileAtomic(path string, data []byte) error {
	tmp := filepath.Join(filepath.Dir(path), "temp-"+filepath.Base(path))
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	if werr == nil {
		werr = f.Sync()
	}
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		os.Remove(tmp)
		return werr
	}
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
