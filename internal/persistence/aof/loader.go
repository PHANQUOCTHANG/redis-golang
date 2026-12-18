package aof

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

// ErrTruncated means the file ends in the middle of a command: the server
// crashed (or the disk filled up) while it was being written.
var ErrTruncated = errors.New("AOF ends with an incomplete command")

// Reader reads the commands of an incr file one by one and remembers where
// the last complete command ended, so a truncated tail can be cut off.
type Reader struct {
	path string
	f    *os.File
	cr   countingReader
	r    *resp.Reader
	good int64 // offset just past the last complete command
}

// OpenReader opens an incr file for loading.
func OpenReader(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	rd := &Reader{path: path, f: f}
	rd.cr.r = f
	rd.r = resp.NewReader(&rd.cr)
	return rd, nil
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// Next returns the next command. At the end of the file it returns io.EOF;
// if the file ends inside a command, ErrTruncated; on bytes that are not
// RESP, an error naming the offset.
func (rd *Reader) Next() ([][]byte, error) {
	args, err := rd.r.ReadCommand()
	switch {
	case err == nil:
		rd.good = rd.cr.n - int64(rd.r.Buffered())
		return args, nil
	case errors.Is(err, io.EOF) && rd.cr.n == rd.good:
		return nil, io.EOF
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return nil, ErrTruncated
	}
	return nil, fmt.Errorf("bad file format reading %s at offset %d: %w", rd.path, rd.good, err)
}

// ValidSize is the offset just past the last complete command read.
func (rd *Reader) ValidSize() int64 { return rd.good }

// Close closes the file.
func (rd *Reader) Close() error { return rd.f.Close() }

// Truncate cuts path at size, dropping an incomplete last command, as Redis
// does with aof-load-truncated yes. The reader must be closed first
// (Windows cannot truncate a file that is open elsewhere).
func Truncate(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	err = f.Truncate(size)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
