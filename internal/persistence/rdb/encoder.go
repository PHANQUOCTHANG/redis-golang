package rdb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/fsutil"
)

// ErrCanceled is returned when a save is canceled (server shutdown).
var ErrCanceled = errors.New("snapshot canceled")

// encoder writes the format to w and keeps the running checksum.
type encoder struct {
	w   io.Writer
	crc uint64
	buf []byte
	err error
}

func (e *encoder) flush() {
	if e.err != nil || len(e.buf) == 0 {
		return
	}
	e.crc = crcUpdate(e.crc, e.buf)
	_, e.err = e.w.Write(e.buf)
	e.buf = e.buf[:0]
}

// maybeFlush writes the buffer once it is large: values are encoded into
// memory first, a few kilobytes at a time.
func (e *encoder) maybeFlush() {
	if len(e.buf) >= 32<<10 {
		e.flush()
	}
}

func (e *encoder) byte(b byte)      { e.buf = append(e.buf, b) }
func (e *encoder) uvarint(n uint64) { e.buf = binary.AppendUvarint(e.buf, n) }

func (e *encoder) bytes(b []byte) {
	e.uvarint(uint64(len(b)))
	e.buf = append(e.buf, b...)
	e.maybeFlush()
}

func (e *encoder) string(s string) {
	e.uvarint(uint64(len(s)))
	e.buf = append(e.buf, s...)
	e.maybeFlush()
}

func (e *encoder) float(f float64) {
	e.buf = binary.LittleEndian.AppendUint64(e.buf, math.Float64bits(f))
}

// Encode writes snap to w. canceled, if not nil, is checked regularly: once
// closed, Encode stops with ErrCanceled.
func Encode(w io.Writer, snap *db.Snapshot, canceled <-chan struct{}) error {
	e := &encoder{w: w, buf: make([]byte, 0, 64<<10)}
	e.buf = append(e.buf, magic...)
	e.buf = fmt.Appendf(e.buf, "%04d", version)
	e.aux("server", "redis-golang")
	e.aux("ctime", strconv.FormatInt(time.Now().Unix(), 10))
	n := 0
	for _, sdb := range snap.DBs {
		e.byte(opSelect)
		e.uvarint(uint64(sdb.ID))
		for i := range sdb.Entries {
			if n++; n%1024 == 0 && canceled != nil {
				select {
				case <-canceled:
					return ErrCanceled
				default:
				}
			}
			e.entry(&sdb.Entries[i])
			if e.err != nil {
				return e.err
			}
		}
	}
	e.byte(opEOF)
	e.flush()
	if e.err != nil {
		return e.err
	}
	sum := binary.LittleEndian.AppendUint64(nil, e.crc)
	_, err := w.Write(sum)
	return err
}

func (e *encoder) aux(k, v string) {
	e.byte(opAux)
	e.string(k)
	e.string(v)
}

func (e *encoder) entry(en *db.SnapshotEntry) {
	if en.Expire >= 0 {
		e.byte(opExpire)
		e.buf = binary.LittleEndian.AppendUint64(e.buf, uint64(en.Expire))
	}
	e.byte(byte(en.Type))
	e.string(en.Key)
	switch en.Type {
	case db.TypeString:
		e.bytes(en.Str)
	case db.TypeList:
		l := en.Value.([][]byte)
		e.uvarint(uint64(len(l)))
		for _, v := range l {
			e.bytes(v)
		}
	case db.TypeSet:
		s := en.Value.([]string)
		e.uvarint(uint64(len(s)))
		for _, m := range s {
			e.string(m)
		}
	case db.TypeHash:
		h := en.Value.([]db.HashField)
		e.uvarint(uint64(len(h)))
		for _, f := range h {
			e.string(f.Field)
			e.bytes(f.Value)
		}
	case db.TypeZSet:
		z := en.Value.([]db.ZMember)
		e.uvarint(uint64(len(z)))
		for _, m := range z {
			e.string(m.Member)
			e.float(m.Score)
		}
	default:
		e.err = fmt.Errorf("rdb: cannot encode type %d", en.Type)
	}
	e.maybeFlush()
}

// SaveFile writes snap to path atomically (temporary file, fsync, rename,
// fsync of the directory) and returns the file size.
func SaveFile(path string, snap *db.Snapshot, canceled <-chan struct{}) (int64, error) {
	var size int64
	err := fsutil.WriteAtomic(path, func(w io.Writer) error {
		cw := &countWriter{w: w}
		err := Encode(cw, snap, canceled)
		size = cw.n
		return err
	})
	return size, err
}

type countWriter struct {
	w io.Writer
	n int64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}
