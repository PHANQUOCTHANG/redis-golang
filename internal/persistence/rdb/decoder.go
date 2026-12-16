package rdb

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"

	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// ErrChecksum means the file content does not match its checksum.
var ErrChecksum = errors.New("rdb: checksum mismatch, the file is damaged")

// maxString bounds a string read from a file, like the protocol's bulk
// limit: a damaged length must not make the server allocate gigabytes.
const maxString = 512 << 20

// Entry is one key read from a file.
type Entry struct {
	DB     int
	Key    string
	Type   db.Type
	Expire int64 // absolute unix ms; -1 = no TTL
	Str    []byte
	Value  any // as in db.SnapshotEntry
}

// Decoder reads a file key by key, so a large file can be loaded in steps.
type Decoder struct {
	br  *bufio.Reader
	crc uint64
	db  int
	end bool
	buf []byte
}

// NewDecoder checks the header and returns a decoder positioned on the
// first key.
func NewDecoder(r io.Reader) (*Decoder, error) {
	d := &Decoder{br: bufio.NewReaderSize(r, 64<<10)}
	head, err := d.read(len(magic) + 4)
	if err != nil {
		return nil, fmt.Errorf("rdb: header: %w", err)
	}
	if string(head[:len(magic)]) != magic {
		return nil, errors.New("rdb: not a snapshot file (bad magic)")
	}
	v, err := strconv.Atoi(string(head[len(magic):]))
	if err != nil || v < 1 || v > version {
		return nil, fmt.Errorf("rdb: unsupported version %q", head[len(magic):])
	}
	return d, nil
}

// read returns the next n bytes (valid until the next call) and adds them
// to the checksum.
func (d *Decoder) read(n int) ([]byte, error) {
	if cap(d.buf) < n {
		d.buf = make([]byte, n)
	}
	b := d.buf[:n]
	if _, err := io.ReadFull(d.br, b); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	d.crc = crcUpdate(d.crc, b)
	return b, nil
}

func (d *Decoder) byte() (byte, error) {
	b, err := d.read(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (d *Decoder) uvarint() (uint64, error) {
	var x uint64
	var s uint
	for i := 0; i < binary.MaxVarintLen64; i++ {
		b, err := d.byte()
		if err != nil {
			return 0, err
		}
		if b < 0x80 {
			return x | uint64(b)<<s, nil
		}
		x |= uint64(b&0x7f) << s
		s += 7
	}
	return 0, errors.New("rdb: bad length")
}

// count reads an element count; prealloc is a safe capacity for it.
func (d *Decoder) count() (n int, prealloc int, err error) {
	u, err := d.uvarint()
	if err != nil {
		return 0, 0, err
	}
	if u > math.MaxInt32 {
		return 0, 0, errors.New("rdb: bad element count")
	}
	return int(u), min(int(u), 1024), nil
}

func (d *Decoder) bytes() ([]byte, error) {
	n, err := d.uvarint()
	if err != nil {
		return nil, err
	}
	if n > maxString {
		return nil, errors.New("rdb: string too long")
	}
	b, err := d.read(int(n))
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), b...), nil
}

func (d *Decoder) string() (string, error) {
	b, err := d.bytes()
	return string(b), err
}

func (d *Decoder) uint64() (uint64, error) {
	b, err := d.read(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

// Next returns the next key. After the last one it verifies the checksum
// and returns io.EOF (or ErrChecksum).
func (d *Decoder) Next() (Entry, error) {
	if d.end {
		return Entry{}, io.EOF
	}
	expire := int64(-1)
	for {
		op, err := d.byte()
		if err != nil {
			return Entry{}, err
		}
		switch op {
		case opAux:
			if _, err := d.string(); err != nil {
				return Entry{}, err
			}
			if _, err := d.string(); err != nil {
				return Entry{}, err
			}
		case opSelect:
			n, err := d.uvarint()
			if err != nil {
				return Entry{}, err
			}
			if n > math.MaxInt32 {
				return Entry{}, errors.New("rdb: bad database number")
			}
			d.db = int(n)
		case opExpire:
			u, err := d.uint64()
			if err != nil {
				return Entry{}, err
			}
			expire = int64(u)
		case opEOF:
			d.end = true
			want := d.crc
			var sum [8]byte
			if _, err := io.ReadFull(d.br, sum[:]); err != nil {
				return Entry{}, fmt.Errorf("rdb: checksum: %w", io.ErrUnexpectedEOF)
			}
			if binary.LittleEndian.Uint64(sum[:]) != want {
				return Entry{}, ErrChecksum
			}
			return Entry{}, io.EOF
		default:
			return d.entry(db.Type(op), expire)
		}
	}
}

func (d *Decoder) entry(t db.Type, expire int64) (Entry, error) {
	key, err := d.string()
	if err != nil {
		return Entry{}, err
	}
	e := Entry{DB: d.db, Key: key, Type: t, Expire: expire}
	switch t {
	case db.TypeString:
		e.Str, err = d.bytes()
	case db.TypeList:
		e.Value, err = d.list()
	case db.TypeSet:
		e.Value, err = d.set()
	case db.TypeHash:
		e.Value, err = d.hash()
	case db.TypeZSet:
		e.Value, err = d.zset()
	default:
		return Entry{}, fmt.Errorf("rdb: unknown value type %d", t)
	}
	return e, err
}

func (d *Decoder) list() ([][]byte, error) {
	n, pre, err := d.count()
	if err != nil {
		return nil, err
	}
	out := make([][]byte, 0, pre)
	for range n {
		v, err := d.bytes()
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

func (d *Decoder) set() ([]string, error) {
	n, pre, err := d.count()
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, pre)
	for range n {
		m, err := d.string()
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

func (d *Decoder) hash() ([]db.HashField, error) {
	n, pre, err := d.count()
	if err != nil {
		return nil, err
	}
	out := make([]db.HashField, 0, pre)
	for range n {
		f, err := d.string()
		if err != nil {
			return nil, err
		}
		v, err := d.bytes()
		if err != nil {
			return nil, err
		}
		out = append(out, db.HashField{Field: f, Value: v})
	}
	return out, nil
}

func (d *Decoder) zset() ([]db.ZMember, error) {
	n, pre, err := d.count()
	if err != nil {
		return nil, err
	}
	out := make([]db.ZMember, 0, pre)
	for range n {
		m, err := d.string()
		if err != nil {
			return nil, err
		}
		u, err := d.uint64()
		if err != nil {
			return nil, err
		}
		score := math.Float64frombits(u)
		if math.IsNaN(score) {
			return nil, errors.New("rdb: NaN score")
		}
		out = append(out, db.ZMember{Member: m, Score: score})
	}
	return out, nil
}
