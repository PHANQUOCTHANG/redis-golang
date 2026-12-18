package rdb

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/dict"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/quicklist"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/set"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/zset"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

const now int64 = 1767225600000

func TestCRC64MatchesRedis(t *testing.T) {
	// Check value of CRC-64/Jones as Redis computes it (src/crc64.c test).
	if got := crcUpdate(0, []byte("123456789")); got != 0xe9c6d914c4b8d9ca {
		t.Fatalf("crc64 = %#x", got)
	}
	// Incremental updates give the same result.
	if got := crcUpdate(crcUpdate(0, []byte("1234")), []byte("56789")); got != 0xe9c6d914c4b8d9ca {
		t.Fatalf("incremental crc64 = %#x", got)
	}
}

// sample builds a keyspace with every type, binary data, TTLs and several
// databases.
func sample() *db.Keyspace {
	ks := db.NewKeyspace(16)
	d0, d5, d15 := ks.DB(0), ks.DB(5), ks.DB(15)
	d0.SetKey([]byte("str"), db.NewString([]byte("hello")), false, now)
	d0.SetKey([]byte("bin\x00\r\n"), db.NewString([]byte{0, 1, 2, 255}), false, now)
	d0.SetKey([]byte("empty"), db.NewString([]byte{}), false, now)
	d0.SetKey([]byte("ttl"), db.NewString([]byte("x")), false, now)
	d0.SetExpire([]byte("ttl"), now+60_000)

	l := quicklist.New()
	for i := range 1000 {
		l.PushBack([]byte(fmt.Sprint("e", i)))
	}
	d5.SetKey([]byte("list"), db.NewList(l), false, now)
	s := set.New(0)
	for i := range 300 {
		s.Add(fmt.Sprint("m", i))
	}
	d5.SetKey([]byte("set"), db.NewSet(s), false, now)

	h := dict.New[[]byte]()
	h.Set("f1", []byte("v1"))
	h.Set("f2", []byte(""))
	d15.SetKey([]byte("hash"), db.NewHash(h), false, now)
	z := zset.New()
	z.Insert("a", 1.5)
	z.Insert("b", math.Inf(-1))
	z.Insert("c", math.Inf(1))
	z.Insert("d", -0.25)
	z.Insert("e", 1e300)
	d15.SetKey([]byte("zset"), db.NewZSet(z), false, now)
	d15.SetExpire([]byte("zset"), now+1)
	return ks
}

func encode(t *testing.T, ks *db.Keyspace) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := Encode(&buf, ks.Snapshot(now), nil); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// decodeAll loads data into a new keyspace.
func decodeAll(data []byte) (*db.Keyspace, error) {
	ks := db.NewKeyspace(16)
	d, err := NewDecoder(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	for {
		e, err := d.Next()
		if errors.Is(err, io.EOF) {
			return ks, nil
		}
		if err != nil {
			return nil, err
		}
		if e.DB < 0 || e.DB >= ks.Count() {
			return nil, fmt.Errorf("bad db %d", e.DB)
		}
		ks.DB(e.DB).Restore(e.Key, db.ObjectFromSnapshot(e.Type, e.Str, e.Value), e.Expire, 0)
	}
}

func TestRoundTrip(t *testing.T) {
	ks := sample()
	data := encode(t, ks)
	back, err := decodeAll(data)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := back.Digest(now), ks.Digest(now); got != want {
		t.Fatalf("round trip:\n%s\nwant\n%s", got, want)
	}
}

func TestExpiredKeysAreNotSaved(t *testing.T) {
	ks := sample()
	var buf bytes.Buffer
	if err := Encode(&buf, ks.Snapshot(now+10), nil); err != nil { // zset expired at now+1
		t.Fatal(err)
	}
	back, err := decodeAll(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if back.DB(15).Peek([]byte("zset"), now) != nil {
		t.Fatal("an expired key was saved")
	}
	if back.DB(0).Peek([]byte("ttl"), now) == nil {
		t.Fatal("a live key with a TTL was lost")
	}
}

// Every damaged byte and every truncation is detected: the loader never
// trusts a file it cannot verify, and never panics on one.
func TestDamagedFilesAreRejected(t *testing.T) {
	data := encode(t, sample())
	for i := range data {
		bad := bytes.Clone(data)
		bad[i] ^= 0x41
		if _, err := decodeAll(bad); err == nil {
			t.Fatalf("flipping byte %d of %d went unnoticed", i, len(data))
		}
	}
	for n := range len(data) {
		if _, err := decodeAll(data[:n]); err == nil {
			t.Fatalf("file cut at %d of %d bytes loaded", n, len(data))
		}
	}
}

func TestSaveFileIsAtomic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dump.rdb")
	if err := os.WriteFile(path, []byte("old content"), 0o644); err != nil {
		t.Fatal(err)
	}
	// A canceled save leaves the old file in place and no temporary file.
	canceled := make(chan struct{})
	close(canceled)
	big := db.NewKeyspace(1)
	for i := range 5000 {
		big.DB(0).SetKey([]byte(fmt.Sprint(i)), db.NewString([]byte("v")), false, now)
	}
	if _, err := SaveFile(path, big.Snapshot(now), canceled); !errors.Is(err, ErrCanceled) {
		t.Fatalf("err = %v, want ErrCanceled", err)
	}
	if b, _ := os.ReadFile(path); string(b) != "old content" {
		t.Fatalf("canceled save replaced the file: %q", b)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Fatalf("leftover files: %v", entries)
	}

	size, err := SaveFile(path, sample().Snapshot(now), nil)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	if int64(len(data)) != size {
		t.Fatalf("size %d, file %d", size, len(data))
	}
	if _, err := decodeAll(data); err != nil {
		t.Fatal(err)
	}
}
