package resp

import (
	"bytes"
	"io"
	"testing"
)

// cyclicReader replays the same bytes forever.
type cyclicReader struct {
	data []byte
	pos  int
}

func (c *cyclicReader) Read(p []byte) (int, error) {
	n := 0
	for n < len(p) {
		k := copy(p[n:], c.data[c.pos:])
		n += k
		c.pos = (c.pos + k) % len(c.data)
	}
	return n, nil
}

func benchmarkRead(b *testing.B, cmd string) {
	r := NewReader(&cyclicReader{data: bytes.Repeat([]byte(cmd), 64)})
	b.SetBytes(int64(len(cmd)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := r.ReadCommand(); err != nil && err != io.EOF {
			b.Fatal(err)
		}
	}
}

func BenchmarkReadCommandSet(b *testing.B) {
	benchmarkRead(b, "*3\r\n$3\r\nSET\r\n$16\r\nkey:000000000001\r\n$32\r\nvalue-value-value-value-value-va\r\n")
}

func BenchmarkReadCommandInline(b *testing.B) {
	benchmarkRead(b, "PING\r\n")
}
