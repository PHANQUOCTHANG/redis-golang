package resp

import (
	"math"
	"strings"
	"testing"
)

func TestWriter(t *testing.T) {
	tests := []struct {
		name  string
		write func(w *Writer)
		want  string
	}{
		{"ok", func(w *Writer) { w.OK() }, "+OK\r\n"},
		{"simple", func(w *Writer) { w.SimpleString("PONG") }, "+PONG\r\n"},
		{"simple strips CRLF", func(w *Writer) { w.SimpleString("a\r\nb") }, "+a  b\r\n"},
		{"error", func(w *Writer) { w.Error("ERR unknown command 'x'") }, "-ERR unknown command 'x'\r\n"},
		{"error strips CRLF", func(w *Writer) { w.Error("ERR a\nb") }, "-ERR a b\r\n"},
		{"integer", func(w *Writer) { w.Integer(1000) }, ":1000\r\n"},
		{"negative integer", func(w *Writer) { w.Integer(-1) }, ":-1\r\n"},
		{"min integer", func(w *Writer) { w.Integer(math.MinInt64) }, ":-9223372036854775808\r\n"},
		{"bulk", func(w *Writer) { w.Bulk([]byte("hello")) }, "$5\r\nhello\r\n"},
		{"bulk binary", func(w *Writer) { w.Bulk([]byte("a\r\nb")) }, "$4\r\na\r\nb\r\n"},
		{"bulk empty", func(w *Writer) { w.Bulk([]byte{}) }, "$0\r\n\r\n"},
		{"bulk string", func(w *Writer) { w.BulkString("hi") }, "$2\r\nhi\r\n"},
		{"null bulk", func(w *Writer) { w.NullBulk() }, "$-1\r\n"},
		{"empty array", func(w *Writer) { w.ArrayHeader(0) }, "*0\r\n"},
		{"null array", func(w *Writer) { w.NullArray() }, "*-1\r\n"},
		{"nested array", func(w *Writer) {
			w.ArrayHeader(2)
			w.Integer(1)
			w.ArrayHeader(1)
			w.NullBulk()
		}, "*2\r\n:1\r\n*1\r\n$-1\r\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var w Writer
			tt.write(&w)
			if got := string(w.Bytes()); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

// Whatever the writer emits, the reader must decode back to the same value.
func TestWriterRoundTrip(t *testing.T) {
	var w Writer
	w.ArrayHeader(5)
	w.SimpleString("OK")
	w.Error("ERR x")
	w.Integer(-7)
	w.Bulk([]byte("a\r\nb"))
	w.NullBulk()

	v, err := NewReader(strings.NewReader(string(w.Bytes()))).ReadValue()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := v.String(), `[+OK -ERR x :-7 "a\r\nb" $nil]`; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestWriterReset(t *testing.T) {
	var w Writer
	w.Bulk(make([]byte, 100))
	w.Reset(1 << 10)
	if w.Len() != 0 || cap(w.Bytes()) == 0 {
		t.Fatal("small buffer should be emptied and kept")
	}
	w.Bulk(make([]byte, 4<<10))
	w.Reset(1 << 10)
	if cap(w.Bytes()) != 0 {
		t.Fatal("buffer above keepCap should be released")
	}
}

// Encoding into a warm buffer must not allocate.
func TestWriterNoAllocs(t *testing.T) {
	var w Writer
	payload := []byte("value")
	allocs := testing.AllocsPerRun(100, func() {
		w.Reset(1 << 20)
		w.ArrayHeader(3)
		w.Integer(123456)
		w.Bulk(payload)
		w.SimpleString("OK")
	})
	if allocs != 0 {
		t.Fatalf("allocs = %v, want 0", allocs)
	}
}

func TestVerbatim(t *testing.T) {
	w := Writer{Proto: 2}
	w.Verbatim("a:1\r\n")
	if got := string(w.Bytes()); got != "$5\r\na:1\r\n\r\n" {
		t.Fatalf("RESP2: %q", got)
	}
	w = Writer{Proto: 3}
	w.Verbatim("a:1\r\n")
	if got := string(w.Bytes()); got != "=9\r\ntxt:a:1\r\n\r\n" {
		t.Fatalf("RESP3: %q", got)
	}
}
