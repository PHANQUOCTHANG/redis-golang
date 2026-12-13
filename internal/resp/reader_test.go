package resp

import (
	"errors"
	"io"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"
)

func readAll(t *testing.T, r *Reader) ([][]string, error) {
	t.Helper()
	var out [][]string
	for {
		args, err := r.ReadCommand()
		if err != nil {
			return out, err
		}
		cmd := make([]string, len(args))
		for i, a := range args {
			cmd[i] = string(a)
		}
		out = append(out, cmd)
	}
}

func TestReadCommand(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want [][]string
	}{
		{"multibulk", "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", [][]string{{"GET", "k"}}},
		{"empty bulk", "*2\r\n$4\r\nECHO\r\n$0\r\n\r\n", [][]string{{"ECHO", ""}}},
		{"binary bulk", "*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n", [][]string{{"ECHO", "a\r\nb"}}},
		{"pipelined", "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n", [][]string{{"PING"}, {"PING"}}},
		{"empty arrays skipped", "*0\r\n*-1\r\n*1\r\n$4\r\nPING\r\n", [][]string{{"PING"}}},
		{"inline", "PING\r\n", [][]string{{"PING"}}},
		{"inline LF only", "ECHO hi\n", [][]string{{"ECHO", "hi"}}},
		{"inline extra spaces", "  SET   k \t v  \r\n", [][]string{{"SET", "k", "v"}}},
		{"inline empty lines skipped", "\r\n\r\nPING\r\n", [][]string{{"PING"}}},
		{"inline double quotes", `SET k "hello world"` + "\r\n", [][]string{{"SET", "k", "hello world"}}},
		{"inline escapes", `ECHO "a\nb\x41\"c"` + "\r\n", [][]string{{"ECHO", "a\nbA\"c"}}},
		{"inline single quotes", `ECHO 'it\'s'` + "\r\n", [][]string{{"ECHO", "it's"}}},
		{"inline empty quoted", `ECHO ""` + "\r\n", [][]string{{"ECHO", ""}}},
		{"inline quote mid token", `ECHO a"b c"` + "\r\n", [][]string{{"ECHO", "ab c"}}},
		{"mixed inline and multibulk", "PING\r\n*1\r\n$4\r\nPING\r\n", [][]string{{"PING"}, {"PING"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := readAll(t, NewReader(strings.NewReader(tt.in)))
			if err != io.EOF {
				t.Fatalf("err = %v, want io.EOF", err)
			}
			if !equal(got, tt.want) {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

// TCP may deliver a command one byte at a time, or cut anywhere.
func TestReadCommandSplitPackets(t *testing.T) {
	in := "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\nPING\r\n"
	got, err := readAll(t, NewReader(iotest.OneByteReader(strings.NewReader(in))))
	if err != io.EOF {
		t.Fatalf("err = %v", err)
	}
	want := [][]string{{"SET", "key", "value"}, {"PING"}}
	if !equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestReadCommandLargeBulk(t *testing.T) {
	payload := strings.Repeat("x", 3*bulkChunk+17)
	in := "*2\r\n$4\r\nECHO\r\n$" + strconv.Itoa(len(payload)) + "\r\n" + payload + "\r\n"
	got, err := readAll(t, NewReader(iotest.HalfReader(strings.NewReader(in))))
	if err != io.EOF {
		t.Fatalf("err = %v", err)
	}
	if len(got) != 1 || got[0][1] != payload {
		t.Fatalf("large bulk not read back intact")
	}
}

func TestReadCommandProtocolErrors(t *testing.T) {
	tests := []struct {
		name, in, msg string
	}{
		{"bad multibulk length", "*abc\r\n", "invalid multibulk length"},
		{"multibulk length plus sign", "*+1\r\n", "invalid multibulk length"},
		{"multibulk too long", "*2147483648\r\n", "invalid multibulk length"},
		{"expected dollar", "*1\r\n:1\r\n", "expected '$', got ':'"},
		{"negative bulk", "*1\r\n$-1\r\n", "invalid bulk length"},
		{"bulk over limit", "*1\r\n$536870913\r\n", "invalid bulk length"},
		{"bulk without CRLF", "*1\r\n$4\r\nPINGxx", "expected CRLF after bulk string"},
		{"unbalanced double quote", "ECHO \"abc\r\n", "unbalanced quotes in request"},
		{"unbalanced single quote", "ECHO 'abc\r\n", "unbalanced quotes in request"},
		{"closing quote not followed by space", "ECHO \"a\"b\r\n", "unbalanced quotes in request"},
		{"inline too big", strings.Repeat("a", MaxInlineLen+1) + "\r\n", "too big inline request"},
		{"inline too big without newline", strings.Repeat("a", 2*MaxInlineLen), "too big inline request"},
		{"mbulk count too big", "*" + strings.Repeat("1", MaxInlineLen+1) + "\r\n", "too big mbulk count string"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := readAll(t, NewReader(strings.NewReader(tt.in)))
			var pe *ProtocolError
			if !errors.As(err, &pe) {
				t.Fatalf("err = %v, want ProtocolError", err)
			}
			if pe.Msg != tt.msg {
				t.Fatalf("msg = %q, want %q", pe.Msg, tt.msg)
			}
		})
	}
}

// A huge announced length must not allocate before the data arrives.
func TestReadCommandDoesNotTrustAnnouncedLengths(t *testing.T) {
	in := "*2147483647\r\n$536870912\r\nabc"
	r := NewReader(strings.NewReader(in))
	before := totalAlloc()
	_, err := r.ReadCommand()
	grew := totalAlloc() - before
	if err != io.ErrUnexpectedEOF {
		t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
	}
	if grew > 1<<20 {
		t.Fatalf("reader allocated %d bytes for a 3-byte payload", grew)
	}
}

func totalAlloc() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.TotalAlloc
}

func TestReadCommandEOF(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want error
	}{
		{"clean", "", io.EOF},
		{"inside header", "*2\r", io.ErrUnexpectedEOF},
		{"inside args", "*2\r\n$3\r\nGET\r\n", io.ErrUnexpectedEOF},
		{"inside bulk", "*1\r\n$4\r\nPI", io.ErrUnexpectedEOF},
		{"inline without newline", "PING", io.ErrUnexpectedEOF},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewReader(strings.NewReader(tt.in)).ReadCommand()
			if err != tt.want {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestReadValue(t *testing.T) {
	in := "+OK\r\n-ERR bad\r\n:-42\r\n$5\r\nhello\r\n$-1\r\n*-1\r\n*3\r\n:1\r\n*1\r\n+x\r\n$0\r\n\r\n"
	r := NewReader(strings.NewReader(in))
	want := []string{`+OK`, `-ERR bad`, `:-42`, `"hello"`, `$nil`, `*nil`, `[:1 [+x] ""]`}
	for i, w := range want {
		v, err := r.ReadValue()
		if err != nil {
			t.Fatalf("value %d: %v", i, err)
		}
		if got := v.String(); got != w {
			t.Fatalf("value %d = %s, want %s", i, got, w)
		}
	}
	if _, err := r.ReadValue(); err != io.EOF {
		t.Fatalf("err = %v, want io.EOF", err)
	}
}

func TestReadValueTooDeep(t *testing.T) {
	in := strings.Repeat("*1\r\n", MaxDepth+2) + ":1\r\n"
	_, err := NewReader(strings.NewReader(in)).ReadValue()
	if !IsProtocolError(err) {
		t.Fatalf("err = %v, want ProtocolError", err)
	}
}

func equal(a, b [][]string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if len(a[i]) != len(b[i]) {
			return false
		}
		for j := range a[i] {
			if a[i][j] != b[i][j] {
				return false
			}
		}
	}
	return true
}

func TestParseInt(t *testing.T) {
	ok := map[string]int64{
		"0": 0, "-0": 0, "42": 42, "-42": -42,
		"9223372036854775807":  9223372036854775807,
		"-9223372036854775808": -9223372036854775808,
	}
	for in, want := range ok {
		if got, valid := parseInt([]byte(in)); !valid || got != want {
			t.Errorf("parseInt(%q) = %d, %v; want %d", in, got, valid, want)
		}
	}
	for _, in := range []string{"", "-", "+1", "1a", " 1", "9223372036854775808", "-9223372036854775809", "12345678901234567890"} {
		if _, valid := parseInt([]byte(in)); valid {
			t.Errorf("parseInt(%q) accepted invalid input", in)
		}
	}
}
