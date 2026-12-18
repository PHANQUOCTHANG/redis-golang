package propagate

import (
	"strings"
	"testing"
)

func args(s ...string) [][]byte {
	out := make([][]byte, len(s))
	for i, a := range s {
		out[i] = []byte(a)
	}
	return out
}

// cmd renders a command the way the stream encodes it.
func cmd(s ...string) string { return string(AppendCommandStrings(nil, s...)) }

func TestFeedInsertsSelectOnDatabaseChange(t *testing.T) {
	var s Stream
	s.Feed(0, args("SET", "a", "1"))
	s.Feed(3, args("SET", "b", "2"))
	s.Feed(3, args("INCR", "b"))
	s.Feed(0, args("SET", "c", "3"))

	want := cmd("SELECT", "0") + cmd("SET", "a", "1") +
		cmd("SELECT", "3") + cmd("SET", "b", "2") + cmd("INCR", "b") +
		cmd("SELECT", "0") + cmd("SET", "c", "3")
	if got := string(s.Buf); got != want {
		t.Fatalf("stream:\n%q\nwant\n%q", got, want)
	}
}

func TestResetDBForcesSelect(t *testing.T) {
	var s Stream
	s.Feed(5, args("DEL", "k"))
	s.Buf = s.Buf[:0] // drained by the owner
	s.Feed(5, args("DEL", "k"))
	if strings.Contains(string(s.Buf), "SELECT") {
		t.Fatalf("same database again must not select: %q", s.Buf)
	}
	s.Buf = s.Buf[:0]
	s.ResetDB() // e.g. a new AOF file was opened
	s.Feed(5, args("DEL", "k"))
	if want := cmd("SELECT", "5") + cmd("DEL", "k"); string(s.Buf) != want {
		t.Fatalf("after ResetDB: %q, want %q", s.Buf, want)
	}
}

func TestStreamsTrackTheirOwnDatabase(t *testing.T) {
	// The AOF and a replica each have their own stream: a replica that
	// connects later must still receive a SELECT for its first command.
	var aof, replica Stream
	aof.Feed(2, args("SET", "a", "1"))
	replica.Feed(2, args("SET", "b", "2"))
	if !strings.HasPrefix(string(replica.Buf), cmd("SELECT", "2")) {
		t.Fatalf("replica stream must start with SELECT: %q", replica.Buf)
	}
}

func TestBinarySafeArguments(t *testing.T) {
	got := string(AppendCommand(nil, [][]byte{[]byte("SET"), []byte("k"), []byte("a\r\nb\x00")}))
	want := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\na\r\nb\x00\r\n"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}
