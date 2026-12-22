// Package propagate encodes the effects of write commands as a stream of
// RESP commands, the format shared by the AOF and by replication.
//
// Commands of all 16 databases go through one stream, so the stream must
// say which database each command belongs to. Like Redis, it remembers the
// last database it wrote and inserts "SELECT n" before a command of another
// database. Each destination (the AOF, each replica) owns its own Stream,
// so each one tracks its own last database.
package propagate

import "strconv"

// Stream appends encoded commands to Buf. The zero value starts with no
// database selected, so the first command always gets a SELECT.
type Stream struct {
	// Buf holds the encoded commands; the owner drains it (writes it to the
	// AOF file, sends it to a replica) and truncates it.
	Buf []byte

	lastDB int // database of the last command + 1; 0 = unknown
}

// Feed appends argv as a command of database db, preceded by SELECT db if
// the previous command was for another database (or there was none).
func (s *Stream) Feed(db int, argv [][]byte) {
	if s.lastDB != db+1 {
		s.Buf = AppendCommandStrings(s.Buf, "SELECT", strconv.Itoa(db))
		s.lastDB = db + 1
	}
	s.Buf = AppendCommand(s.Buf, argv)
}

// ResetDB forgets the last database, so the next command starts with a
// SELECT. Call it whenever the stream restarts on a new medium: a new AOF
// file, a new replica, after a full resynchronization.
func (s *Stream) ResetDB() { s.lastDB = 0 }

// LastDB is the database of the last command, -1 if unknown.
func (s *Stream) LastDB() int { return s.lastDB - 1 }

// AppendCommand appends argv as a RESP array of bulk strings.
func AppendCommand(dst []byte, argv [][]byte) []byte {
	dst = appendHeader(dst, '*', len(argv))
	for _, a := range argv {
		dst = appendHeader(dst, '$', len(a))
		dst = append(dst, a...)
		dst = append(dst, '\r', '\n')
	}
	return dst
}

// AppendCommandStrings is AppendCommand for string arguments.
func AppendCommandStrings(dst []byte, argv ...string) []byte {
	dst = appendHeader(dst, '*', len(argv))
	for _, a := range argv {
		dst = appendHeader(dst, '$', len(a))
		dst = append(dst, a...)
		dst = append(dst, '\r', '\n')
	}
	return dst
}

func appendHeader(dst []byte, prefix byte, n int) []byte {
	dst = append(dst, prefix)
	dst = strconv.AppendInt(dst, int64(n), 10)
	return append(dst, '\r', '\n')
}
