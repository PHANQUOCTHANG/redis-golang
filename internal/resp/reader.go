package resp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"math"
	"slices"
)

const (
	// DefaultMaxBulkLen is Redis' default proto-max-bulk-len (512MB).
	DefaultMaxBulkLen = 512 << 20
	// DefaultMaxArrayLen matches Redis: a multibulk count above INT_MAX is invalid.
	DefaultMaxArrayLen = math.MaxInt32
	// MaxInlineLen is the longest inline command or header line accepted (PROTO_INLINE_MAX_SIZE).
	MaxInlineLen = 64 << 10
	// A command longer than this needs an authenticated client, as in Redis
	// (see Reader.Restricted).
	MaxUnauthArrayLen = 10
	MaxUnauthBulkLen  = 16 << 10
	// MaxDepth bounds nesting when reading generic values, so hostile input cannot exhaust the stack.
	MaxDepth = 64

	readBufSize = 16 << 10
	// Bulk payloads are read in chunks of this size, so memory grows with the bytes actually
	// received rather than with the length the peer announced.
	bulkChunk = 64 << 10
	// Never pre-allocate more array slots than this, whatever the peer announced.
	maxArrayPrealloc = 1024
)

// ProtocolError reports input that violates RESP. A server replies with
// "-ERR " + Error() and then closes the connection.
type ProtocolError struct{ Msg string }

func (e *ProtocolError) Error() string { return "Protocol error: " + e.Msg }

func protoErr(msg string) error { return &ProtocolError{Msg: msg} }

// IsProtocolError reports whether err is a *ProtocolError.
func IsProtocolError(err error) bool {
	var pe *ProtocolError
	return errors.As(err, &pe)
}

// Reader reads RESP from a stream. It handles commands split across TCP
// packets as well as several pipelined commands arriving in one packet.
type Reader struct {
	br          *bufio.Reader
	MaxBulkLen  int64
	MaxArrayLen int64
	// Restricted, if set, reports whether the peer still has to
	// authenticate. ReadCommand asks only when a command goes over
	// MaxUnauthArrayLen or MaxUnauthBulkLen, before reading or allocating
	// what was announced, and refuses the command if it returns true.
	Restricted func() bool
}

func NewReader(r io.Reader) *Reader {
	return &Reader{
		br:          bufio.NewReaderSize(r, readBufSize),
		MaxBulkLen:  DefaultMaxBulkLen,
		MaxArrayLen: DefaultMaxArrayLen,
	}
}

// Buffered returns the number of bytes already read from the stream but not
// yet parsed. A server uses it to gather pipelined commands into one batch.
func (r *Reader) Buffered() int { return r.br.Buffered() }

// ReadCommand reads the next client command: a multibulk array of bulk
// strings, or an inline command such as "PING\r\n". Empty commands (an empty
// line, "*0", "*-1") are skipped. The returned slices are owned by the caller.
//
// It returns io.EOF when the stream ends cleanly between commands,
// io.ErrUnexpectedEOF when it ends inside one, and a *ProtocolError for
// malformed input.
func (r *Reader) ReadCommand() ([][]byte, error) {
	for {
		b, err := r.br.Peek(1)
		if err != nil {
			return nil, err
		}
		var args [][]byte
		if b[0] == '*' {
			args, err = r.readMultibulk()
		} else {
			args, err = r.readInline()
		}
		if err != nil {
			return nil, err
		}
		if len(args) > 0 {
			return args, nil
		}
	}
}

func (r *Reader) readMultibulk() ([][]byte, error) {
	line, err := r.readLine("too big mbulk count string")
	if err != nil {
		return nil, err
	}
	n, ok := parseInt(line[1:])
	if !ok || n > r.MaxArrayLen {
		return nil, protoErr("invalid multibulk length")
	}
	if n > MaxUnauthArrayLen && r.Restricted != nil && r.Restricted() {
		return nil, protoErr("unauthenticated multibulk length")
	}
	if n <= 0 {
		return nil, nil
	}
	args := make([][]byte, 0, min(n, maxArrayPrealloc))
	for i := int64(0); i < n; i++ {
		line, err := r.readLine("too big bulk count string")
		if err != nil {
			return nil, unexpected(err)
		}
		if len(line) == 0 || line[0] != '$' {
			got := byte(' ')
			if len(line) > 0 {
				got = line[0]
			}
			return nil, protoErr("expected '$', got '" + string(got) + "'")
		}
		size, ok := parseInt(line[1:])
		if !ok || size < 0 || size > r.MaxBulkLen {
			return nil, protoErr("invalid bulk length")
		}
		if size > MaxUnauthBulkLen && r.Restricted != nil && r.Restricted() {
			return nil, protoErr("unauthenticated bulk length")
		}
		arg, err := r.readBulkBody(size)
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
	}
	return args, nil
}

func (r *Reader) readInline() ([][]byte, error) {
	line, err := r.readLine("too big inline request")
	if err != nil {
		return nil, err
	}
	args, ok := splitArgs(line)
	if !ok {
		return nil, protoErr("unbalanced quotes in request")
	}
	return args, nil
}

// ReadValue reads any RESP2 value. It is meant for the client side of the
// protocol (tests, and later the replica reading its master).
func (r *Reader) ReadValue() (Value, error) {
	return r.readValue(0)
}

func (r *Reader) readValue(depth int) (Value, error) {
	if depth > MaxDepth {
		return Value{}, protoErr("nesting too deep")
	}
	line, err := r.readLine("too big line")
	if err != nil {
		if depth > 0 {
			err = unexpected(err)
		}
		return Value{}, err
	}
	if len(line) == 0 {
		return Value{}, protoErr("empty line")
	}
	t := Type(line[0])
	body := line[1:]
	switch t {
	case SimpleString, Error:
		return Value{Type: t, Str: bytes.Clone(body)}, nil
	case Integer:
		n, ok := parseInt(body)
		if !ok {
			return Value{}, protoErr("invalid integer")
		}
		return Value{Type: t, Int: n}, nil
	case BulkString:
		n, ok := parseInt(body)
		if !ok || n < -1 || n > r.MaxBulkLen {
			return Value{}, protoErr("invalid bulk length")
		}
		if n == -1 {
			return Value{Type: t, Null: true}, nil
		}
		s, err := r.readBulkBody(n)
		if err != nil {
			return Value{}, err
		}
		return Value{Type: t, Str: s}, nil
	case Null:
		return Value{Type: t}, nil
	case Double, Boolean, BigNumber:
		return Value{Type: t, Str: bytes.Clone(body)}, nil
	case Verbatim:
		n, ok := parseInt(body)
		if !ok || n < 0 || n > r.MaxBulkLen {
			return Value{}, protoErr("invalid bulk length")
		}
		s, err := r.readBulkBody(n)
		if err != nil {
			return Value{}, err
		}
		return Value{Type: t, Str: s}, nil
	case Array, Map, Set, Push:
		n, ok := parseInt(body)
		if !ok || n < -1 || n > r.MaxArrayLen {
			return Value{}, protoErr("invalid multibulk length")
		}
		if n == -1 && t == Array {
			return Value{Type: t, Null: true}, nil
		}
		if n < 0 {
			return Value{}, protoErr("invalid multibulk length")
		}
		if t == Map {
			if n > r.MaxArrayLen/2 {
				return Value{}, protoErr("invalid multibulk length")
			}
			n *= 2
		}
		elems := make([]Value, 0, min(n, maxArrayPrealloc))
		for i := int64(0); i < n; i++ {
			v, err := r.readValue(depth + 1)
			if err != nil {
				return Value{}, unexpected(err)
			}
			elems = append(elems, v)
		}
		return Value{Type: t, Array: elems}, nil
	}
	return Value{}, protoErr("unknown type byte '" + string(line[0]) + "'")
}

// readLine returns the next line without its line ending. The slice may
// alias the internal buffer and is only valid until the next read.
func (r *Reader) readLine(tooBig string) ([]byte, error) {
	line, err := r.br.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		buf := bytes.Clone(line)
		for err == bufio.ErrBufferFull {
			if len(buf) > MaxInlineLen {
				return nil, protoErr(tooBig)
			}
			line, err = r.br.ReadSlice('\n')
			buf = append(buf, line...)
		}
		line = buf
	}
	if err != nil {
		if err == io.EOF && len(line) > 0 {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	line = line[:len(line)-1]
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	if len(line) > MaxInlineLen {
		return nil, protoErr(tooBig)
	}
	return line, nil
}

// readBulkBody reads n bytes followed by CRLF into a new slice.
func (r *Reader) readBulkBody(n int64) ([]byte, error) {
	var buf []byte
	if n <= bulkChunk {
		buf = make([]byte, n)
		if _, err := io.ReadFull(r.br, buf); err != nil {
			return nil, unexpected(err)
		}
	} else {
		buf = make([]byte, 0, bulkChunk)
		for int64(len(buf)) < n {
			step := int(min(n-int64(len(buf)), bulkChunk))
			start := len(buf)
			buf = slices.Grow(buf, step)[:start+step]
			if _, err := io.ReadFull(r.br, buf[start:]); err != nil {
				return nil, unexpected(err)
			}
		}
	}
	var crlf [2]byte
	if _, err := io.ReadFull(r.br, crlf[:]); err != nil {
		return nil, unexpected(err)
	}
	if crlf != [2]byte{'\r', '\n'} {
		return nil, protoErr("expected CRLF after bulk string")
	}
	return buf, nil
}

func unexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// parseInt parses a strict decimal int64: optional '-', then digits only.
// It does not allocate, unlike strconv.ParseInt(string(b)).
func parseInt(b []byte) (int64, bool) {
	neg := len(b) > 0 && b[0] == '-'
	if neg {
		b = b[1:]
	}
	if len(b) == 0 || len(b) > 19 {
		return 0, false
	}
	var n uint64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + uint64(c-'0')
	}
	if neg {
		if n > math.MaxInt64+1 {
			return 0, false
		}
		return -int64(n), true
	}
	if n > math.MaxInt64 {
		return 0, false
	}
	return int64(n), true
}

// splitArgs splits an inline command the way Redis' sdssplitargs does:
// whitespace separates arguments; "double quotes" support \n \r \t \b \a and
// \xHH escapes; 'single quotes' support \'. A closing quote must be followed
// by whitespace or the end of the line. It reports false for unbalanced quotes.
func splitArgs(line []byte) ([][]byte, bool) {
	var args [][]byte
	i, n := 0, len(line)
	for {
		for i < n && isSpace(line[i]) {
			i++
		}
		if i >= n {
			return args, true
		}
		var cur []byte
		inDouble, inSingle, done := false, false, false
		for !done {
			switch {
			case inDouble:
				switch {
				case i >= n:
					return nil, false
				case line[i] == '\\' && i+3 < n && line[i+1] == 'x' && isHex(line[i+2]) && isHex(line[i+3]):
					cur = append(cur, hexVal(line[i+2])<<4|hexVal(line[i+3]))
					i += 3
				case line[i] == '\\' && i+1 < n:
					i++
					cur = append(cur, unescape(line[i]))
				case line[i] == '"':
					if i+1 < n && !isSpace(line[i+1]) {
						return nil, false
					}
					done = true
				default:
					cur = append(cur, line[i])
				}
			case inSingle:
				switch {
				case i >= n:
					return nil, false
				case line[i] == '\\' && i+1 < n && line[i+1] == '\'':
					i++
					cur = append(cur, '\'')
				case line[i] == '\'':
					if i+1 < n && !isSpace(line[i+1]) {
						return nil, false
					}
					done = true
				default:
					cur = append(cur, line[i])
				}
			default:
				switch {
				case i >= n || isSpace(line[i]):
					done = true
				case line[i] == '"':
					inDouble = true
				case line[i] == '\'':
					inSingle = true
				default:
					cur = append(cur, line[i])
				}
			}
			if i < n {
				i++
			}
		}
		if cur == nil {
			cur = []byte{}
		}
		args = append(args, cur)
	}
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r'
}

func isHex(c byte) bool {
	return ('0' <= c && c <= '9') || ('a' <= c && c <= 'f') || ('A' <= c && c <= 'F')
}

func hexVal(c byte) byte {
	switch {
	case c <= '9':
		return c - '0'
	case c <= 'F':
		return c - 'A' + 10
	default:
		return c - 'a' + 10
	}
}

func unescape(c byte) byte {
	switch c {
	case 'n':
		return '\n'
	case 'r':
		return '\r'
	case 't':
		return '\t'
	case 'b':
		return '\b'
	case 'a':
		return '\a'
	}
	return c
}
