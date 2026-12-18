package resp

import "strconv"

// Writer encodes RESP2 replies into an in-memory buffer. It never fails and
// never touches the network: the caller hands Bytes() to a connection writer.
type Writer struct {
	buf []byte
}

// Bytes returns the encoded replies. The slice is valid until the next write or Reset.
func (w *Writer) Bytes() []byte { return w.buf }

// Len returns the number of encoded bytes.
func (w *Writer) Len() int { return len(w.buf) }

// Reset empties the buffer, keeping its capacity unless it grew beyond keepCap.
func (w *Writer) Reset(keepCap int) {
	if cap(w.buf) > keepCap {
		w.buf = nil
		return
	}
	w.buf = w.buf[:0]
}

// SimpleString writes "+s\r\n". CR and LF in s are replaced by spaces.
func (w *Writer) SimpleString(s string) {
	w.buf = append(w.buf, '+')
	w.appendLine(s)
}

// Error writes "-msg\r\n". msg must start with an error code such as "ERR"
// or "WRONGTYPE". CR and LF are replaced by spaces, as Redis does.
func (w *Writer) Error(msg string) {
	w.buf = append(w.buf, '-')
	w.appendLine(msg)
}

// Integer writes ":n\r\n".
func (w *Writer) Integer(n int64) {
	w.buf = append(w.buf, ':')
	w.buf = strconv.AppendInt(w.buf, n, 10)
	w.buf = append(w.buf, '\r', '\n')
}

// Bulk writes "$len\r\nb\r\n".
func (w *Writer) Bulk(b []byte) {
	w.header('$', len(b))
	w.buf = append(w.buf, b...)
	w.buf = append(w.buf, '\r', '\n')
}

// BulkString is Bulk for a string, without converting it first.
func (w *Writer) BulkString(s string) {
	w.header('$', len(s))
	w.buf = append(w.buf, s...)
	w.buf = append(w.buf, '\r', '\n')
}

// NullBulk writes the null bulk string "$-1\r\n".
func (w *Writer) NullBulk() { w.buf = append(w.buf, "$-1\r\n"...) }

// ArrayHeader writes "*n\r\n"; the caller then writes n elements.
func (w *Writer) ArrayHeader(n int) { w.header('*', n) }

// MapHeader starts a map of n key/value pairs; the caller then writes 2n
// elements. RESP2 has no map type: it is a flat array of 2n elements.
func (w *Writer) MapHeader(n int) { w.header('*', 2*n) }

// NullArray writes the null array "*-1\r\n".
func (w *Writer) NullArray() { w.buf = append(w.buf, "*-1\r\n"...) }

// OK writes "+OK\r\n".
func (w *Writer) OK() { w.buf = append(w.buf, "+OK\r\n"...) }

func (w *Writer) header(prefix byte, n int) {
	w.buf = append(w.buf, prefix)
	w.buf = strconv.AppendInt(w.buf, int64(n), 10)
	w.buf = append(w.buf, '\r', '\n')
}

func (w *Writer) appendLine(s string) {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\r' || c == '\n' {
			c = ' '
		}
		w.buf = append(w.buf, c)
	}
	w.buf = append(w.buf, '\r', '\n')
}
