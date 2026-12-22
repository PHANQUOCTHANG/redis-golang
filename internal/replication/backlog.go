// Package replication holds the parts of replication that do not depend on
// the server: the backlog. The protocol lives in internal/core, next to the
// executor that owns the state.
package replication

// Backlog keeps the last bytes of the replication stream in a ring buffer,
// so a replica that lost its link for a moment can ask for the part it
// missed instead of the whole dataset.
//
// Every byte of the stream has an offset, counted from 1 since the
// replication history began. The backlog holds the offsets
// [First, Next); older bytes were overwritten.
type Backlog struct {
	buf  []byte
	next int64 // offset of the next byte written
	n    int   // bytes held
}

// NewBacklog returns an empty backlog of size bytes whose first byte will
// have offset next.
func NewBacklog(size int, next int64) *Backlog {
	return &Backlog{buf: make([]byte, max(size, 1)), next: next}
}

// Size is the capacity in bytes.
func (b *Backlog) Size() int { return len(b.buf) }

// Len is the number of bytes held.
func (b *Backlog) Len() int { return b.n }

// First is the offset of the oldest byte held (Next when empty).
func (b *Backlog) First() int64 { return b.next - int64(b.n) }

// Next is the offset the next byte written will have.
func (b *Backlog) Next() int64 { return b.next }

// Write appends p to the stream, overwriting the oldest bytes.
func (b *Backlog) Write(p []byte) {
	total := len(p)
	if len(p) > len(b.buf) {
		p = p[len(p)-len(b.buf):] // only the end can stay
	}
	// The byte at offset o lives at o mod size.
	at := int((b.next + int64(total-len(p))) % int64(len(b.buf)))
	c := copy(b.buf[at:], p)
	copy(b.buf, p[c:])
	b.next += int64(total)
	b.n = min(b.n+total, len(b.buf))
}

// Since returns a copy of the stream from offset on. ok is false when the
// backlog does not hold that part any more, or the offset is in the future.
// offset == Next is valid: nothing was missed.
func (b *Backlog) Since(offset int64) (p []byte, ok bool) {
	if offset < b.First() || offset > b.next {
		return nil, false
	}
	n := int(b.next - offset)
	p = make([]byte, n)
	at := int(offset % int64(len(b.buf)))
	c := copy(p, b.buf[at:])
	copy(p[c:], b.buf)
	return p, true
}
