package network

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

// Conn is one client connection. It runs two goroutines:
//
//   - the reader parses commands and sends them to the executor in batches;
//   - the writer sends the reply bytes the executor queued with Write.
//
// The executor never blocks on a Conn: Write only appends to a queue. When a
// client stops reading and its queue passes the output limit, the connection
// is dropped.
type Conn struct {
	id  uint64
	nc  net.Conn
	fd  int64
	log *slog.Logger

	mu         sync.Mutex
	limit      OutputLimit
	softSince  time.Time // when the queue went over the soft limit; zero: under it
	pending    []byte    // replies waiting for the writer goroutine
	inflight   int       // bytes the writer goroutine is sending right now
	spare      []byte    // buffer the writer gives back, reused for pending
	closeAfter bool      // close once pending is flushed (QUIT, protocol error)
	closed     bool

	wake      chan struct{} // capacity 1: "pending has data or closeAfter changed"
	quit      chan struct{} // closed by Close
	closeOnce sync.Once
}

// ID is unique for the server's lifetime; it is the client id.
func (c *Conn) ID() uint64 { return c.id }

// RemoteAddr returns the peer address.
func (c *Conn) RemoteAddr() net.Addr { return c.nc.RemoteAddr() }

// LocalAddr returns the server side address of the connection.
func (c *Conn) LocalAddr() net.Addr { return c.nc.LocalAddr() }

// FD is the socket's file descriptor (a SOCKET handle on Windows), or -1
// if it is not known. CLIENT LIST reports it.
func (c *Conn) FD() int64 { return c.fd }

// Queued is the number of reply bytes not sent yet (CLIENT LIST omem).
func (c *Conn) Queued() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending) + c.inflight
}

// socketFD reads the descriptor of nc once, when the connection starts.
func socketFD(nc net.Conn) int64 {
	sc, ok := nc.(syscall.Conn)
	if !ok {
		return -1
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return -1
	}
	fd := int64(-1)
	if raw.Control(func(f uintptr) { fd = int64(f) }) != nil {
		return -1
	}
	return fd
}

// OutputLimit bounds the reply bytes a client may leave unread, like
// Redis' client-output-buffer-limit. Past Hard bytes the client is
// disconnected at once; past Soft bytes it is disconnected if it stays
// above for longer than SoftFor. A zero Hard or Soft disables that bound.
type OutputLimit struct {
	Class   string // client class, for the log: normal, pubsub
	Hard    int
	Soft    int
	SoftFor time.Duration
}

// exceeded reports whether a queue of size bytes breaks the limit at now.
// softSince is the time the queue went over the soft limit (zero if not);
// it is updated.
func (l OutputLimit) exceeded(size int, now time.Time, softSince *time.Time) bool {
	if l.Hard > 0 && size > l.Hard {
		return true
	}
	if l.Soft <= 0 || size <= l.Soft {
		*softSince = time.Time{}
		return false
	}
	if softSince.IsZero() {
		*softSince = now
		return false
	}
	return now.Sub(*softSince) > l.SoftFor
}

// SetOutputLimit changes the limit, when the client changes class (it
// subscribes to a channel ...). It applies from the next Write.
func (c *Conn) SetOutputLimit(l OutputLimit) {
	c.mu.Lock()
	c.limit = l
	c.mu.Unlock()
}

// Write queues reply bytes for the client. It copies b, never blocks, and
// reports false if the connection is closed or was just closed because its
// output queue exceeded the limit. The queue counts the bytes being sent,
// too: a client that does not read leaves them in memory as well.
func (c *Conn) Write(b []byte) bool {
	if len(b) == 0 {
		return true
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false
	}
	size := len(c.pending) + c.inflight + len(b)
	if c.limit.exceeded(size, time.Now(), &c.softSince) {
		limit := c.limit
		c.mu.Unlock()
		c.log.Warn("closing client: output buffer limit reached",
			"id", c.id, "class", limit.Class, "queued", size, "hard", limit.Hard, "soft", limit.Soft)
		c.Close()
		return false
	}
	c.pending = append(c.pending, b...)
	c.mu.Unlock()
	c.signal()
	return true
}

// CloseAfterWrite closes the connection once every queued reply is sent.
func (c *Conn) CloseAfterWrite() {
	c.mu.Lock()
	c.closeAfter = true
	c.mu.Unlock()
	c.signal()
}

// Close closes the connection now, dropping queued replies. Safe to call
// from any goroutine, more than once.
func (c *Conn) Close() {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.pending = nil
		c.mu.Unlock()
		close(c.quit)
		_ = c.nc.Close()
	})
}

func (c *Conn) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Conn) writeLoop() {
	for {
		select {
		case <-c.wake:
		case <-c.quit:
			return
		}
		for {
			c.mu.Lock()
			if c.closed {
				c.mu.Unlock()
				return
			}
			if len(c.pending) == 0 {
				closeNow := c.closeAfter
				c.mu.Unlock()
				if closeNow {
					c.Close()
					return
				}
				break
			}
			buf := c.pending
			c.pending, c.spare = c.spare[:0], nil
			c.inflight = len(buf)
			c.mu.Unlock()

			if _, err := c.nc.Write(buf); err != nil {
				c.Close()
				return
			}

			c.mu.Lock()
			c.inflight = 0
			if cap(buf) <= maxSpareBuffer {
				c.spare = buf[:0]
			}
			c.mu.Unlock()
		}
	}
}

// maxSpareBuffer: a buffer that grew for one huge reply is not kept around.
const maxSpareBuffer = 64 << 10

// readLoop parses commands and forwards them in batches. Everything already
// sitting in the read buffer (a pipeline) goes to the executor as one event,
// so the channel hop is paid once per batch rather than once per command.
func (c *Conn) readLoop(events chan<- Event, done <-chan struct{}, maxBatch int) {
	send := func(ev Event) bool {
		select {
		case events <- ev:
			return true
		case <-done:
			return false
		}
	}
	if !send(Event{Kind: EventOpen, Conn: c}) {
		return
	}
	defer send(Event{Kind: EventClose, Conn: c})

	r := resp.NewReader(c.nc)
	for {
		cmd, err := r.ReadCommand()
		if err != nil {
			c.readFailed(err, nil, send)
			return
		}
		batch := [][][]byte{cmd}
		for r.Buffered() > 0 && len(batch) < maxBatch {
			cmd, err = r.ReadCommand()
			if err != nil {
				c.readFailed(err, batch, send)
				return
			}
			batch = append(batch, cmd)
		}
		if !send(Event{Kind: EventCommands, Conn: c, Commands: batch}) {
			return
		}
	}
}

// readFailed delivers the commands parsed before the error. A protocol error
// travels with them so the executor replies to it after the earlier commands,
// in order, then closes the connection.
func (c *Conn) readFailed(err error, batch [][][]byte, send func(Event) bool) {
	if resp.IsProtocolError(err) {
		send(Event{Kind: EventCommands, Conn: c, Commands: batch, Err: err})
		return
	}
	if len(batch) > 0 {
		send(Event{Kind: EventCommands, Conn: c, Commands: batch})
	}
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, net.ErrClosed) {
		c.log.Debug("read error", "id", c.id, "err", err)
	}
}
