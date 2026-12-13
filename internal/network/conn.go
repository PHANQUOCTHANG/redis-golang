package network

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"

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
	log *slog.Logger

	outputLimit int

	mu         sync.Mutex
	pending    []byte // replies waiting for the writer goroutine
	spare      []byte // buffer the writer gives back, reused for pending
	closeAfter bool   // close once pending is flushed (QUIT, protocol error)
	closed     bool

	wake      chan struct{} // capacity 1: "pending has data or closeAfter changed"
	quit      chan struct{} // closed by Close
	closeOnce sync.Once
}

// ID is unique for the server's lifetime; it is the client id.
func (c *Conn) ID() uint64 { return c.id }

// RemoteAddr returns the peer address.
func (c *Conn) RemoteAddr() net.Addr { return c.nc.RemoteAddr() }

// Write queues reply bytes for the client. It copies b, never blocks, and
// reports false if the connection is closed or was just closed because its
// output queue exceeded the limit.
func (c *Conn) Write(b []byte) bool {
	if len(b) == 0 {
		return true
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false
	}
	if c.outputLimit > 0 && len(c.pending)+len(b) > c.outputLimit {
		c.mu.Unlock()
		c.log.Warn("closing client: output buffer limit reached", "id", c.id, "limit", c.outputLimit)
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
			c.mu.Unlock()

			if _, err := c.nc.Write(buf); err != nil {
				c.Close()
				return
			}

			c.mu.Lock()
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
