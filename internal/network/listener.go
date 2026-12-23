// Package network accepts TCP connections and moves bytes. It knows RESP
// framing but nothing about commands: parsed commands go to the executor as
// Events, and reply bytes come back through Conn.Write.
package network

import (
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// EventKind says what happened on a connection.
type EventKind int

const (
	// EventOpen is always the first event of a connection.
	EventOpen EventKind = iota
	// EventCommands carries one or more parsed commands, in arrival order.
	EventCommands
	// EventClose is always the last event of a connection.
	EventClose
)

// Event is sent by a connection's reader goroutine to the executor.
// Events of one connection arrive in order.
type Event struct {
	Kind     EventKind
	Conn     *Conn
	Commands [][][]byte
	// Err is a protocol error found after Commands. The executor replies
	// with it after the replies to Commands, then closes the connection.
	Err error
	// Done, if set, is closed by the executor once it has handled the
	// event: the reader waits for it before trusting Conn's state.
	Done chan struct{}
}

// Options tune a Listener.
type Options struct {
	// MaxBatch caps the commands sent to the executor in one event, so one
	// client with a deep pipeline cannot starve the others.
	MaxBatch int
	// OutputLimit is the output buffer limit of a new connection (the
	// normal client class); the executor changes it with the class.
	OutputLimit OutputLimit
	Logger      *slog.Logger
}

// Listener accepts connections and runs their goroutines.
type Listener struct {
	ln     net.Listener
	events chan<- Event
	opts   Options

	done   chan struct{}
	nextID atomic.Uint64

	mu     sync.Mutex
	conns  map[*Conn]struct{}
	closed bool

	wg sync.WaitGroup
}

// Listen opens a TCP listener on addr. Events of every connection are sent
// to events. Call Serve to start accepting.
func Listen(addr string, events chan<- Event, opts Options) (*Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	if opts.MaxBatch <= 0 {
		opts.MaxBatch = 1024
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Listener{
		ln:     ln,
		events: events,
		opts:   opts,
		done:   make(chan struct{}),
		conns:  make(map[*Conn]struct{}),
	}, nil
}

// Addr returns the address the listener is bound to.
func (l *Listener) Addr() net.Addr { return l.ln.Addr() }

// Serve accepts connections until Close. It returns nil after Close.
func (l *Listener) Serve() error {
	var backoff time.Duration
	for {
		nc, err := l.ln.Accept()
		if err != nil {
			select {
			case <-l.done:
				return nil
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			// Typically EMFILE: wait a little instead of spinning.
			backoff = min(max(2*backoff, 5*time.Millisecond), time.Second)
			l.opts.Logger.Warn("accept failed", "err", err, "retry_in", backoff)
			time.Sleep(backoff)
			continue
		}
		backoff = 0
		l.start(nc)
	}
}

func (l *Listener) start(nc net.Conn) {
	c := &Conn{
		id:    l.nextID.Add(1),
		nc:    nc,
		fd:    socketFD(nc),
		log:   l.opts.Logger,
		limit: l.opts.OutputLimit,
		wake:  make(chan struct{}, 1),
		quit:  make(chan struct{}),
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		_ = nc.Close()
		return
	}
	l.conns[c] = struct{}{}
	l.wg.Add(2)
	l.mu.Unlock()

	go func() {
		defer l.wg.Done()
		c.readLoop(l.events, l.done, l.opts.MaxBatch)
		// A reader that stopped (EOF, error, shutdown) leaves the writer to
		// flush what is queued; the executor decides when to close.
	}()
	go func() {
		defer l.wg.Done()
		c.writeLoop()
		l.mu.Lock()
		delete(l.conns, c)
		l.mu.Unlock()
	}()
}

// Close stops accepting, closes every connection and waits for all
// connection goroutines to exit. Replies not sent yet are dropped.
func (l *Listener) Close() error { return l.close(0) }

// Shutdown is Close, but each connection first sends the replies already
// queued, for up to grace; then the remaining ones are closed.
func (l *Listener) Shutdown(grace time.Duration) error { return l.close(grace) }

func (l *Listener) close(grace time.Duration) error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.done)
	err := l.ln.Close()
	conns := make([]*Conn, 0, len(l.conns))
	for c := range l.conns {
		conns = append(conns, c)
	}
	l.mu.Unlock()

	if grace > 0 {
		for _, c := range conns {
			c.CloseAfterWrite()
		}
		flushed := make(chan struct{})
		go func() {
			l.wg.Wait()
			close(flushed)
		}()
		select {
		case <-flushed:
			return err
		case <-time.After(grace):
		}
	}
	for _, c := range conns {
		c.Close()
	}
	l.wg.Wait()
	return err
}
