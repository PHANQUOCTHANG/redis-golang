package core

import (
	"container/heap"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// Blocking commands (BLPOP ...): a client that finds every key empty is
// parked, without holding the executor, until one of its keys receives
// data or its timeout passes.
//
//   - blocking maps each key to its blocked clients, in the order they
//     blocked: the first one to block is served first (FIFO).
//   - The keyspace's Modified hook marks a key with blocked clients as
//     ready. Ready keys are handled after the command that touched them
//     (handleReadyKeys): for each blocked client in order, while the key
//     holds a list, the client's command runs again. It pops the element
//     and replies, or, if another client took everything, blocks again.
//     Running the command again keeps one code path for serving: what is
//     propagated is the non-blocking twin (LPOP ...), as for an immediate
//     serve.
//   - Timeouts are a min-heap of deadlines; the executor loop wakes up for
//     the earliest one.
//   - A blocked client runs nothing else: the commands it pipelined after
//     the blocking one wait in its deferred queue, in order. The queue is
//     bounded by client-query-buffer-limit.

// blockedClient is the state of a client parked by a blocking command.
type blockedClient struct {
	cmd      *command.Command
	args     [][]byte
	keys     []watchKey
	deadline int64 // unix ms, 0: none
	req      *command.BlockRequest
	// deferred holds the commands received after the blocking one, and
	// deferredErr a protocol error that followed them.
	deferred    [][][]byte
	deferredErr error
	deferredMem int64 // what deferred holds in memory, see commandMem
	heapIdx     int   // position in the timeout heap, -1 if not in it
}

type blockingState struct {
	clients  map[*command.Client]*blockedClient
	byKey    map[watchKey][]*command.Client
	ready    []watchKey
	readySet map[watchKey]struct{}
	timeouts timeoutHeap
	timer    *time.Timer
	// handling is set while ready keys are served, so serving does not
	// recurse into itself.
	handling bool
}

func newBlockingState() blockingState {
	t := time.NewTimer(time.Hour)
	t.Stop()
	return blockingState{
		clients:  make(map[*command.Client]*blockedClient),
		byKey:    make(map[watchKey][]*command.Client),
		readySet: make(map[watchKey]struct{}),
		timer:    t,
	}
}

func (s *Server) isBlocked(c *command.Client) bool {
	_, ok := s.blocking.clients[c]
	return ok
}

// afterCommand blocks c if its command asked to.
func (s *Server) afterCommand(c *command.Client, cmd *command.Command, args [][]byte) {
	req := c.Block
	if req == nil {
		return
	}
	c.Block = nil
	b := &blockedClient{cmd: cmd, args: args, deadline: req.Deadline, req: req, heapIdx: -1}
	for _, k := range req.Keys {
		wk := watchKey{db: c.DB, key: string(k)}
		b.keys = append(b.keys, wk)
		s.blocking.byKey[wk] = append(s.blocking.byKey[wk], c)
	}
	s.blocking.clients[c] = b
	if b.deadline > 0 {
		heap.Push(&s.blocking.timeouts, timeoutEntry{deadline: b.deadline, c: c, b: b})
	}
}

// unblock forgets c's blocked state and returns it.
func (s *Server) unblock(c *command.Client) *blockedClient {
	b := s.blocking.clients[c]
	if b == nil {
		return nil
	}
	delete(s.blocking.clients, c)
	delete(s.repl.waiters, c)
	for _, k := range b.keys {
		q := s.blocking.byKey[k]
		for i, o := range q {
			if o == c {
				q = append(q[:i], q[i+1:]...)
				break
			}
		}
		if len(q) == 0 {
			delete(s.blocking.byKey, k)
		} else {
			s.blocking.byKey[k] = q
		}
	}
	if b.heapIdx >= 0 {
		heap.Remove(&s.blocking.timeouts, b.heapIdx)
	}
	return b
}

// signalReady is called for every modified key: a key with blocked
// clients may serve them now.
func (s *Server) signalReady(dbID int, key []byte) {
	if len(s.blocking.byKey) == 0 {
		return
	}
	if _, ok := s.blocking.byKey[watchKey{db: dbID, key: string(key)}]; !ok {
		return
	}
	k := watchKey{db: dbID, key: string(key)}
	if _, dup := s.blocking.readySet[k]; dup {
		return
	}
	s.blocking.readySet[k] = struct{}{}
	s.blocking.ready = append(s.blocking.ready, k)
}

// handleReadyKeys serves the clients blocked on keys that changed. Serving
// may change other keys (BLMOVE pushes to its destination), which become
// ready in turn: it loops until no key is ready.
func (s *Server) handleReadyKeys() {
	if len(s.blocking.ready) == 0 || s.blocking.handling {
		return
	}
	s.blocking.handling = true
	defer func() { s.blocking.handling = false }()
	for len(s.blocking.ready) > 0 {
		ready := s.blocking.ready
		s.blocking.ready = nil
		clear(s.blocking.readySet)
		for _, k := range ready {
			// A copy: serving changes the queue.
			queue := append([]*command.Client(nil), s.blocking.byKey[k]...)
			for _, c := range queue {
				if !s.keyCanServe(k) {
					break // the earlier clients took everything
				}
				if !s.isBlocked(c) {
					continue // served through another key meanwhile
				}
				s.serveBlocked(c)
			}
		}
	}
}

// keyCanServe reports whether k holds a list. Lists are never empty.
func (s *Server) keyCanServe(k watchKey) bool {
	o := s.keyspace.DB(k.db).Peek([]byte(k.key), time.Now().UnixMilli())
	return o != nil && o.Type == db.TypeList
}

// serveBlocked runs c's blocking command again; it either replies or
// blocks again, keeping its deadline and its place behind no one: it
// joins the end of its keys' queues, as in Redis.
func (s *Server) serveBlocked(c *command.Client) {
	b := s.unblock(c)
	s.exec(c, b.cmd, b.args)
	c.ReplOffset = s.repl.offset
	if c.Block != nil {
		c.Block.Deadline = b.deadline
		s.afterCommand(c, b.cmd, b.args)
		nb := s.blocking.clients[c]
		nb.deferred, nb.deferredErr, nb.deferredMem = b.deferred, b.deferredErr, b.deferredMem
		return
	}
	s.replyLater(c)
	s.resume(c, b)
}

// resume runs the commands c sent while it was blocked.
func (s *Server) resume(c *command.Client, b *blockedClient) {
	if len(b.deferred) > 0 || b.deferredErr != nil {
		s.runCommands(c, b.deferred, b.deferredErr)
	}
}

// blockTimeouts replies to the blocked clients whose deadline passed.
func (s *Server) blockTimeouts() {
	now := time.Now().UnixMilli()
	for len(s.blocking.timeouts) > 0 && s.blocking.timeouts[0].deadline <= now {
		c := s.blocking.timeouts[0].c
		b := s.unblock(c)
		b.req.TimeoutReply(&c.Reply)
		s.replyLater(c)
		s.resume(c, b)
	}
	s.handleReadyKeys()
}

// armBlockTimer makes the executor wake up at the earliest deadline.
func (s *Server) armBlockTimer() {
	t := s.blocking.timer
	t.Stop()
	if len(s.blocking.timeouts) == 0 {
		return
	}
	d := time.Until(time.UnixMilli(s.blocking.timeouts[0].deadline))
	t.Reset(max(d, 0))
}

// freeBlocked drops the blocked state of a client that disconnected.
func (s *Server) freeBlocked(c *command.Client) {
	s.unblock(c)
}

// timeoutHeap orders blocked clients by deadline.
type timeoutEntry struct {
	deadline int64
	c        *command.Client
	b        *blockedClient
}

type timeoutHeap []timeoutEntry

func (h timeoutHeap) Len() int           { return len(h) }
func (h timeoutHeap) Less(i, j int) bool { return h[i].deadline < h[j].deadline }
func (h timeoutHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].b.heapIdx = i
	h[j].b.heapIdx = j
}
func (h *timeoutHeap) Push(x any) {
	e := x.(timeoutEntry)
	e.b.heapIdx = len(*h)
	*h = append(*h, e)
}
func (h *timeoutHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	old[len(old)-1] = timeoutEntry{}
	*h = old[:len(old)-1]
	e.b.heapIdx = -1
	return e
}
