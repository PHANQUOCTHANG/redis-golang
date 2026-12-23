package command

import "github.com/PHANQUOCTHANG/redis-golang/internal/resp"

// Client is the per-connection state that command handlers see. It is owned
// by the executor goroutine: handlers run there and need no locking.
type Client struct {
	ID   uint64
	Name string
	// LibName and LibVer name the client library (CLIENT SETINFO).
	LibName, LibVer string
	// Addr is the peer address, "ip:port" (SLOWLOG, CLIENT LIST).
	Addr string
	// Created and LastActive are unix ms: when the connection was opened
	// and when it last sent a command. LastCmd is that command's name.
	Created    int64
	LastActive int64
	LastCmd    string
	// DB is the index of the selected database (SELECT).
	DB int
	// Authenticated: the client may run commands. Without requirepass
	// every client is.
	Authenticated bool

	// Reply collects the replies of the batch being executed. The executor
	// hands its bytes to the connection after the batch.
	Reply resp.Writer

	// CloseAfterReply asks the executor to stop running this client's
	// commands and close the connection once the replies are sent (QUIT).
	CloseAfterReply bool

	// ReplyPending is set by the executor while the client waits in its
	// list of replies to hand out at the end of the loop iteration.
	ReplyPending bool

	// Tx is the transaction state (MULTI ... EXEC).
	Tx Transaction
	// Watch is the optimistic lock state (WATCH), owned by the executor.
	Watch WatchState
	// Sub holds the channels and patterns subscribed to (Pub/Sub).
	Sub Subscriptions

	// Replica is set once the connection is a replication link (PSYNC): it
	// receives the replication stream, never replies.
	Replica bool
	// ReplicaPort is the port the replica listens on (REPLCONF).
	ReplicaPort int
	// ReplOffset is the replication offset after the client's last
	// command: what WAIT waits for the replicas to acknowledge.
	ReplOffset int64

	// Block is set by a blocking command that found nothing to serve; the
	// executor takes it and blocks the client (see Ctx.BlockOn).
	Block *BlockRequest

	// DenyBlocking is set while a command must not block the client:
	// inside EXEC, while the AOF is replayed. A blocking command then
	// behaves as if its timeout expired at once.
	DenyBlocking bool
}

// Transaction is a client's MULTI state: the commands queued until EXEC.
type Transaction struct {
	// Active: MULTI was called and neither EXEC nor DISCARD yet.
	Active bool
	// Queue holds the commands to run at EXEC, in order.
	Queue []Queued
	// Aborted: a command was rejected while queuing (unknown command,
	// wrong arity ...), so EXEC fails with EXECABORT.
	Aborted bool
	// Flags is the union of the queued commands' flags: EXEC of a
	// transaction holding a write is refused like a write.
	Flags Flags
	// Mem is the memory Queue takes, bounded by client-query-buffer-limit.
	Mem int64
}

// Subscriptions are a client's Pub/Sub channels and patterns, in the order
// they were subscribed to.
type Subscriptions struct {
	Channels OrderedSet
	Patterns OrderedSet
}

// Count is the number of subscriptions, as SUBSCRIBE replies report it.
func (s *Subscriptions) Count() int { return s.Channels.Len() + s.Patterns.Len() }

// OrderedSet is a set of strings that remembers insertion order.
type OrderedSet struct {
	index map[string]struct{}
	order []string
}

// Add adds v and reports whether it was new.
func (s *OrderedSet) Add(v string) bool {
	if _, ok := s.index[v]; ok {
		return false
	}
	if s.index == nil {
		s.index = make(map[string]struct{})
	}
	s.index[v] = struct{}{}
	s.order = append(s.order, v)
	return true
}

// Remove removes v and reports whether it was there.
func (s *OrderedSet) Remove(v string) bool {
	if _, ok := s.index[v]; !ok {
		return false
	}
	delete(s.index, v)
	for i, o := range s.order {
		if o == v {
			s.order = append(s.order[:i], s.order[i+1:]...)
			break
		}
	}
	return true
}

// Has reports whether v is in the set.
func (s *OrderedSet) Has(v string) bool {
	_, ok := s.index[v]
	return ok
}

// Len is the number of elements.
func (s *OrderedSet) Len() int { return len(s.order) }

// Values returns a copy of the elements, oldest first.
func (s *OrderedSet) Values() []string { return append([]string(nil), s.order...) }

// WatchState lists the keys a client watches. Dirty is set as soon as
// one of them is modified: the next EXEC then fails.
type WatchState struct {
	Keys  []WatchedKey
	Dirty bool
}

// WatchedKey is one watched key. Expired: the key was already logically
// expired when WATCH ran, so its deletion is not a change.
type WatchedKey struct {
	DB      int
	Key     string
	Expired bool
}

// Queued is a command waiting in a transaction.
type Queued struct {
	Cmd  *Command
	Args [][]byte
}

// Reset leaves the transaction: back to normal mode, queue dropped.
func (t *Transaction) Reset() {
	clear(t.Queue) // do not keep the arguments alive
	*t = Transaction{Queue: t.Queue[:0]}
}

// NewClient returns the state for a freshly accepted connection.
func NewClient(id uint64) *Client {
	return &Client{ID: id, Authenticated: true, Reply: resp.Writer{Proto: 2}}
}
