package command

import "github.com/PHANQUOCTHANG/redis-golang/internal/resp"

// Client is the per-connection state that command handlers see. It is owned
// by the executor goroutine: handlers run there and need no locking.
type Client struct {
	ID   uint64
	Name string
	// DB is the index of the selected database (SELECT).
	DB int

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
}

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
	return &Client{ID: id}
}
