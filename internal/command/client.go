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
}

// NewClient returns the state for a freshly accepted connection.
func NewClient(id uint64) *Client {
	return &Client{ID: id}
}
