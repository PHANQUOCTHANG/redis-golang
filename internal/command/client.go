package command

import "github.com/PHANQUOCTHANG/redis-golang/internal/resp"

// Client is the per-connection state that command handlers see. It is owned
// by the executor goroutine: handlers run there and need no locking.
type Client struct {
	ID   uint64
	Name string
	// DB is the index of the selected database (SELECT).
	DB int

	// scan is the key snapshot of this client's SCAN in progress (MVP, see
	// keys.go).
	scan scanSnapshot

	// Reply collects the replies of the batch being executed. The executor
	// hands its bytes to the connection after the batch.
	Reply resp.Writer

	// CloseAfterReply asks the executor to stop running this client's
	// commands and close the connection once the replies are sent (QUIT).
	CloseAfterReply bool
}

// NewClient returns the state for a freshly accepted connection.
func NewClient(id uint64) *Client {
	return &Client{ID: id}
}
