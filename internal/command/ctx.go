package command

import "github.com/PHANQUOCTHANG/redis-golang/internal/db"

// Ctx is what a handler sees while running one command. The executor
// reuses a single Ctx, so handlers must not keep it.
type Ctx struct {
	*Client
	Keyspace *db.Keyspace
	// DB is the client's selected database.
	DB *db.DB
	// Now is the command's logical time (unix ms), read once before the
	// command runs. Every expiration check in the command uses it.
	Now int64
}

// SelectDB switches the client to database i.
func (c *Ctx) SelectDB(i int) {
	c.Client.DB = i
	c.DB = c.Keyspace.DB(i)
}
