package command

// Connection commands: PING.

func registerConnection(r *Registry) {
	r.Register(&Command{Name: "ping", Arity: -1, Handler: ping})
}

// PING [message]
func ping(c *Client, args [][]byte) {
	switch len(args) {
	case 1:
		c.Reply.SimpleString("PONG")
	case 2:
		c.Reply.Bulk(args[1])
	default:
		c.Reply.Error(WrongArityError("ping"))
	}
}
