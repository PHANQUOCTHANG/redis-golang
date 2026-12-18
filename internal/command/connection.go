package command

import (
	"math"
	"strconv"
	"strings"
)

// RedisVersion is the Redis release whose behaviour this server follows.
// HELLO reports it, and clients use it for feature detection.
const RedisVersion = "7.4.0"

// Connection commands: PING, ECHO, QUIT, HELLO.

func registerConnection(r *Registry) {
	r.Register(&Command{Name: "ping", Arity: -1, Flags: FlagFast, Handler: ping})
	r.Register(&Command{Name: "echo", Arity: 2, Flags: FlagFast, Handler: echo})
	r.Register(&Command{Name: "quit", Arity: -1, Flags: FlagNoScript | FlagLoading | FlagStale | FlagFast | FlagNoAuth, Handler: quit})
	r.Register(&Command{Name: "hello", Arity: -1, Flags: FlagNoScript | FlagLoading | FlagStale | FlagFast | FlagNoAuth, Handler: hello})
	r.Register(&Command{Name: "select", Arity: 2, Flags: FlagLoading | FlagStale | FlagFast, Handler: selectDB})
}

// SELECT index
func selectDB(c *Ctx, args [][]byte) {
	i, ok := ParseInt(args[1])
	if !ok {
		c.Reply.Error(ErrNotInteger)
		return
	}
	if i < math.MinInt32 || i > math.MaxInt32 {
		c.Reply.Error("ERR value is out of range, value must between -2147483648 and 2147483647")
		return
	}
	if i < 0 || i >= int64(c.Keyspace.Count()) {
		c.Reply.Error(ErrDBIndex)
		return
	}
	c.SelectDB(int(i))
	c.Reply.OK()
}

// PING [message]
func ping(c *Ctx, args [][]byte) {
	if c.Sub.Count() > 0 && !c.Reply.RESP3() && len(args) <= 2 {
		// A subscribed RESP2 connection only carries arrays.
		c.Reply.ArrayHeader(2)
		c.Reply.BulkString("pong")
		if len(args) == 1 {
			c.Reply.BulkString("")
		} else {
			c.Reply.Bulk(args[1])
		}
		return
	}
	switch len(args) {
	case 1:
		c.Reply.SimpleString("PONG")
	case 2:
		c.Reply.Bulk(args[1])
	default:
		c.Reply.Error(WrongArityError("ping"))
	}
}

// ECHO message
func echo(c *Ctx, args [][]byte) {
	c.Reply.Bulk(args[1])
}

// QUIT: reply OK, then close once the reply is sent. Commands pipelined
// after QUIT are not executed.
func quit(c *Ctx, _ [][]byte) {
	c.Reply.OK()
	c.CloseAfterReply = true
}

// HELLO [protover [AUTH username password] [SETNAME clientname]]
//
// Switches the connection to RESP2 or RESP3, optionally authenticating
// and naming it at the same time, and describes the server. go-redis
// sends "HELLO 3 [AUTH ...]" on every new connection.
func hello(c *Ctx, args [][]byte) {
	next := 1
	var ver int64
	if len(args) >= 2 {
		var err error
		ver, err = strconv.ParseInt(string(args[1]), 10, 64)
		if err != nil {
			c.Reply.Error("ERR Protocol version is not an integer or out of range")
			return
		}
		if ver < 2 || ver > 3 {
			c.Reply.Error("NOPROTO unsupported protocol version")
			return
		}
		next = 2
	}

	var user, pass, name []byte
	var setName bool
	for j := next; j < len(args); j++ {
		more := len(args) - 1 - j
		opt := string(args[j])
		switch {
		case strings.EqualFold(opt, "AUTH") && more >= 2:
			user, pass = args[j+1], args[j+2]
			j += 2
		case strings.EqualFold(opt, "SETNAME") && more >= 1:
			name, setName = args[j+1], true
			j++
		default:
			c.Reply.Error("ERR Syntax error in HELLO option '" + opt + "'")
			return
		}
	}
	if user != nil {
		if !c.authenticate(user, pass) {
			c.Reply.Error(ErrWrongPass)
			return
		}
		c.Authenticated = true
	}
	if !c.Authenticated {
		c.Reply.Error("NOAUTH HELLO must be called with the client already authenticated, " +
			"otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate " +
			"the client and select the RESP protocol version at the same time")
		return
	}
	if setName {
		if !ValidClientName(name) {
			c.Reply.Error("ERR Client names cannot contain spaces, newlines or special characters.")
			return
		}
		c.Name = string(name)
	}
	if ver != 0 {
		c.Reply.Proto = int(ver) // this reply already uses it
	}

	// A map in RESP3; in RESP2 a flat array of key/value pairs.
	c.Reply.MapHeader(7)
	c.Reply.BulkString("server")
	c.Reply.BulkString("redis")
	c.Reply.BulkString("version")
	c.Reply.BulkString(RedisVersion)
	c.Reply.BulkString("proto")
	c.Reply.Integer(int64(c.Reply.Proto))
	c.Reply.BulkString("id")
	c.Reply.Integer(int64(c.ID))
	c.Reply.BulkString("mode")
	c.Reply.BulkString("standalone")
	c.Reply.BulkString("role")
	c.Reply.BulkString("master")
	c.Reply.BulkString("modules")
	c.Reply.ArrayHeader(0)
}

// ErrWrongPass is the reply to failed authentication.
const ErrWrongPass = "WRONGPASS invalid username-password pair or user is disabled."

// authenticate checks a username and password with the executor's
// Authenticate; without one, as with no requirepass in Redis, the
// "default" user accepts any password.
func (c *Ctx) authenticate(user, pass []byte) bool {
	if c.Authenticate != nil {
		return c.Authenticate(user, pass)
	}
	return string(user) == "default"
}

// ValidClientName: printable ASCII without spaces, as Redis requires of
// client names (HELLO SETNAME, CLIENT SETNAME) and library names.
func ValidClientName(name []byte) bool {
	for _, ch := range name {
		if ch < '!' || ch > '~' {
			return false
		}
	}
	return true
}
