package core

import (
	"cmp"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
	"github.com/PHANQUOCTHANG/redis-golang/internal/network"
)

// Client management: CLIENT, maxclients and the idle timeout.
//
// Every connection's state lives on the executor, so closing one from there
// (CLIENT KILL, timeout) is: drop its state at once (subscriptions, watched
// keys, blocking), then close the socket. Its reader goroutine then fails,
// sends the connection's last event, and the events still in flight find no
// client and are ignored. A client never runs a command after it was killed.

const errMaxClients = "ERR max number of clients reached"

func (s *Server) registerClientCommand() {
	conn := command.FlagNoScript | command.FlagLoading | command.FlagStale
	admin := conn | command.FlagAdmin
	s.registry.Register(&command.Command{Name: "client", Arity: -2, Subcommands: map[string]*command.Command{
		"id":      {Name: "id", Arity: 2, Flags: conn, Handler: func(c *command.Ctx, _ [][]byte) { c.Reply.Integer(int64(c.ID)) }},
		"getname": {Name: "getname", Arity: 2, Flags: conn, Handler: clientGetName},
		"setname": {Name: "setname", Arity: 3, Flags: conn, Handler: clientSetName},
		"setinfo": {Name: "setinfo", Arity: 4, Flags: conn, Handler: clientSetInfo},
		"info":    {Name: "info", Arity: 2, Flags: conn, Handler: s.clientInfo},
		"list":    {Name: "list", Arity: -2, Flags: admin, Handler: s.clientList},
		"kill":    {Name: "kill", Arity: -3, Flags: admin, Handler: s.clientKill},
		"help":    {Name: "help", Arity: 2, Flags: command.FlagLoading | command.FlagStale, Handler: clientHelp},
	}})
}

// acceptClient admits a new connection, or refuses it past maxclients: the
// client gets the error, then the connection closes.
func (s *Server) acceptClient(conn *network.Conn) {
	if len(s.clients) >= s.cfg.MaxClients {
		s.stats.rejected++
		conn.Write([]byte("-" + errMaxClients + "\r\n"))
		conn.CloseAfterWrite()
		return
	}
	c := command.NewClient(conn.ID())
	c.Authenticated = s.cfg.RequirePass == ""
	c.Addr = conn.RemoteAddr().String()
	c.Created = time.Now().UnixMilli()
	c.LastActive = c.Created
	s.stats.connections++
	s.clients[conn] = c
	s.connOf[c] = conn
	conn.SetAuthenticated(c.Authenticated)
	if !c.Authenticated {
		s.updateClientClass(c)
	}
}

// maxUnauthOutput bounds the replies left unread by a client that has not
// authenticated: it only ever gets short errors, so a client that reads
// them never comes near it.
const maxUnauthOutput = 1 << 20

// authChanged passes c's authentication on to its connection after its
// commands ran (AUTH, HELLO AUTH, RESET): the limits of unauthenticated
// clients depend on it. was is the state before them.
//
// RESET keeps the output limit of a normal client: replies to commands
// sent while authenticated may still be queued.
func (s *Server) authChanged(c *command.Client, was bool) {
	conn := s.connOf[c]
	if conn == nil || c.Authenticated == was {
		return
	}
	conn.SetAuthenticated(c.Authenticated)
	if c.Authenticated && !c.Replica {
		s.updateClientClass(c)
	}
}

// killClient closes another client's connection now, from the executor.
// Replies it has not been sent yet are dropped, as in Redis.
func (s *Server) killClient(c *command.Client) {
	conn := s.connOf[c]
	if conn == nil {
		return
	}
	delete(s.clients, conn)
	s.freeClient(c)
	conn.Close()
}

// commandMem is about what a parsed command takes in memory: its bytes and
// one slice header per argument, plus its own. The headers matter: they
// outweigh the bytes of short commands.
func commandMem(args [][]byte) int64 {
	const sliceHeader = 24
	n := int64(sliceHeader * (len(args) + 1))
	for _, a := range args {
		n += int64(len(a))
	}
	return n
}

// checkQueryBuffer disconnects c if the commands kept for it, because it
// is blocked or in MULTI, take more than client-query-buffer-limit. None
// of them runs.
func (s *Server) checkQueryBuffer(c *command.Client, mem int64) {
	if mem <= s.cfg.QueryBufferLimit {
		return
	}
	s.stats.queryLimit++
	s.log.Warn("closing client: query buffer limit reached",
		"id", c.ID, "addr", c.Addr, "waiting", mem, "limit", s.cfg.QueryBufferLimit)
	c.CloseAfterReply = true // stops the batch being run
	s.killClient(c)
}

// closeIdleClients disconnects the clients idle for more than timeout
// seconds. Blocked clients wait for their own timeout, and subscribers are
// expected to be idle, so neither is closed, as in Redis.
func (s *Server) closeIdleClients(now int64) {
	if s.cfg.Timeout <= 0 {
		return
	}
	limit := int64(s.cfg.Timeout) * 1000
	for _, c := range s.clients {
		if now-c.LastActive <= limit || c.Sub.Count() > 0 || c.Replica || s.blocking.clients[c] != nil {
			continue
		}
		s.log.Debug("closing idle client", "id", c.ID, "addr", c.Addr)
		s.killClient(c)
	}
}

func clientGetName(c *command.Ctx, _ [][]byte) {
	if c.Name == "" {
		c.Reply.NullBulk()
		return
	}
	c.Reply.BulkString(c.Name)
}

// CLIENT SETNAME name; an empty name removes it.
func clientSetName(c *command.Ctx, args [][]byte) {
	if !command.ValidClientName(args[2]) {
		c.Reply.Error("ERR Client names cannot contain spaces, newlines or special characters.")
		return
	}
	c.Name = string(args[2])
	c.Reply.OK()
}

// CLIENT SETINFO LIB-NAME|LIB-VER value: client libraries announce
// themselves with it when they connect (go-redis does).
func clientSetInfo(c *command.Ctx, args [][]byte) {
	attr := strings.ToLower(string(args[2]))
	var field *string
	switch attr {
	case "lib-name":
		field = &c.LibName
	case "lib-ver":
		field = &c.LibVer
	default:
		c.Reply.Error("ERR Unrecognized option '" + string(args[2]) + "'")
		return
	}
	if !command.ValidClientName(args[3]) {
		c.Reply.Error("ERR " + attr + " cannot contain spaces, newlines or special characters.")
		return
	}
	*field = string(args[3])
	c.Reply.OK()
}

// CLIENT INFO: the calling client's line of CLIENT LIST.
func (s *Server) clientInfo(c *command.Ctx, _ [][]byte) {
	var b strings.Builder
	s.writeClientInfo(&b, c.Client, time.Now().UnixMilli())
	c.Reply.Verbatim(b.String())
}

// CLIENT LIST [TYPE normal|master|replica|pubsub] [ID id [id ...]]
func (s *Server) clientList(c *command.Ctx, args [][]byte) {
	match := func(*command.Client) bool { return true }
	switch {
	case len(args) == 4 && strings.EqualFold(string(args[2]), "type"):
		typ, ok := parseClientType(string(args[3]))
		if !ok {
			c.Reply.Error("ERR Unknown client type '" + string(args[3]) + "'")
			return
		}
		match = func(cl *command.Client) bool { return clientType(cl) == typ }
	case len(args) > 3 && strings.EqualFold(string(args[2]), "id"):
		ids := make(map[uint64]bool, len(args)-3)
		for _, a := range args[3:] {
			id, ok := command.ParseInt(a)
			if !ok {
				c.Reply.Error("ERR Invalid client ID")
				return
			}
			ids[uint64(id)] = true // ids start at 1: 0 or less matches none
		}
		match = func(cl *command.Client) bool { return ids[cl.ID] }
	case len(args) != 2:
		c.Reply.Error(command.ErrSyntax)
		return
	}
	now := time.Now().UnixMilli()
	var b strings.Builder
	for _, cl := range s.clientsByID() {
		if match(cl) {
			s.writeClientInfo(&b, cl, now)
		}
	}
	c.Reply.Verbatim(b.String())
}

// clientsByID lists the clients oldest first, as Redis does.
func (s *Server) clientsByID() []*command.Client {
	list := make([]*command.Client, 0, len(s.clients))
	for _, c := range s.clients {
		list = append(list, c)
	}
	slices.SortFunc(list, func(a, b *command.Client) int { return cmp.Compare(a.ID, b.ID) })
	return list
}

// clientFilter is what CLIENT KILL selects clients by.
type clientFilter struct {
	id     uint64
	typ    string
	addr   string
	laddr  string
	maxAge int64 // seconds; 0: any
	skipMe bool
}

// CLIENT KILL addr:port, or CLIENT KILL <filter value> ... with filters
// ID, TYPE, ADDR, LADDR, USER, SKIPME and MAXAGE. The first form replies
// OK and may kill the caller; the second replies the number killed and
// skips the caller unless SKIPME no.
func (s *Server) clientKill(c *command.Ctx, args [][]byte) {
	f := clientFilter{skipMe: true}
	oldForm := len(args) == 3
	if oldForm {
		f.addr, f.skipMe = string(args[2]), false
	} else if !parseKillFilter(c, args[2:], &f) {
		return
	}
	now := time.Now().UnixMilli()
	killed := 0
	for _, cl := range s.clientsByID() {
		if !s.killMatches(cl, &f, now) || (cl == c.Client && f.skipMe) {
			continue
		}
		killed++
		if cl == c.Client {
			// The reply still goes out, then the connection closes.
			cl.CloseAfterReply = true
			continue
		}
		s.killClient(cl)
	}
	switch {
	case !oldForm:
		c.Reply.Integer(int64(killed))
	case killed == 0:
		c.Reply.Error("ERR No such client")
	default:
		c.Reply.OK()
	}
}

func parseKillFilter(c *command.Ctx, args [][]byte, f *clientFilter) bool {
	for i := 0; i < len(args); i += 2 {
		if i+1 >= len(args) {
			c.Reply.Error(command.ErrSyntax)
			return false
		}
		val := string(args[i+1])
		switch strings.ToLower(string(args[i])) {
		case "id":
			id, ok := command.ParseInt(args[i+1])
			if !ok || id < 1 {
				c.Reply.Error("ERR client-id should be greater than 0")
				return false
			}
			f.id = uint64(id)
		case "type":
			typ, ok := parseClientType(val)
			if !ok {
				c.Reply.Error("ERR Unknown client type '" + val + "'")
				return false
			}
			f.typ = typ
		case "addr":
			f.addr = val
		case "laddr":
			f.laddr = val
		case "user":
			if val != "default" {
				c.Reply.Error("ERR No such user '" + val + "'")
				return false
			}
		case "skipme":
			switch strings.ToLower(val) {
			case "yes":
				f.skipMe = true
			case "no":
				f.skipMe = false
			default:
				c.Reply.Error(command.ErrSyntax)
				return false
			}
		case "maxage":
			n, ok := command.ParseInt(args[i+1])
			if !ok {
				c.Reply.Error("ERR maxage is not an integer or out of range")
				return false
			}
			f.maxAge = n
		default:
			c.Reply.Error(command.ErrSyntax)
			return false
		}
	}
	return true
}

func (s *Server) killMatches(c *command.Client, f *clientFilter, now int64) bool {
	if f.id != 0 && c.ID != f.id {
		return false
	}
	if f.typ != "" && clientType(c) != f.typ {
		return false
	}
	if f.addr != "" && c.Addr != f.addr {
		return false
	}
	if f.laddr != "" && s.localAddr(c) != f.laddr {
		return false
	}
	if f.maxAge != 0 && (now-c.Created)/1000 < f.maxAge {
		return false
	}
	return true
}

// parseClientType maps a TYPE argument to a client class; replica and
// slave are one class.
func parseClientType(name string) (string, bool) {
	switch strings.ToLower(name) {
	case "normal", "pubsub", "master":
		return strings.ToLower(name), true
	case "replica", "slave":
		return "replica", true
	}
	return "", false
}

// clientType is the class of a client. The link to our own master is not a
// client connection, so "master" matches nothing.
func clientType(c *command.Client) string {
	if c.Replica {
		return "replica"
	}
	if c.Sub.Count() > 0 {
		return "pubsub"
	}
	return "normal"
}

func (s *Server) localAddr(c *command.Client) string {
	if conn := s.connOf[c]; conn != nil {
		return conn.LocalAddr().String()
	}
	return ""
}

// writeClientInfo writes one CLIENT LIST line, with Redis 7.4's fields in
// its order. qbuf is the commands waiting behind a blocking one: there is no
// other query buffer here.
func (s *Server) writeClientInfo(b *strings.Builder, c *command.Client, now int64) {
	conn := s.connOf[c]
	fd, omem, events := int64(-1), 0, "r"
	if conn != nil {
		fd, omem = conn.FD(), conn.Queued()
		if omem > 0 {
			events = "rw"
		}
	}
	multi, multiMem := -1, 0
	if c.Tx.Active {
		multi = len(c.Tx.Queue)
		for _, q := range c.Tx.Queue {
			for _, a := range q.Args {
				multiMem += len(a)
			}
		}
	}
	blocked := s.blocking.clients[c]
	var qbuf int64
	if blocked != nil {
		qbuf = blocked.deferredMem
	}
	cmd := c.LastCmd
	if cmd == "" {
		cmd = "NULL"
	}
	sep := ""
	field := func(k, v string) {
		b.WriteString(sep)
		sep = " "
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(v)
	}
	num := func(k string, v int64) { field(k, strconv.FormatInt(v, 10)) }
	num("id", int64(c.ID))
	field("addr", c.Addr)
	field("laddr", s.localAddr(c))
	num("fd", fd)
	field("name", c.Name)
	num("age", (now-c.Created)/1000)
	num("idle", (now-c.LastActive)/1000)
	field("flags", clientFlags(c, blocked != nil))
	num("db", int64(c.DB))
	num("sub", int64(c.Sub.Channels.Len()))
	num("psub", int64(c.Sub.Patterns.Len()))
	num("ssub", 0)
	num("multi", int64(multi))
	num("watch", int64(len(c.Watch.Keys)))
	num("qbuf", qbuf)
	num("qbuf-free", 0)
	num("argv-mem", 0)
	num("multi-mem", int64(multiMem))
	num("rbs", int64(c.Reply.Len()))
	num("rbp", int64(c.Reply.Len()))
	num("obl", 0)
	num("oll", 0)
	num("omem", int64(omem))
	num("tot-mem", qbuf+int64(omem+multiMem+c.Reply.Len()))
	field("events", events)
	field("cmd", cmd)
	field("user", "default")
	num("redir", -1)
	num("resp", int64(c.Reply.Proto))
	field("lib-name", c.LibName)
	field("lib-ver", c.LibVer)
	b.WriteByte('\n')
}

// clientFlags are CLIENT LIST's flags, in Redis' order: S replica, P subscribed,
// x in MULTI, b blocked, d a watched key changed, c closing after the
// reply; N if none.
func clientFlags(c *command.Client, blocked bool) string {
	var f []byte
	if c.Replica {
		f = append(f, 'S')
	}
	if c.Sub.Count() > 0 {
		f = append(f, 'P')
	}
	if c.Tx.Active {
		f = append(f, 'x')
	}
	if blocked {
		f = append(f, 'b')
	}
	if c.Watch.Dirty {
		f = append(f, 'd')
	}
	if c.CloseAfterReply {
		f = append(f, 'c')
	}
	if len(f) == 0 {
		return "N"
	}
	return string(f)
}

var clientHelpLines = []string{
	"CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
	"GETNAME",
	"    Return the name of the current connection.",
	"ID",
	"    Return the ID of the current connection.",
	"INFO",
	"    Return information about the current client connection.",
	"KILL <ip:port>",
	"    Kill connection made from <ip:port>.",
	"KILL <option> <value> [<option> <value> [...]]",
	"    Kill connections. Options are:",
	"    * ADDR (<ip:port>|<unixsocket>:0)",
	"      Kill connections made from the specified address",
	"    * LADDR (<ip:port>|<unixsocket>:0)",
	"      Kill connections made to specified local address",
	"    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
	"      Kill connections by type.",
	"    * USER <username>",
	"      Kill connections authenticated by <username>.",
	"    * SKIPME (YES|NO)",
	"      Skip killing current connection (default: yes).",
	"    * ID <client-id>",
	"      Kill connections by client id.",
	"    * MAXAGE <maxage>",
	"      Kill connections older than the specified age.",
	"LIST [options ...]",
	"    Return information about client connections. Options:",
	"    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
	"      Return clients of specified type.",
	"    * ID <client-id> [<client-id> ...]",
	"      Return clients of specified IDs only.",
	"SETINFO <option> <value>",
	"    Set client meta attr. Options are:",
	"    * LIB-NAME: the client lib name.",
	"    * LIB-VER: the client lib version.",
	"SETNAME <name>",
	"    Assign the name <name> to the current connection.",
	"HELP",
	"    Print this help.",
}

func clientHelp(c *command.Ctx, _ [][]byte) {
	c.Reply.ArrayHeader(len(clientHelpLines))
	for _, l := range clientHelpLines {
		c.Reply.SimpleString(l)
	}
}

// maxClientsLimit is the largest maxclients, as in Redis (an unsigned int).
const maxClientsLimit = math.MaxUint32
