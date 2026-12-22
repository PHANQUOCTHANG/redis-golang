package core

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
	"github.com/PHANQUOCTHANG/redis-golang/internal/propagate"
	"github.com/PHANQUOCTHANG/redis-golang/internal/replication"
	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

// Replication: one master, any number of replicas that copy its dataset.
//
// The master sends every replica the propagated stream, the same
// deterministic commands the AOF gets. A position in the stream is a
// replication ID (which history) and an offset (how many bytes of it). A
// replica that connects says where it is:
//
//   - the master still has the stream from there in its backlog: it sends
//     only that part (+CONTINUE, a partial resynchronization);
//   - otherwise it sends a snapshot of the dataset, then the stream from
//     the snapshot's offset (+FULLRESYNC).
//
// All of this state belongs to the executor. The replica's side of the
// network (repllink.go) runs in a goroutine that only talks to it through
// events. This file holds the shared state, the change of roles and the
// commands; replmaster.go is the master's side.

const (
	errReadOnly = "READONLY You can't write against a read only replica."
	errNoMulti  = "ERR Command not allowed inside a transaction"
)

// replState is the replication state, executor only (the channels aside).
type replState struct {
	// id and offset are the position in the replication history: as a
	// master, the end of what was produced; as a replica, the end of what
	// was applied. id2 is the history this server followed before it was
	// promoted, valid up to offset2 (exclusive): replicas of the same old
	// master can continue here without a full resynchronization.
	id, id2         string
	offset, offset2 int64
	// backlog is nil until the first replica attaches: a master without
	// replicas does not pay for the stream.
	backlog *replication.Backlog

	// As a master.
	out      propagate.Stream // commands of this loop iteration
	replicas map[*command.Client]*replica
	psyncs   []psyncRequest // answered at the end of the loop iteration
	job      *syncJob       // snapshot being written for replicas
	syncDone chan syncResult
	waiters  map[*command.Client]waiter // clients blocked in WAIT
	getAck   bool                       // ask the replicas for an ACK
	acked    bool                       // an ACK arrived: look at waiters
	lastPing time.Time
	lastTick time.Time

	// As a replica (host is empty on a master).
	host   string
	port   int
	link   *masterLink
	events chan linkEvent
	state  linkState
	// synced: the dataset is the one at (id, offset), so the position can
	// be offered to a master.
	synced    bool
	client    *command.Client // runs the master's commands
	retryAt   time.Time
	downSince time.Time
	lastIO    time.Time
	sendAck   bool // the master asked for an ACK
}

type linkState int

const (
	linkConnect    linkState = iota // waiting to (re)connect
	linkConnecting                  // connection and handshake in progress
	linkSync                        // receiving or loading the snapshot
	linkConnected                   // applying the stream
)

func (st linkState) String() string {
	return [...]string{"connect", "connecting", "sync", "connected"}[st]
}

const noReplID = "0000000000000000000000000000000000000000"

func newReplID() string {
	var b [20]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func newReplState() replState {
	c := command.NewClient(0)
	c.Authenticated = true
	return replState{
		id: newReplID(), id2: noReplID, offset2: -1,
		replicas: make(map[*command.Client]*replica),
		waiters:  make(map[*command.Client]waiter),
		syncDone: make(chan syncResult, 1),
		events:   make(chan linkEvent, 16),
		client:   c,
	}
}

func (s *Server) isReplica() bool { return s.repl.host != "" }

// initReplication applies the replicaof setting before anything runs. The
// link itself starts from the cron, once the local dataset is loaded.
func (s *Server) initReplication() {
	s.repl = newReplState()
	s.feeds = append(s.feeds, replFeeder{s})
	if s.cfg.ReplicaOf == "" {
		return
	}
	host, port, err := parseReplicaOf(s.cfg.ReplicaOf)
	if err != nil {
		s.log.Error("replicaof ignored", "value", s.cfg.ReplicaOf, "err", err)
		return
	}
	s.repl.host, s.repl.port = host, port
	s.repl.downSince = time.Now()
	s.keyspace.Replica = true
}

func (s *Server) registerReplicationCommands() {
	admin := command.FlagAdmin | command.FlagNoScript
	any := command.FlagLoading | command.FlagStale
	r := s.registry
	for _, name := range []string{"replicaof", "slaveof"} {
		r.Register(&command.Command{Name: name, Arity: 3,
			Flags: admin | command.FlagStale | command.FlagNoMulti, Handler: s.replicaofCommand})
	}
	r.Register(&command.Command{Name: "role", Arity: 1, Flags: command.FlagNoScript | any | command.FlagFast, Handler: s.roleCommand})
	r.Register(&command.Command{Name: "replconf", Arity: -1, Flags: admin | any, Handler: s.replconfCommand})
	r.Register(&command.Command{Name: "psync", Arity: -3, Flags: admin | command.FlagNoMulti, Handler: s.psyncCommand})
	r.Register(&command.Command{Name: "wait", Arity: 3, Flags: command.FlagBlocking, Handler: s.waitCommand})
}

// REPLICAOF host port | NO ONE
func (s *Server) replicaofCommand(c *command.Ctx, args [][]byte) {
	if equalFold(args[1], "no") && equalFold(args[2], "one") {
		if s.isReplica() {
			s.promote()
		}
		c.Reply.OK()
		return
	}
	port, ok := command.ParseInt(args[2])
	if !ok || port < 0 || port > 65535 {
		c.Reply.Error("ERR Invalid master port")
		return
	}
	host := string(args[1])
	if s.repl.host == host && s.repl.port == int(port) {
		c.Reply.SimpleString("OK Already connected to specified master")
		return
	}
	s.follow(host, int(port), c.Client)
	c.Reply.OK()
}

// follow makes this server a replica of host:port. The current dataset is
// kept, and served, until the new master sends another one.
func (s *Server) follow(host string, port int, caller *command.Client) {
	r := &s.repl
	if s.isReplica() {
		s.dropLink()
	} else {
		// The stream produced as a master becomes the history to continue:
		// if the new master was our replica, it may accept our position.
		s.drainStream()
		r.synced = r.backlog != nil
		r.client.Tx.Reset()
		r.client.DB = max(r.out.LastDB(), 0)
		s.disconnectReplicas()
		s.unblockAll(caller)
	}
	r.host, r.port = host, port
	r.state, r.retryAt, r.downSince = linkConnect, time.Time{}, time.Now()
	s.keyspace.Replica = true
	s.cfg.ReplicaOf = host + " " + strconv.Itoa(port)
	s.log.Info("replicating a master", "master", net.JoinHostPort(host, strconv.Itoa(port)))
	s.connectMaster(time.Now())
}

// promote makes a replica a master (REPLICAOF NO ONE). A new history
// starts; the old one stays valid up to here for the other replicas of the
// old master.
func (s *Server) promote() {
	r := &s.repl
	s.dropLink()
	if r.synced && !r.client.Tx.Active {
		r.id2, r.offset2 = r.id, r.offset+1
	} else {
		// Never synchronized, or stopped in the middle of a transaction,
		// which nobody could continue: the history ends here.
		r.id2, r.offset2, r.backlog = noReplID, -1, nil
	}
	r.id = newReplID()
	r.host, r.port = "", 0
	r.synced = false
	r.client.Tx.Reset()
	r.out.ResetDB()
	s.keyspace.Replica = false
	s.cfg.ReplicaOf = ""
	s.log.Info("master mode enabled", "replid", r.id, "offset", r.offset)
}

// unblockAll ends every blocked client but the caller: a replica cannot
// serve them, and their WAIT or BLPOP was about the old role.
func (s *Server) unblockAll(caller *command.Client) {
	for _, c := range s.clientsByID() {
		if c == caller || !s.isBlocked(c) {
			continue
		}
		s.unblock(c)
		c.Reply.Error("UNBLOCKED force unblock from blocking operation, instance state changed (master -> replica?)")
		c.CloseAfterReply = true
		s.replyLater(c)
	}
}

// resizeBacklog follows CONFIG SET repl-backlog-size, keeping what fits.
func (s *Server) resizeBacklog() {
	old := s.repl.backlog
	if old == nil {
		return
	}
	size := int(s.cfg.ReplBacklogSize)
	first := max(old.First(), old.Next()-int64(size))
	p, _ := old.Since(first)
	s.repl.backlog = replication.NewBacklog(size, first)
	s.repl.backlog.Write(p)
}

// replicationCron runs with the server cron; most of it once a second.
func (s *Server) replicationCron(now time.Time) {
	r := &s.repl
	if s.isReplica() {
		s.connectMaster(now)
		return
	}
	if now.Sub(r.lastTick) < time.Second {
		return
	}
	r.lastTick = now
	s.pingReplicas(now)
}

// stopReplication ends the goroutines of replication and deletes their
// files. Called once the executor has stopped.
func (s *Server) stopReplication() {
	r := &s.repl
	s.dropLink()
	if r.job != nil {
		r.job.stop()
		s.syncJobFinished(<-r.syncDone)
	}
}

// ROLE
func (s *Server) roleCommand(c *command.Ctx, _ [][]byte) {
	r := &s.repl
	w := &c.Reply
	if s.isReplica() {
		w.ArrayHeader(5)
		w.BulkString("slave")
		w.BulkString(r.host)
		w.Integer(int64(r.port))
		w.BulkString(r.state.String())
		offset := int64(-1)
		if r.state == linkConnected {
			offset = r.offset
		}
		w.Integer(offset)
		return
	}
	w.ArrayHeader(3)
	w.BulkString("master")
	w.Integer(r.offset)
	online := s.replicasByID(true)
	w.ArrayHeader(len(online))
	for _, rep := range online {
		w.ArrayHeader(3)
		w.BulkString(rep.ip())
		w.BulkString(strconv.Itoa(rep.port))
		w.BulkString(strconv.FormatInt(rep.ack, 10))
	}
}

// waiter is a client blocked in WAIT.
type waiter struct {
	replicas int64
	offset   int64
}

// WAIT numreplicas timeout: blocks until that many replicas acknowledged
// every write of this client, or the timeout; replies how many did.
func (s *Server) waitCommand(c *command.Ctx, args [][]byte) {
	if s.isReplica() {
		c.Reply.Error("ERR WAIT cannot be used with replica instances. Please also note that since Redis 4.0 " +
			"if a replica is configured to be writable (which is not the default) writes to replicas are just local " +
			"and are not propagated.")
		return
	}
	n, ok := command.ParseInt(args[1])
	if !ok {
		c.Reply.Error(command.ErrNotInteger)
		return
	}
	deadline, ok := command.ParseTimeoutMs(c, args[2])
	if !ok {
		return
	}
	offset := c.ReplOffset
	if got := s.ackedReplicas(offset); got >= n || c.DenyBlocking {
		c.Reply.Integer(got)
		return
	}
	c.Block = &command.BlockRequest{Deadline: deadline, TimeoutReply: func(w *resp.Writer) {
		w.Integer(s.ackedReplicas(offset))
	}}
	s.repl.waiters[c.Client] = waiter{replicas: n, offset: offset}
	// Replicas acknowledge once a second; ask them to do it now.
	s.repl.getAck = true
}

// serveWaiters answers the WAITs satisfied by the ACKs received in this
// loop iteration. It runs outside any command, since it resumes clients.
func (s *Server) serveWaiters() {
	if !s.repl.acked {
		return
	}
	s.repl.acked = false
	for c, w := range s.repl.waiters {
		got := s.ackedReplicas(w.offset)
		if got < w.replicas {
			continue
		}
		b := s.unblock(c)
		c.Reply.Integer(got)
		s.replyLater(c)
		s.resume(c, b)
	}
}

func (s *Server) infoReplication(b *infoBuilder) {
	r := &s.repl
	if s.isReplica() {
		b.field("role", "slave")
		b.field("master_host", r.host)
		b.field("master_port", r.port)
		status, lastIO := "down", int64(-1)
		if r.state == linkConnected {
			status, lastIO = "up", int64(time.Since(r.lastIO).Seconds())
		}
		b.field("master_link_status", status)
		b.field("master_last_io_seconds_ago", lastIO)
		b.field("master_sync_in_progress", boolInt(r.state == linkSync))
		b.field("slave_read_repl_offset", r.offset)
		b.field("slave_repl_offset", r.offset)
		if r.state != linkConnected {
			b.field("master_link_down_since_seconds", int64(time.Since(r.downSince).Seconds()))
		}
		b.field("slave_read_only", 1)
	} else {
		b.field("role", "master")
	}
	b.field("connected_slaves", len(r.replicas))
	for i, rep := range s.replicasByID(false) {
		b.field("slave"+strconv.Itoa(i), fmt.Sprintf("ip=%s,port=%d,state=%s,offset=%d,lag=%d",
			rep.ip(), rep.port, rep.state, max(rep.ack, 0), int64(time.Since(rep.lastAck).Seconds())))
	}
	b.field("master_replid", r.id)
	b.field("master_replid2", r.id2)
	b.field("master_repl_offset", r.offset)
	b.field("second_repl_offset", r.offset2)
	if bl := r.backlog; bl != nil {
		b.field("repl_backlog_active", 1)
		b.field("repl_backlog_size", bl.Size())
		b.field("repl_backlog_first_byte_offset", bl.First())
		b.field("repl_backlog_histlen", bl.Len())
	} else {
		b.field("repl_backlog_active", 0)
		b.field("repl_backlog_size", s.cfg.ReplBacklogSize)
		b.field("repl_backlog_first_byte_offset", 0)
		b.field("repl_backlog_histlen", 0)
	}
}

// parsePsyncReply reads "+FULLRESYNC <id> <offset>" or "+CONTINUE [id]".
func parsePsyncReply(line string) (full bool, id string, offset int64, err error) {
	f := strings.Fields(line)
	switch {
	case len(f) == 3 && f[0] == "+FULLRESYNC":
		offset, err = strconv.ParseInt(f[2], 10, 64)
		if err != nil || offset < 0 || len(f[1]) != len(noReplID) {
			return false, "", 0, fmt.Errorf("bad PSYNC reply %q", line)
		}
		return true, f[1], offset, nil
	case len(f) >= 1 && f[0] == "+CONTINUE":
		if len(f) > 1 {
			id = f[1]
		}
		return false, id, 0, nil
	}
	return false, "", 0, errors.New("PSYNC refused: " + line)
}
