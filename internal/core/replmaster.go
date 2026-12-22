package core

import (
	"cmp"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
	"github.com/PHANQUOCTHANG/redis-golang/internal/network"
	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/rdb"
	"github.com/PHANQUOCTHANG/redis-golang/internal/propagate"
	"github.com/PHANQUOCTHANG/redis-golang/internal/replication"
)

// The master's side of replication.
//
// The stream of a loop iteration collects in replState.out and leaves in
// beforeSleep, after the AOF was written. PSYNC is answered there too, not
// when the command runs: no command is half way then, so the snapshot, the
// offset and what each replica was already sent agree by construction.

// replica is a connection that sent PSYNC.
type replica struct {
	c     *command.Client
	conn  *network.Conn
	port  int // listening port it announced (REPLCONF listening-port)
	state replicaState
	// ack is the last offset it acknowledged, -1 before the first; lastAck
	// is when it last gave a sign of life.
	ack     int64
	lastAck time.Time
}

type replicaState int

const (
	replicaWaiting  replicaState = iota // needs a snapshot, none started yet
	replicaPrepared                     // its snapshot is being written
	replicaSending                      // the snapshot is on its way
	replicaOnline                       // applies the stream
)

// String is the state's name in INFO.
func (st replicaState) String() string {
	return [...]string{"wait_bgsave", "wait_bgsave", "send_bulk", "online"}[st]
}

func (r *replica) ip() string {
	host, _, err := net.SplitHostPort(r.c.Addr)
	if err != nil {
		return r.c.Addr
	}
	return host
}

type psyncRequest struct {
	c      *command.Client
	id     string
	offset int64 // first byte wanted
}

// replFeeder is the replicas' end of the propagated stream.
type replFeeder struct{ s *Server }

func (f replFeeder) Feed(db int, argv [][]byte) {
	r := &f.s.repl
	// A replica does not produce a stream: what it propagates (to its own
	// AOF) is the master's.
	if r.backlog == nil || f.s.isReplica() {
		return
	}
	before := len(r.out.Buf)
	r.out.Feed(db, argv)
	r.offset += int64(len(r.out.Buf) - before)
}

// feedControl adds a command that belongs to no database (PING, GETACK).
func (s *Server) feedControl(argv ...string) {
	r := &s.repl
	before := len(r.out.Buf)
	r.out.Buf = propagate.AppendCommandStrings(r.out.Buf, argv...)
	r.offset += int64(len(r.out.Buf) - before)
}

// maxStreamBuf: a stream buffer that grew past this is released after use.
const maxStreamBuf = 1 << 20

// drainStream moves the pending stream to the backlog and the replicas.
func (s *Server) drainStream() {
	r := &s.repl
	if len(r.out.Buf) == 0 {
		return
	}
	r.backlog.Write(r.out.Buf)
	for _, rep := range r.replicas {
		if rep.state != replicaWaiting { // its snapshot will hold all this
			rep.conn.Write(r.out.Buf)
		}
	}
	if cap(r.out.Buf) > maxStreamBuf {
		r.out.Buf = nil
	}
	r.out.Buf = r.out.Buf[:0]
}

// flushReplication runs in beforeSleep, once the AOF has the commands.
func (s *Server) flushReplication() {
	r := &s.repl
	if s.isReplica() {
		s.reportOffset()
		return
	}
	if r.getAck {
		r.getAck = false
		if len(r.replicas) > 0 && r.backlog != nil {
			s.feedControl("REPLCONF", "GETACK", "*")
		}
	}
	s.drainStream()
	for _, p := range r.psyncs {
		s.answerPsync(p)
	}
	r.psyncs = r.psyncs[:0]
	s.startSyncJob()
}

// PSYNC replid offset
func (s *Server) psyncCommand(c *command.Ctx, args [][]byte) {
	if s.isReplica() {
		// Replicas of replicas are out of scope (docs/PLAN.md §1.2).
		c.Reply.Error("ERR this server is a replica: connect to its master instead")
		return
	}
	if c.Client.Replica {
		return
	}
	offset, ok := command.ParseInt(args[2])
	if !ok {
		c.Reply.Error(command.ErrNotInteger)
		return
	}
	s.repl.psyncs = append(s.repl.psyncs, psyncRequest{c: c.Client, id: string(args[1]), offset: offset})
}

func (s *Server) answerPsync(p psyncRequest) {
	r := &s.repl
	conn := s.connOf[p.c]
	if conn == nil || p.c.Replica {
		return // gone meanwhile
	}
	s.flush(conn, p.c) // replies to the commands before PSYNC
	p.c.Replica = true
	conn.SetOutputLimit(s.cfg.OutputLimitReplica)
	rep := &replica{c: p.c, conn: conn, port: p.c.ReplicaPort, ack: -1, lastAck: time.Now()}
	r.replicas[p.c] = rep

	if missed, ok := s.missedStream(p); ok {
		s.stats.syncPartialOK++
		rep.state, rep.ack = replicaOnline, p.offset-1
		conn.Write([]byte("+CONTINUE " + r.id + "\r\n"))
		conn.Write(missed)
		s.log.Info("partial resynchronization accepted", "replica", p.c.Addr, "bytes", len(missed), "offset", p.offset)
		return
	}
	if p.id != "?" {
		s.stats.syncPartialErr++
	}
	rep.state = replicaWaiting
	s.log.Info("full resynchronization needed", "replica", p.c.Addr)
}

// missedStream returns the stream from the position the replica asks for,
// if it is part of our history and still in the backlog.
func (s *Server) missedStream(p psyncRequest) ([]byte, bool) {
	r := &s.repl
	if r.backlog == nil {
		return nil, false
	}
	// The history before our promotion is shared only up to offset2: past
	// it, the old master went on without us.
	if !strings.EqualFold(p.id, r.id) && !(strings.EqualFold(p.id, r.id2) && p.offset <= r.offset2) {
		return nil, false
	}
	return r.backlog.Since(p.offset)
}

// syncJob writes one snapshot for the replicas in replicaPrepared. One runs
// at a time; replicas that arrive meanwhile share the next one.
type syncJob struct {
	path   string
	cancel chan struct{}
	once   sync.Once
	start  time.Time
}

func (j *syncJob) stop() { j.once.Do(func() { close(j.cancel) }) }

type syncResult struct {
	size int64
	err  error
}

var syncFileID atomic.Int64

func (s *Server) startSyncJob() {
	r := &s.repl
	if r.job != nil {
		return
	}
	var waiting []*replica
	for _, rep := range r.replicas {
		if rep.state == replicaWaiting {
			waiting = append(waiting, rep)
		}
	}
	if len(waiting) == 0 {
		return
	}
	if r.backlog == nil {
		r.backlog = replication.NewBacklog(int(s.cfg.ReplBacklogSize), r.offset+1)
	}
	// The replicas start with no database selected.
	r.out.ResetDB()
	snap := s.snapshot()
	for _, rep := range waiting {
		s.stats.syncFull++
		rep.state = replicaPrepared
		rep.conn.Write([]byte("+FULLRESYNC " + r.id + " " + strconv.FormatInt(r.offset, 10) + "\r\n"))
		rep.conn.Hold() // the commands from here on follow the snapshot
	}
	job := &syncJob{
		path:   filepath.Join(s.cfg.Dir, "temp-sync-"+strconv.Itoa(os.Getpid())+"-"+strconv.FormatInt(syncFileID.Add(1), 10)+".rdb"),
		cancel: make(chan struct{}),
		start:  time.Now(),
	}
	r.job = job
	s.log.Info("full resynchronization started", "replicas", len(waiting), "keys", snap.Keys, "offset", r.offset,
		"snapshot_pause_ms", s.ps.lastPause.Milliseconds())
	go func() {
		size, err := rdb.SaveFile(job.path, snap, job.cancel)
		r.syncDone <- syncResult{size: size, err: err}
	}()
}

// syncJobFinished hands the snapshot file to the connections' writers.
func (s *Server) syncJobFinished(res syncResult) {
	r := &s.repl
	job := r.job
	r.job = nil
	file := &sharedFile{path: job.path}
	file.refs.Store(1)
	defer file.release()
	for _, rep := range r.replicas {
		if rep.state != replicaPrepared {
			continue
		}
		var f *os.File
		err := res.err
		if err == nil {
			f, err = os.Open(job.path)
		}
		if err != nil {
			s.log.Error("full resynchronization failed", "replica", rep.c.Addr, "err", err)
			rep.conn.Close() // its EventClose frees it; it will try again
			continue
		}
		file.refs.Add(1)
		rep.state, rep.lastAck = replicaSending, time.Now()
		rep.conn.SendStream(&network.Stream{
			Header: []byte("$" + strconv.FormatInt(res.size, 10) + "\r\n"),
			Body:   &sharedFileReader{File: f, shared: file},
			Size:   res.size,
		})
	}
	if res.err == nil {
		s.log.Info("snapshot ready for the replicas", "bytes", res.size, "ms", time.Since(job.start).Milliseconds())
	}
}

// sharedFile is deleted when the last replica has read it.
type sharedFile struct {
	path string
	refs atomic.Int32
}

func (f *sharedFile) release() {
	if f.refs.Add(-1) == 0 {
		os.Remove(f.path)
	}
}

type sharedFileReader struct {
	*os.File
	shared *sharedFile
}

func (r *sharedFileReader) Close() error {
	err := r.File.Close()
	r.shared.release()
	return err
}

// REPLCONF option value ...: a replica describes itself before PSYNC, then
// acknowledges offsets. ACK gets no reply.
func (s *Server) replconfCommand(c *command.Ctx, args [][]byte) {
	if len(args)%2 == 0 {
		c.Reply.Error(command.ErrSyntax)
		return
	}
	for i := 1; i < len(args); i += 2 {
		val := args[i+1]
		switch strings.ToLower(string(args[i])) {
		case "listening-port":
			port, ok := command.ParseInt(val)
			if !ok || port < 0 || port > 65535 {
				c.Reply.Error(command.ErrNotInteger)
				return
			}
			c.ReplicaPort = int(port)
		case "capa", "ip-address":
		case "ack":
			s.replicaAck(c.Client, val)
			return
		case "getack":
			return // only meaningful in the stream
		default:
			c.Reply.Error("ERR Unrecognized REPLCONF option: " + string(args[i]))
			return
		}
	}
	c.Reply.OK()
}

func (s *Server) replicaAck(c *command.Client, val []byte) {
	rep := s.repl.replicas[c]
	offset, ok := command.ParseInt(val)
	if rep == nil || !ok {
		return
	}
	rep.lastAck = time.Now()
	if offset < 0 {
		return // alive, still receiving or loading the snapshot
	}
	if rep.state == replicaSending {
		rep.state = replicaOnline
		s.log.Info("synchronization with the replica succeeded", "replica", c.Addr)
	}
	if offset > rep.ack {
		rep.ack = offset
		s.repl.acked = true
	}
}

// ackedReplicas counts the replicas that have the stream up to offset.
func (s *Server) ackedReplicas(offset int64) int64 {
	var n int64
	for _, rep := range s.repl.replicas {
		if rep.state == replicaOnline && rep.ack >= offset {
			n++
		}
	}
	return n
}

// pingReplicas runs every second on a master: it keeps the links alive and
// drops the dead ones.
func (s *Server) pingReplicas(now time.Time) {
	r := &s.repl
	if len(r.replicas) == 0 {
		return
	}
	if now.Sub(r.lastPing) >= time.Duration(s.cfg.ReplPingPeriod)*time.Second && r.backlog != nil {
		r.lastPing = now
		s.feedControl("PING")
	}
	timeout := time.Duration(s.cfg.ReplTimeout) * time.Second
	for _, rep := range s.replicasByID(false) {
		switch rep.state {
		case replicaWaiting, replicaPrepared:
			// An empty line: the snapshot may take longer than the
			// replica's timeout.
			rep.conn.WriteThrough([]byte("\n"))
		default:
			if now.Sub(rep.lastAck) > timeout {
				s.log.Warn("disconnecting a replica that timed out", "replica", rep.c.Addr)
				s.killClient(rep.c)
			}
		}
	}
}

func (s *Server) disconnectReplicas() {
	for _, rep := range s.replicasByID(false) {
		s.killClient(rep.c)
	}
	if s.repl.job != nil {
		s.repl.job.stop()
	}
	for _, p := range s.repl.psyncs {
		s.killClient(p.c)
	}
	s.repl.psyncs = nil
}

func (s *Server) freeReplica(c *command.Client) {
	if s.repl.replicas[c] != nil {
		s.log.Info("connection with a replica lost", "replica", c.Addr)
		delete(s.repl.replicas, c)
	}
}

// replicasByID lists the replicas, oldest connection first.
func (s *Server) replicasByID(onlineOnly bool) []*replica {
	var list []*replica
	for _, rep := range s.repl.replicas {
		if !onlineOnly || rep.state == replicaOnline {
			list = append(list, rep)
		}
	}
	slices.SortFunc(list, func(a, b *replica) int { return cmp.Compare(a.c.ID, b.c.ID) })
	return list
}
