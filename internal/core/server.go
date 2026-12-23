// Package core wires the network layer to the command table and runs the
// executor: the single goroutine that executes every command. All mutable
// server state belongs to the executor, so commands are atomic and need no
// locks, as in Redis.
package core

import (
	"errors"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
	"github.com/PHANQUOCTHANG/redis-golang/internal/network"
	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
)

// Config holds the server settings.
type Config struct {
	// ConfigFile is the redis.conf the configuration was read from, if any.
	ConfigFile string
	// LogLevel is the log level name (loglevel); cmd/redis-server builds
	// the logger from it.
	LogLevel string

	Bind string
	Port int
	// MaxBatch caps the pipelined commands one event may carry.
	MaxBatch int
	// OutputLimitNormal and OutputLimitPubSub are the output buffer
	// limits of normal clients and of clients subscribed to Pub/Sub
	// (client-output-buffer-limit). A subscriber that does not read its
	// messages is disconnected instead of making the server hold them.
	OutputLimitNormal network.OutputLimit
	OutputLimitPubSub network.OutputLimit
	// QueryBufferLimit bounds the commands kept for a client that cannot
	// run them yet: those sent while it is blocked, and those queued in
	// MULTI (client-query-buffer-limit). Past it the client is disconnected.
	QueryBufferLimit int64
	// OutputLimitReplica bounds the stream waiting for a slow replica.
	OutputLimitReplica network.OutputLimit
	// Databases is the number of numbered databases (SELECT 0..n-1).
	Databases int
	// Hz is how many times per second the cron runs (active expiration ...).
	Hz int
	// RequirePass is the password of the "default" user (requirepass);
	// empty: none. CONFIG SET may change it: connections already
	// authenticated stay so.
	RequirePass string
	// MaxClients is how many clients may be connected at once
	// (maxclients); more are refused with an error.
	MaxClients int
	// Timeout closes the clients idle for that many seconds (timeout);
	// 0: never.
	Timeout int

	// Replication.

	// ReplicaOf is the master to replicate, "host port" (replicaof);
	// empty: this server is a master. REPLICAOF changes it.
	ReplicaOf string
	// MasterAuth is the password sent to the master (masterauth).
	MasterAuth string
	// ReplBacklogSize is how much of the stream a master keeps for
	// replicas that reconnect (repl-backlog-size).
	ReplBacklogSize int64
	// ReplTimeout is after how many silent seconds a replication link is
	// dropped, on both sides (repl-timeout); the master sends a PING every
	// ReplPingPeriod seconds (repl-ping-replica-period).
	ReplTimeout    int
	ReplPingPeriod int

	// Persistence.

	// Dir is the working directory: the RDB file and the AOF directory
	// live there.
	Dir string
	// AppendOnly enables the AOF (appendonly yes).
	AppendOnly bool
	// AppendFilename is the AOF file name prefix (appendfilename).
	AppendFilename string
	// AppendDirname is the AOF directory inside Dir (appenddirname).
	AppendDirname string
	// AppendFsync is the appendfsync policy.
	AppendFsync aof.Fsync
	// AOFLoadTruncated: when the last AOF file ends in the middle of a
	// command, cut it and start (yes), or refuse to start (no).
	AOFLoadTruncated bool
	// DBFilename is the RDB file name inside Dir (dbfilename).
	DBFilename string
	// Save lists the automatic snapshot rules (save); empty: none.
	Save []SaveParam
	// StopWritesOnBgsaveError refuses writes while the last BGSAVE failed
	// and save rules are set (stop-writes-on-bgsave-error).
	StopWritesOnBgsaveError bool
	// AutoAOFRewritePercentage: rewrite when the AOF grew by this much
	// since the last rewrite (0 disables); AutoAOFRewriteMinSize: but not
	// below this size in bytes.
	AutoAOFRewritePercentage int
	AutoAOFRewriteMinSize    int64

	// SlowlogLogSlowerThan is the execution time in microseconds from
	// which a command enters the slowlog (negative: none, 0: all);
	// SlowlogMaxLen is how many entries it keeps.
	SlowlogLogSlowerThan int64
	SlowlogMaxLen        int

	// Memory.

	// MaxMemory is the limit of the dataset's estimated size in bytes
	// (maxmemory); 0: no limit. Over it, keys are evicted by the policy.
	MaxMemory int64
	// MaxMemorySamples is how many keys eviction samples per database to
	// pick one (maxmemory-samples): more is closer to true LRU, and slower.
	MaxMemorySamples int
	// MaxMemoryPolicy picks the keys to evict over maxmemory; with an LFU
	// policy, accesses update a frequency counter instead of the last
	// access time (OBJECT FREQ instead of OBJECT IDLETIME).
	MaxMemoryPolicy db.Policy
	// LFULogFactor and LFUDecayTime tune the LFU counter: how fast it
	// saturates, and how many minutes without access cost it one.
	LFULogFactor int
	LFUDecayTime int
	// GoMemoryLimit lets the server set the Go runtime's soft memory
	// limit from maxmemory (see applyGoMemoryLimit). The limit is global
	// to the process, so only a server that owns it sets this
	// (cmd/redis-server); tests run many servers in one process.
	GoMemoryLimit bool
}

// DefaultConfig: port 6380 so a real Redis can keep 6379; bound to loopback
// only, like Redis' protected mode. Persistence is off: the command line
// (cmd/redis-server) turns on Redis' defaults.
func DefaultConfig() Config {
	return Config{
		LogLevel: "notice",
		Bind:     "127.0.0.1",
		Port:     6380,
		MaxBatch: 1024,
		// Redis sets no limit for normal clients; this server keeps a hard
		// one until maxmemory exists, so one client cannot take all memory.
		OutputLimitNormal: network.OutputLimit{Class: "normal", Hard: 256 << 20},
		// Redis' default: pubsub 32mb 8mb 60.
		OutputLimitPubSub: network.OutputLimit{Class: "pubsub", Hard: 32 << 20, Soft: 8 << 20, SoftFor: 60 * time.Second},
		// Redis' default: slave 256mb 64mb 60.
		OutputLimitReplica: network.OutputLimit{Class: "slave", Hard: 256 << 20, Soft: 64 << 20, SoftFor: 60 * time.Second},

		QueryBufferLimit: 1 << 30, // Redis' default

		ReplBacklogSize: 1 << 20,
		ReplTimeout:     60,
		ReplPingPeriod:  10,

		Databases:        16,
		Hz:               10,
		MaxClients:       10000,
		Dir:              ".",
		AppendFilename:   "appendonly.aof",
		AppendDirname:    "appendonlydir",
		AppendFsync:      aof.FsyncEverySec,
		AOFLoadTruncated: true,
		DBFilename:       "dump.rdb",

		StopWritesOnBgsaveError:  true,
		AutoAOFRewritePercentage: 100,
		AutoAOFRewriteMinSize:    64 << 20,

		SlowlogLogSlowerThan: 10000,
		SlowlogMaxLen:        128,

		MaxMemorySamples: 5,
		MaxMemoryPolicy:  db.NoEviction,
		LFULogFactor:     db.DefaultLFULogFactor,
		LFUDecayTime:     db.DefaultLFUDecayTime,
	}
}

// Server is a running instance.
type Server struct {
	cfg      Config
	log      *slog.Logger
	registry *command.Registry
	keyspace *db.Keyspace
	ctx      command.Ctx // reused for every command: executor only
	feeds    []feeder    // destinations of propagated commands

	// Commands the dispatcher recognizes (transactions).
	multiCmd, execCmd, discardCmd *command.Command
	// propBatch collects the propagated commands of a transaction while
	// propBatching is set (see beginPropagationBatch).
	propBatch    []propOp
	propBatching bool
	// watched maps each watched key to the clients watching it.
	watched map[watchKey][]*command.Client
	pubsub  pubsub
	// blocking holds the clients parked by blocking commands (BLPOP ...).
	blocking blockingState
	// connOf finds the connection of a client, to hand it replies that
	// are not answers to its own commands (Pub/Sub messages).
	connOf map[*command.Client]*network.Conn

	ln      *network.Listener
	events  chan network.Event
	clients map[*network.Conn]*command.Client // executor only
	// pending lists the clients whose replies wait for beforeSleep.
	pending []pendingReply

	// Persistence, executor only.
	aof         *aof.AOF
	aofWriteErr error           // last AOF write error (everysec/no): writes are refused
	load        *loading        // non-nil while the dataset loads
	loadClient  *command.Client // the fake client replaying the AOF
	// testLoadStep, if set, runs before each loading step; returning true
	// skips the step (tests use it to hold the server in the loading state).
	testLoadStep func() (skip bool)

	// testAOFSync, if set before Start, replaces the fsync of the AOF.
	testAOFSync func(*os.File) error

	bg               *bgJob // background job in progress (BGSAVE, rewrite)
	bgDone           chan bgResult
	ps               persistState
	rewriteScheduled bool
	aofRewriteFailed bool // the last AOF rewrite failed (INFO)
	// testBGJob, if set, runs at the start of a background job's goroutine.
	testBGJob func()

	stats   serverStats
	slowlog slowlog
	repl    replState

	shutdownReq chan shutdownRequest
	// tasks runs functions on the executor for other goroutines (tests).
	tasks        chan func()
	shuttingDown bool // executor only: no command runs any more
	// closeRequested: SHUTDOWN succeeded; close after this iteration.
	closeRequested bool

	stop      chan struct{}
	execDone  chan struct{}
	serveDone chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	fatalErr  error // set by the executor before it asks for Close
}

type pendingReply struct {
	conn  *network.Conn
	c     *command.Client
	close bool // the peer is gone: close after the replies
}

// New returns a server that is not listening yet.
func New(cfg Config, log *slog.Logger) *Server {
	if log == nil {
		log = slog.Default()
	}
	s := &Server{
		cfg:         cfg,
		log:         log,
		registry:    command.Builtin(),
		keyspace:    db.NewKeyspace(cfg.Databases),
		events:      make(chan network.Event, 1024),
		clients:     make(map[*network.Conn]*command.Client),
		watched:     make(map[watchKey][]*command.Client),
		connOf:      make(map[*command.Client]*network.Conn),
		blocking:    newBlockingState(),
		loadClient:  command.NewClient(0),
		bgDone:      make(chan bgResult, 1),
		stats:       newServerStats(),
		shutdownReq: make(chan shutdownRequest),
		tasks:       make(chan func()),
		ps:          persistState{lastSave: time.Now().Unix(), lastBgsaveOK: true},
		stop:        make(chan struct{}),
		execDone:    make(chan struct{}),
		serveDone:   make(chan struct{}),
		done:        make(chan struct{}),
	}
	s.applyMemoryConfig()
	s.keyspace.SetHooks(db.Hooks{
		Expired:  s.keyExpired,
		Evicted:  s.keyEvicted,
		Modified: s.keyModified,
		Flushing: s.dbFlushing,
	})
	s.registerCommands()
	s.registerTransactionCommands()
	s.registerWatchCommands()
	s.registerPubSubCommands()
	s.registerConnectionCommands()
	s.registerConfigCommands()
	s.registerInfoCommand()
	s.registerSlowlogCommand()
	s.registerClientCommand()
	s.registerReplicationCommands()
	s.initReplication()
	s.ctx.Authenticate = s.authenticate
	return s
}

// Start opens the persistence files, listens and starts the executor. It
// returns once the port is open; the dataset may still be loading (clients
// get -LOADING meanwhile, see Loaded).
func (s *Server) Start() error {
	if err := s.openPersistence(); err != nil {
		return err
	}
	addr := net.JoinHostPort(s.cfg.Bind, strconv.Itoa(s.cfg.Port))
	ln, err := network.Listen(addr, s.events, network.Options{
		MaxBatch:    s.cfg.MaxBatch,
		OutputLimit: s.cfg.OutputLimitNormal,
		Logger:      s.log,
	})
	if err != nil {
		_ = s.closePersistence()
		return err
	}
	s.ln = ln
	go s.run()
	go func() {
		defer close(s.serveDone)
		if err := ln.Serve(); err != nil {
			s.log.Error("accept loop stopped", "err", err)
		}
	}()
	s.log.Info("ready to accept connections", "addr", ln.Addr().String())
	return nil
}

// Addr is the bound address; useful with port 0 in tests.
func (s *Server) Addr() net.Addr { return s.ln.Addr() }

// Done is closed once the server has stopped (Close, or a fatal error).
func (s *Server) Done() <-chan struct{} { return s.done }

// Err is the fatal error that stopped the server, if any. Valid after Done.
func (s *Server) Err() error { return s.fatalErr }

// Close disconnects every client, stops the executor and closes the AOF
// (flushed and fsynced). Replies not yet sent are dropped.
func (s *Server) Close() error { return s.close(0) }

// shutdownGrace is how long SHUTDOWN lets connections send the replies
// already queued (those of the commands before SHUTDOWN) before closing.
const shutdownGrace = time.Second

func (s *Server) close(grace time.Duration) error {
	if s.ln == nil {
		return errors.New("server not started")
	}
	var err error
	s.closeOnce.Do(func() {
		// Connections first: their reader goroutines may be waiting to hand
		// events to the executor, which is still running here.
		if grace > 0 {
			err = s.ln.Shutdown(grace)
		} else {
			err = s.ln.Close()
		}
		<-s.serveDone
		close(s.stop)
		<-s.execDone
		if perr := s.closePersistence(); err == nil {
			err = perr
		}
		close(s.done)
	})
	return err
}

// fatal stops the server from the executor: Redis exits in these cases
// (corrupt AOF, AOF write error with appendfsync always).
func (s *Server) fatal(err error) {
	if s.fatalErr != nil {
		return
	}
	s.fatalErr = err
	s.log.Error("fatal error, shutting down", "err", err)
	go func() { _ = s.Close() }()
}

// run is the executor loop. Each iteration handles what is ready (events,
// cron, a loading step), then beforeSleep writes the AOF and hands out the
// replies, as Redis' event loop does.
func (s *Server) run() {
	defer close(s.execDone)
	cron := time.NewTicker(time.Second / time.Duration(s.cfg.Hz))
	defer cron.Stop()
	for {
		if s.load != nil && s.fatalErr == nil {
			// Loading: serve clients between steps (they get -LOADING).
			select {
			case ev := <-s.events:
				s.handle(ev)
				s.drainEvents()
			case req := <-s.shutdownReq:
				req.reply <- s.prepareForShutdown(req.opts)
			case fn := <-s.tasks:
				fn()
			case ev := <-s.repl.events:
				s.handleLink(ev)
			case <-s.stop:
				return
			default:
				s.loadStep()
			}
			s.beforeSleep()
			s.closeIfShuttingDown()
			continue
		}
		select {
		case ev := <-s.events:
			s.handle(ev)
			s.drainEvents()
		case <-cron.C:
			s.serverCron()
		case r := <-s.bgDone:
			s.bgFinished(r)
		case ev := <-s.repl.events:
			s.handleLink(ev)
		case r := <-s.repl.syncDone:
			s.syncJobFinished(r)
		case req := <-s.shutdownReq:
			req.reply <- s.prepareForShutdown(req.opts)
		case fn := <-s.tasks:
			fn()
		case <-s.blocking.timer.C:
			s.blockTimeouts()
		case <-s.stop:
			return
		}
		s.beforeSleep()
		s.armBlockTimer()
		s.closeIfShuttingDown()
	}
}

// closeIfShuttingDown starts closing the server once SHUTDOWN succeeded,
// after beforeSleep handed out the replies of the commands before it.
func (s *Server) closeIfShuttingDown() {
	if s.closeRequested {
		s.closeRequested = false
		go func() { _ = s.close(shutdownGrace) }()
	}
}

// onExecutor runs fn on the executor and returns its result, so another
// goroutine can read executor state safely.
func onExecutor[T any](s *Server, fn func() T) T {
	done := make(chan T, 1)
	select {
	case s.tasks <- func() { done <- fn() }:
		return <-done
	case <-s.execDone:
		var zero T
		return zero
	}
}

// maxDrain bounds the events handled before replies go out, so a busy
// server still answers in bounded time.
const maxDrain = 128

// drainEvents handles the events already waiting, without blocking: all of
// them share the next beforeSleep, so one fsync covers every client's batch.
func (s *Server) drainEvents() {
	for range maxDrain {
		select {
		case ev := <-s.events:
			s.handle(ev)
		default:
			return
		}
	}
}

func (s *Server) handle(ev network.Event) {
	switch ev.Kind {
	case network.EventOpen:
		s.acceptClient(ev.Conn)

	case network.EventClose:
		c := s.clients[ev.Conn]
		delete(s.clients, ev.Conn)
		if c != nil {
			s.freeClient(c)
		}
		// The peer stopped sending; still deliver replies already queued
		// (e.g. "printf 'PING\r\n' | nc" half-closes before reading).
		if c == nil {
			ev.Conn.CloseAfterWrite()
			return
		}
		s.pending = append(s.pending, pendingReply{conn: ev.Conn, c: c, close: true})

	case network.EventCommands:
		if ev.Done != nil {
			defer close(ev.Done)
		}
		c := s.clients[ev.Conn]
		if c == nil || s.shuttingDown {
			return
		}
		s.runCommands(c, ev.Commands, ev.Err)
		if !c.ReplyPending {
			c.ReplyPending = true
			s.pending = append(s.pending, pendingReply{conn: ev.Conn, c: c})
		}
	}
}

// runCommands runs a client's commands in order. protoErr is a protocol
// error found after them: it is answered after their replies, then the
// connection closes. If a command blocks the client, the commands after
// it (and protoErr) wait until it is unblocked.
func (s *Server) runCommands(c *command.Client, cmds [][][]byte, protoErr error) {
	defer s.authChanged(c, c.Authenticated)
	for i, args := range cmds {
		if c.CloseAfterReply || s.shuttingDown {
			return
		}
		if b := s.blocking.clients[c]; b != nil {
			b.deferred = append(b.deferred, cmds[i:]...)
			b.deferredErr = protoErr
			for _, args := range cmds[i:] {
				b.deferredMem += commandMem(args)
			}
			s.checkQueryBuffer(c, b.deferredMem)
			return
		}
		s.call(c, args)
		s.handleReadyKeys()
	}
	if protoErr == nil || c.CloseAfterReply {
		return
	}
	if b := s.blocking.clients[c]; b != nil {
		b.deferredErr = protoErr
		return
	}
	c.Reply.Error("ERR " + protoErr.Error())
	c.CloseAfterReply = true
}

// beforeSleep runs at the end of every loop iteration, like Redis'
// beforeSleep: first the AOF gets the commands of the iteration (written,
// and fsynced with appendfsync always), then the replies are handed to the
// connections. So no client ever sees the reply of a write that is not in
// the AOF yet. Replicas get the commands after the AOF, too.
func (s *Server) beforeSleep() {
	s.serveWaiters()
	if !s.flushAOF() {
		// The commands are not durable: their replies must never be sent.
		for i, p := range s.pending {
			p.conn.Close()
			s.pending[i] = pendingReply{}
		}
		s.pending = s.pending[:0]
		return
	}
	s.flushReplication()
	for i, p := range s.pending {
		s.flush(p.conn, p.c)
		if p.close {
			p.conn.CloseAfterWrite()
		}
		s.pending[i] = pendingReply{}
	}
	s.pending = s.pending[:0]
}

// replyLater puts c in the list of replies handed out at the end of the
// loop iteration, for output that is not the reply to one of its own
// commands (a Pub/Sub message).
func (s *Server) replyLater(c *command.Client) {
	if c.ReplyPending {
		return
	}
	conn := s.connOf[c]
	if conn == nil {
		return
	}
	c.ReplyPending = true
	s.pending = append(s.pending, pendingReply{conn: conn, c: c})
}

// replyBufKeep: a reply buffer that grew past this is released after use.
const replyBufKeep = 64 << 10

// flush hands the client's replies to its connection's writer in one
// piece, so a pipeline costs one socket write.
func (s *Server) flush(conn *network.Conn, c *command.Client) {
	c.ReplyPending = false
	if !c.Replica { // a replication link carries only the stream
		conn.Write(c.Reply.Bytes())
	}
	c.Reply.Reset(replyBufKeep)
	if c.CloseAfterReply {
		conn.CloseAfterWrite()
	}
}
