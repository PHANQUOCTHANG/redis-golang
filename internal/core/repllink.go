package core

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/rdb"
	"github.com/PHANQUOCTHANG/redis-golang/internal/propagate"
	"github.com/PHANQUOCTHANG/redis-golang/internal/replication"
	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

// The replica's side of replication: a link to the master.
//
// The link's goroutine connects, does the handshake, receives the snapshot
// into a file and parses the stream. It never touches the dataset: it hands
// events to the executor, which loads the snapshot like any file at startup
// (clients get -LOADING) and runs the commands. When the link breaks, the
// executor starts a new one from the position it has reached.

// replRetryDelay is the pause between two attempts to reach the master.
const replRetryDelay = time.Second

// masterLink is one attempt to follow the master.
type masterLink struct {
	addr    string
	port    int // our listening port
	auth    string
	dir     string
	timeout time.Duration
	id      string // position offered to the master: PSYNC id offset
	offset  int64
	events  chan<- linkEvent

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	// loaded is closed by the executor once the snapshot is loaded.
	loaded chan struct{}
	// ackOffset is what the ACKs report; -1 until the stream is applied.
	ackOffset atomic.Int64
	ackNow    chan struct{}
}

type linkEventKind int

const (
	linkFull     linkEventKind = iota // the master will send a snapshot
	linkSnapshot                      // the snapshot is in a file
	linkContinue                      // partial resynchronization
	linkCommands                      // commands of the stream
	linkDown                          // the link ended
)

type linkEvent struct {
	link     *masterLink
	kind     linkEventKind
	commands [][][]byte
	sync     *syncPayload
	id       string
	err      error
}

// syncPayload is a snapshot received from the master.
type syncPayload struct {
	link   *masterLink
	path   string
	id     string
	offset int64
}

// connectMaster starts a link if none is up and the retry delay passed.
func (s *Server) connectMaster(now time.Time) {
	r := &s.repl
	if !s.isReplica() || r.link != nil || s.load != nil || now.Before(r.retryAt) {
		return
	}
	port := s.cfg.Port
	if a, ok := s.Addr().(*net.TCPAddr); ok {
		port = a.Port
	}
	ctx, cancel := context.WithCancel(context.Background())
	l := &masterLink{
		addr:    net.JoinHostPort(r.host, strconv.Itoa(r.port)),
		port:    port,
		auth:    s.cfg.MasterAuth,
		dir:     s.cfg.Dir,
		timeout: time.Duration(s.cfg.ReplTimeout) * time.Second,
		id:      "?",
		offset:  -1,
		events:  r.events,
		ctx:     ctx,
		cancel:  cancel,
		loaded:  make(chan struct{}),
		ackNow:  make(chan struct{}, 1),
	}
	l.ackOffset.Store(-1)
	if r.synced {
		l.id, l.offset = r.id, r.offset+1
	}
	r.link, r.state = l, linkConnecting
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		err := l.run()
		l.cancel()
		// Not l.send: the link is canceled, but the executor must know. It
		// gives up waiting only when dropLink drains the events.
		l.events <- linkEvent{link: l, kind: linkDown, err: err}
	}()
}

// dropLink ends the current link, if any, and forgets its events.
func (s *Server) dropLink() {
	l := s.repl.link
	if l == nil {
		return
	}
	s.repl.link = nil
	s.repl.state = linkConnect
	l.cancel()
	stopped := make(chan struct{})
	go func() { l.wg.Wait(); close(stopped) }()
	for {
		select {
		case ev := <-s.repl.events:
			ev.discard()
			continue
		case <-stopped:
		}
		break
	}
	for {
		select {
		case ev := <-s.repl.events:
			ev.discard()
		default:
			return
		}
	}
}

func (ev linkEvent) discard() {
	if ev.sync != nil {
		os.Remove(ev.sync.path)
	}
}

// send hands an event to the executor; false if the link was dropped.
func (l *masterLink) send(ev linkEvent) bool {
	ev.link = l
	select {
	case l.events <- ev:
		return true
	case <-l.ctx.Done():
		return false
	}
}

func (l *masterLink) run() error {
	d := net.Dialer{Timeout: l.timeout}
	conn, err := d.DialContext(l.ctx, "tcp", l.addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	// Dropping the link unblocks whatever read or write is in progress.
	stop := context.AfterFunc(l.ctx, func() { conn.Close() })
	defer stop()

	br := bufio.NewReaderSize(deadlineReader{conn, l.timeout}, 64<<10)
	if err := l.handshake(conn, br); err != nil {
		return err
	}
	// From here only the ACK goroutine writes.
	l.wg.Add(1)
	go l.ackLoop(conn)

	line, err := readReply(br, true)
	if err != nil {
		return err
	}
	full, id, offset, err := parsePsyncReply(line)
	if err != nil {
		return err
	}
	if full {
		if !l.send(linkEvent{kind: linkFull}) {
			return l.ctx.Err()
		}
		path, err := l.receiveSnapshot(br)
		if err != nil {
			return fmt.Errorf("receive the snapshot: %w", err)
		}
		if !l.send(linkEvent{kind: linkSnapshot, sync: &syncPayload{link: l, path: path, id: id, offset: offset}}) {
			os.Remove(path)
			return l.ctx.Err()
		}
		select {
		case <-l.loaded:
		case <-l.ctx.Done():
			return l.ctx.Err()
		}
	} else if !l.send(linkEvent{kind: linkContinue, id: id}) {
		return l.ctx.Err()
	}
	return l.readStream(br)
}

// handshake sends PING, AUTH, REPLCONF and PSYNC, one at a time.
func (l *masterLink) handshake(conn net.Conn, br *bufio.Reader) error {
	send := func(args ...string) error {
		conn.SetWriteDeadline(time.Now().Add(l.timeout))
		_, err := conn.Write(propagate.AppendCommandStrings(nil, args...))
		return err
	}
	ask := func(args ...string) (string, error) {
		if err := send(args...); err != nil {
			return "", err
		}
		return readReply(br, false)
	}
	reply, err := ask("PING")
	if err != nil {
		return err
	}
	// A master with a password answers PING with -NOAUTH: it is alive.
	if reply != "+PONG" && !strings.HasPrefix(reply, "-NOAUTH") {
		return errors.New("PING refused: " + reply)
	}
	steps := [][]string{
		{"REPLCONF", "listening-port", strconv.Itoa(l.port)},
		{"REPLCONF", "capa", "psync2"},
	}
	if l.auth != "" {
		steps = append([][]string{{"AUTH", l.auth}}, steps...)
	}
	for _, step := range steps {
		if reply, err = ask(step...); err != nil {
			return err
		}
		if reply != "+OK" {
			return errors.New(step[0] + " refused: " + reply)
		}
	}
	return send("PSYNC", l.id, strconv.FormatInt(l.offset, 10))
}

// readReply reads one line. While a snapshot is prepared the master sends
// empty lines to keep the link alive: skipEmpty ignores them.
func readReply(br *bufio.Reader, skipEmpty bool) (string, error) {
	for {
		line, err := br.ReadSlice('\n')
		if err != nil {
			return "", err
		}
		if s := strings.TrimRight(string(line), "\r\n"); s != "" || !skipEmpty {
			return s, nil
		}
	}
}

// receiveSnapshot reads "$<len>\r\n<bytes>" (no CRLF at the end) into a
// temporary file, so a large dataset never sits twice in memory.
func (l *masterLink) receiveSnapshot(br *bufio.Reader) (path string, err error) {
	line, err := readReply(br, true)
	if err != nil {
		return "", err
	}
	size, err := strconv.ParseInt(strings.TrimPrefix(line, "$"), 10, 64)
	if err != nil || line[0] != '$' || size < 0 {
		return "", fmt.Errorf("bad snapshot header %q", line)
	}
	f, err := os.CreateTemp(l.dir, "temp-repl-*.rdb")
	if err != nil {
		return "", err
	}
	defer func() {
		_ = f.Close() // read back at once, and never after a crash
		if err != nil {
			os.Remove(f.Name())
		}
	}()
	if _, err = io.CopyN(f, br, size); err != nil {
		return "", err
	}
	// Check the format before the executor drops the current dataset: a
	// real Redis sends a file this server cannot read.
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	if _, err = rdb.NewDecoder(f); err != nil {
		return "", err
	}
	return filepath.Clean(f.Name()), nil
}

// readStream forwards the stream's commands in batches.
func (l *masterLink) readStream(br *bufio.Reader) error {
	const maxBatch = 1024
	rd := resp.NewReader(br)
	for {
		var batch [][][]byte
		for len(batch) == 0 || (rd.Buffered() > 0 && len(batch) < maxBatch) {
			args, err := rd.ReadCommand()
			if err != nil {
				if len(batch) > 0 {
					l.send(linkEvent{kind: linkCommands, commands: batch})
				}
				return err
			}
			batch = append(batch, args)
		}
		if !l.send(linkEvent{kind: linkCommands, commands: batch}) {
			return l.ctx.Err()
		}
	}
}

// ackLoop tells the master every second, or when it asks, how far this
// replica is. -1 means alive but not applying the stream yet.
func (l *masterLink) ackLoop(conn net.Conn) {
	defer l.wg.Done()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-l.ackNow:
		case <-l.ctx.Done():
			return
		}
		ack := strconv.FormatInt(l.ackOffset.Load(), 10)
		conn.SetWriteDeadline(time.Now().Add(l.timeout))
		if _, err := conn.Write(propagate.AppendCommandStrings(nil, "REPLCONF", "ACK", ack)); err != nil {
			conn.Close() // the reader reports the end of the link
			return
		}
	}
}

// deadlineReader fails a read that gets nothing for timeout.
type deadlineReader struct {
	conn    net.Conn
	timeout time.Duration
}

func (r deadlineReader) Read(p []byte) (int, error) {
	r.conn.SetReadDeadline(time.Now().Add(r.timeout))
	return r.conn.Read(p)
}

// handleLink runs on the executor for every event of a link.
func (s *Server) handleLink(ev linkEvent) {
	r := &s.repl
	if ev.link != r.link {
		ev.discard()
		return
	}
	r.lastIO = time.Now()
	switch ev.kind {
	case linkFull:
		r.state = linkSync
		s.log.Info("full resynchronization from the master")
	case linkSnapshot:
		s.loadSnapshot(ev.sync)
	case linkContinue:
		if ev.id != "" && !strings.EqualFold(ev.id, r.id) {
			// The master was promoted: same data, new history from here.
			r.id2, r.offset2, r.id = r.id, r.offset+1, ev.id
		}
		if r.backlog == nil {
			r.backlog = replication.NewBacklog(int(s.cfg.ReplBacklogSize), r.offset+1)
		}
		r.state = linkConnected
		s.log.Info("partial resynchronization with the master", "offset", r.offset)
	case linkCommands:
		if err := s.applyStream(ev.commands); err != nil {
			// The datasets may differ from here: start again from a snapshot.
			s.log.Error("cannot apply the master's stream, resynchronizing", "err", err)
			r.synced = false
			s.dropLink()
			s.linkLost()
		}
	case linkDown:
		s.log.Warn("link with the master lost", "err", ev.err)
		r.link = nil
		s.linkLost()
	}
}

func (s *Server) linkLost() {
	r := &s.repl
	if r.state == linkConnected {
		r.downSince = time.Now()
	}
	r.state = linkConnect
	r.retryAt = time.Now().Add(replRetryDelay)
}

// loadSnapshot replaces the dataset by the master's. It loads in steps, as
// at startup: clients get -LOADING meanwhile.
func (s *Server) loadSnapshot(p *syncPayload) {
	r := &s.repl
	s.stopBackgroundJob() // it would write the old dataset
	r.synced = false
	r.client.Tx.Reset()
	r.client.DB = 0
	for c := range s.connOf {
		if len(c.Watch.Keys) > 0 {
			c.Watch.Dirty = true
		}
	}
	s.keyspace.FlushAll()
	s.beginLoading(&loading{
		// The master's clock decides expiration: keep every key.
		sources: []loadSource{&rdbSource{path: p.path, temporary: true}},
		start:   time.Now(),
		sync:    p,
	})
}

// syncLoaded finishes a full resynchronization.
func (s *Server) syncLoaded(p *syncPayload) {
	r := &s.repl
	r.id, r.offset = p.id, p.offset
	r.id2, r.offset2 = noReplID, -1
	r.backlog = replication.NewBacklog(int(s.cfg.ReplBacklogSize), r.offset+1)
	r.synced = true
	if !s.rebaseAOF() {
		return
	}
	if p.link != r.link {
		return
	}
	r.state = linkConnected
	close(p.link.loaded)
	s.log.Info("synchronized with the master", "offset", r.offset)
}

// syncLoadFailed: the snapshot was damaged. The dataset is half loaded, so
// it is dropped, and the link starts again.
func (s *Server) syncLoadFailed(p *syncPayload, err error) {
	s.log.Error("cannot load the master's snapshot", "err", err)
	s.keyspace.FlushAll()
	s.keyspace.Loading = false
	if !s.rebaseAOF() {
		return
	}
	if p.link == s.repl.link {
		s.dropLink()
		s.linkLost()
	}
}

// rebaseAOF makes the AOF describe the dataset that replaced the old one:
// a new base, installed like a rewrite's. Until the manifest is swapped the
// files on disk still hold the old dataset, complete.
func (s *Server) rebaseAOF() bool {
	if s.aof == nil {
		return true
	}
	start, err := s.aof.BeginRewrite()
	if err == nil {
		if _, err = rdb.SaveFile(filepath.Join(s.aofConfig().Dir, start.Base.Name), s.snapshot(), nil); err == nil {
			err = s.aof.CompleteRewrite(start)
		}
	}
	if err != nil {
		// Going on would append the new dataset's commands to the old one.
		s.fatal(fmt.Errorf("cannot rewrite the AOF after a resynchronization: %w", err))
		return false
	}
	return true
}

// applyStream runs commands of the master's stream and advances the offset.
func (s *Server) applyStream(cmds [][][]byte) error {
	r := &s.repl
	s.keyspace.Applying = true
	defer func() { s.keyspace.Applying = false }()
	var raw []byte
	for _, args := range cmds {
		switch {
		case equalFold(args[0], "ping"):
		case equalFold(args[0], "replconf"):
			r.sendAck = r.sendAck || (len(args) > 1 && equalFold(args[1], "getack"))
		default:
			if err := s.replayOn(r.client, args); err != nil {
				return err
			}
			// The command succeeded on the master: an error here means the
			// datasets differ.
			if b := r.client.Reply.Bytes(); len(b) > 0 && b[0] == '-' {
				err := fmt.Errorf("%s: %s", args[0], strings.TrimSpace(string(b)))
				r.client.Reply.Reset(replyBufKeep)
				return err
			}
			r.client.Reply.Reset(replyBufKeep)
		}
		// The stream is made of canonical commands, so encoding one again
		// gives the bytes the master counted.
		raw = propagate.AppendCommand(raw[:0], args)
		r.backlog.Write(raw)
		r.offset += int64(len(raw))
	}
	return nil
}

// reportOffset gives the ACK goroutine the offset, once the AOF has the
// commands up to it.
func (s *Server) reportOffset() {
	r := &s.repl
	if r.link == nil || r.state != linkConnected {
		return
	}
	r.link.ackOffset.Store(r.offset)
	if r.sendAck {
		r.sendAck = false
		select {
		case r.link.ackNow <- struct{}{}:
		default:
		}
	}
}
