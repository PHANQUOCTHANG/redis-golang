package core

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
)

// Startup: with appendonly yes and an AOF on disk, the dataset is rebuilt
// from it (the AOF is more recent than any snapshot); otherwise from the
// RDB file if there is one. Loading runs inside
// the executor in steps of a few milliseconds; between steps the executor
// serves clients, which get -LOADING for every command not flagged as
// allowed while loading. So a large AOF never makes connections hang.

// loadStepBudget is how long one loading step may run before the executor
// looks at its clients again.
const loadStepBudget = 10 * time.Millisecond

// loading is the state of a dataset load in progress.
type loading struct {
	sources  []loadSource
	manifest *aof.Manifest // AOF to append to once loaded; nil if none
	start    time.Time
	commands int64
	keys     int64
	// sync is set when the snapshot comes from the master.
	sync *syncPayload
}

// loadSource is one file to load (an AOF incr file now; a snapshot later).
type loadSource interface {
	// step loads until deadline; done=true once the source is exhausted.
	step(s *Server, deadline time.Time) (done bool, err error)
	close()
}

func (s *Server) aofConfig() aof.Config {
	return aof.Config{
		Dir:    filepath.Join(s.cfg.Dir, s.cfg.AppendDirname),
		Prefix: s.cfg.AppendFilename,
		Fsync:  s.cfg.AppendFsync,
		Logger: s.log,

		SyncFile: s.testAOFSync,
	}
}

// openPersistence decides what to load and opens what can be opened
// before the listener starts, so configuration errors stop Start.
func (s *Server) openPersistence() error {
	l := &loading{start: time.Now()}
	if s.cfg.AppendOnly {
		m, ok, err := aof.ReadManifest(s.aofConfig())
		if err != nil {
			return err
		}
		if ok {
			l.manifest = m
			base, incrs := m.Paths(s.aofConfig().Dir)
			if base != "" {
				l.sources = append(l.sources, &rdbSource{path: base})
			}
			for i, p := range incrs {
				l.sources = append(l.sources, &aofSource{path: p, last: i == len(incrs)-1})
			}
		}
	}
	if l.manifest == nil && fileExists(s.rdbPath()) {
		l.sources = append(l.sources, &rdbSource{path: s.rdbPath(), skipExpired: true})
	}
	if len(l.sources) == 0 {
		// Nothing to load: start an empty AOF now, so its errors stop Start.
		if s.cfg.AppendOnly {
			return s.createAOF()
		}
		return nil
	}
	s.beginLoading(l)
	return nil
}

func (s *Server) beginLoading(l *loading) {
	s.load = l
	s.keyspace.Loading = true
	s.log.Info("loading the dataset", "files", len(l.sources))
}

// startAOF opens the AOF for appending and makes it a destination of the
// propagated stream.
func (s *Server) startAOF(m *aof.Manifest) error {
	a, err := aof.Open(s.aofConfig(), m)
	if err != nil {
		return fmt.Errorf("open AOF: %w", err)
	}
	s.aof = a
	s.feeds = append(s.feeds, a)
	return nil
}

// loadStep advances the load for loadStepBudget, then finishes it once the
// last source is done.
func (s *Server) loadStep() {
	if s.testLoadStep != nil && s.testLoadStep() {
		return
	}
	l := s.load
	deadline := time.Now().Add(loadStepBudget)
	for len(l.sources) > 0 && time.Now().Before(deadline) {
		done, err := l.sources[0].step(s, deadline)
		if err != nil {
			s.abortLoading(err)
			return
		}
		if !done {
			return
		}
		l.sources[0].close()
		l.sources = l.sources[1:]
	}
	if len(l.sources) == 0 {
		s.finishLoading()
	}
}

func (s *Server) abortLoading(err error) {
	for _, src := range s.load.sources {
		src.close()
	}
	sync := s.load.sync
	s.load = nil
	if sync != nil {
		s.syncLoadFailed(sync, err)
		return
	}
	s.fatal(err)
}

func (s *Server) finishLoading() {
	l := s.load
	s.load = nil
	s.keyspace.Loading = false
	// What was loaded is on disk already: no change since the last save.
	s.keyspace.Dirty = 0
	s.ps.dirtyAtLastSave = 0
	s.log.Info("dataset loaded", "keys", l.keys, "commands", l.commands,
		"seconds", fmt.Sprintf("%.3f", time.Since(l.start).Seconds()))
	if l.sync != nil {
		s.syncLoaded(l.sync)
		return
	}
	if !s.cfg.AppendOnly {
		return
	}
	var err error
	if l.manifest != nil {
		err = s.startAOF(l.manifest)
	} else {
		err = s.createAOF() // the data came from the RDB file
	}
	if err != nil {
		s.fatal(err)
	}
}

// aofSource replays one incr file through the fake client.
type aofSource struct {
	path string
	last bool // the last incr file: the only one that may be truncated
	rd   *aof.Reader
	// beforeMulti is the offset of the last MULTI read: an unfinished
	// transaction at the end of the file is cut from there.
	beforeMulti int64
}

func (a *aofSource) step(s *Server, deadline time.Time) (bool, error) {
	if a.rd == nil {
		rd, err := aof.OpenReader(a.path)
		if err != nil {
			return false, err
		}
		a.rd = rd
	}
	for i := 0; ; i++ {
		if i%64 == 63 && time.Now().After(deadline) {
			return false, nil
		}
		before := a.rd.ValidSize()
		args, err := a.rd.Next()
		switch {
		case err == nil:
		case errors.Is(err, io.EOF) && !s.loadClient.Tx.Active:
			return true, nil
		case errors.Is(err, io.EOF) || errors.Is(err, aof.ErrTruncated):
			return a.truncated(s)
		default:
			return false, err
		}
		if equalFold(args[0], "multi") {
			a.beforeMulti = before
		}
		if err := s.replay(args); err != nil {
			return false, fmt.Errorf("%s at offset %d: %w", filepath.Base(a.path), a.rd.ValidSize(), err)
		}
	}
}

// truncated handles a file that ends in the middle of a command, or in the
// middle of a transaction (MULTI without its EXEC). The server died while
// writing: what follows the last complete command, or the whole unfinished
// transaction, was never acknowledged (replies wait for the write). With
// aof-load-truncated yes, as in Redis, that tail is cut off and loading
// goes on; only the last file may end this way.
func (a *aofSource) truncated(s *Server) (bool, error) {
	what := "an incomplete command"
	size := a.rd.ValidSize()
	if s.loadClient.Tx.Active {
		what = "an incomplete MULTI/EXEC transaction"
		size = a.beforeMulti
		s.loadClient.Tx.Reset()
	}
	if !a.last || !s.cfg.AOFLoadTruncated {
		return false, fmt.Errorf("%s ends with %s (aof-load-truncated is no, or it is not the last file)", a.path, what)
	}
	a.close()
	if err := aof.Truncate(a.path, size); err != nil {
		return false, fmt.Errorf("truncate %s: %w", a.path, err)
	}
	s.log.Warn("AOF ends with "+what+": truncated, loading continues",
		"file", filepath.Base(a.path), "size", size)
	return true, nil
}

func (a *aofSource) close() {
	if a.rd != nil {
		_ = a.rd.Close() // only read
		a.rd = nil
	}
}

// replay executes one command read from the AOF through the fake client;
// nothing is propagated (the keyspace is loading).
func (s *Server) replay(args [][]byte) error {
	if err := s.replayOn(s.loadClient, args); err != nil {
		return err
	}
	s.loadClient.Reply.Reset(replyBufKeep)
	s.load.commands++
	return nil
}

// replayOn executes one command of a propagated stream (the AOF, or the
// master's stream) as client c. The caller drops the reply.
// A transaction (MULTI ... EXEC) is queued and run at EXEC, so an
// unfinished one at the end of the file changes nothing.
func (s *Server) replayOn(c *command.Client, args [][]byte) error {
	cmd, errMsg := s.registry.Resolve(args)
	if cmd == nil {
		return errors.New(errMsg)
	}
	switch {
	case cmd == s.multiCmd:
		if c.Tx.Active {
			return errors.New("nested MULTI")
		}
		c.Tx.Active = true
	case cmd == s.execCmd:
		if !c.Tx.Active {
			return errors.New("EXEC without MULTI")
		}
		s.runQueued(c)
	case c.Tx.Active:
		c.Tx.Queue = append(c.Tx.Queue, command.Queued{Cmd: cmd, Args: args})
	default:
		s.exec(c, cmd, args)
	}
	return nil
}

// flushAOF writes the commands of this loop iteration to the AOF. It
// reports false when the replies must not be sent: with appendfsync always
// a failed write or fsync is fatal, as in Redis, since the commands were
// not made durable.
func (s *Server) flushAOF() bool {
	if s.aof == nil || s.aof.Pending() == 0 {
		return true
	}
	err := s.aof.Flush()
	if err == nil {
		if s.aofWriteErr != nil {
			s.log.Info("AOF write error is gone, writes accepted again")
			s.aofWriteErr = nil
		}
		return true
	}
	if s.cfg.AppendFsync == aof.FsyncAlways {
		s.fatal(fmt.Errorf("can't recover from AOF write error when the AOF fsync policy is 'always': %w", err))
		return false
	}
	if s.aofWriteErr == nil {
		s.log.Error("error writing to the AOF, refusing writes until it works again", "err", err)
	}
	s.aofWriteErr = err
	return true
}

// closePersistence flushes and closes the AOF. Called once the executor
// has stopped.
func (s *Server) closePersistence() error {
	s.stopReplication()
	s.stopBackgroundJob()
	if s.load != nil {
		for _, src := range s.load.sources {
			src.close()
		}
		s.load = nil
	}
	if s.aof == nil {
		return nil
	}
	err := s.aof.Close()
	s.aof = nil
	return err
}

// writeRefused returns the error a command with these flags gets while
// the server cannot persist writes, "" otherwise.
func (s *Server) writeRefused(flags command.Flags) string {
	if flags&command.FlagWrite == 0 {
		return ""
	}
	if s.cfg.StopWritesOnBgsaveError && len(s.cfg.Save) > 0 && !s.ps.lastBgsaveOK {
		return "MISCONF Redis is configured to save RDB snapshots, but it's currently " +
			"unable to persist to disk. Commands that may modify the data set are disabled, " +
			"because this instance is configured to report errors during writes if RDB " +
			"snapshotting fails (stop-writes-on-bgsave-error option). Please check the " +
			"Redis logs for details about the RDB error."
	}
	if err := s.aofError(); err != nil {
		return "MISCONF Errors writing to the AOF file: " + err.Error()
	}
	return ""
}

// aofError is why the AOF cannot take writes now: the last write failed,
// or the last background fsync did (everysec). nil if it works.
func (s *Server) aofError() error {
	if s.aofWriteErr != nil || s.aof == nil {
		return s.aofWriteErr
	}
	return s.aof.SyncErr()
}
