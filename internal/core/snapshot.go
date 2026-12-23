package core

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/rdb"
)

// RDB snapshots: SAVE, BGSAVE, save points, loading at startup.
//
// A background job (BGSAVE, and BGREWRITEAOF) is what Redis runs in a
// forked child. Here the executor takes a snapshot (db.Keyspace.Snapshot,
// a copy: the only time clients wait) and a goroutine encodes and writes
// it. The goroutine never touches the live dataset; it reports to the
// executor through bgDone. One job runs at a time, like one child in Redis.

// SaveParam is one "save <seconds> <changes>" rule: snapshot when at least
// Changes writes happened and Seconds passed since the last save.
type SaveParam struct {
	Seconds int64
	Changes int64
}

// ParseSaveParams parses the save setting, e.g. "3600 1 300 100 60 10000";
// "" means no automatic snapshots.
func ParseSaveParams(s string) ([]SaveParam, error) {
	f := strings.Fields(s)
	if len(f)%2 != 0 {
		return nil, errors.New("save needs pairs of <seconds> <changes>")
	}
	var out []SaveParam
	for i := 0; i < len(f); i += 2 {
		sec, err1 := strconv.ParseInt(f[i], 10, 64)
		ch, err2 := strconv.ParseInt(f[i+1], 10, 64)
		if err1 != nil || err2 != nil || sec <= 0 || ch < 0 {
			return nil, fmt.Errorf("invalid save rule %q %q", f[i], f[i+1])
		}
		out = append(out, SaveParam{sec, ch})
	}
	return out, nil
}

type bgKind int

const (
	bgRDB bgKind = iota + 1
	bgRewrite
)

// bgJob is the background job in progress.
type bgJob struct {
	kind   bgKind
	cancel chan struct{}
	start  time.Time
	dirty  int64 // Keyspace.Dirty when the snapshot was taken
	// tmp is the file the job writes; removed if the job fails.
	tmp string
	// rewrite is where an AOF rewrite started (bgRewrite only).
	rewrite aof.RewriteStart
}

// bgResult is what a job's goroutine reports to the executor.
type bgResult struct {
	err  error
	size int64
}

// persistState is the bookkeeping of snapshots, executor only.
type persistState struct {
	lastSave        int64 // unix seconds of the last successful save
	dirtyAtLastSave int64
	lastBgsaveOK    bool
	lastBgsaveTry   time.Time
	lastPause       time.Duration // snapshot copy time of the last job
	bgsaveScheduled bool
}

// bgsaveRetryDelay: after a failed BGSAVE, save points wait this long
// before trying again (CONFIG_BGSAVE_RETRY_DELAY).
const bgsaveRetryDelay = 5 * time.Second

func (s *Server) rdbPath() string { return filepath.Join(s.cfg.Dir, s.cfg.DBFilename) }

// snapshot copies the dataset and records how long clients waited.
func (s *Server) snapshot() *db.Snapshot {
	start := time.Now()
	snap := s.keyspace.Snapshot(start.UnixMilli())
	s.ps.lastPause = time.Since(start)
	return snap
}

// saveSync is SAVE: snapshot and write in the executor; clients wait.
func (s *Server) saveSync() error {
	if s.bg != nil && s.bg.kind == bgRDB {
		return errors.New("Background save already in progress")
	}
	dirty := s.keyspace.Dirty
	start := time.Now()
	size, err := rdb.SaveFile(s.rdbPath(), s.snapshot(), nil)
	if err != nil {
		s.log.Error("error saving the snapshot", "err", err)
		return err
	}
	s.ps.lastSave = time.Now().Unix()
	s.ps.dirtyAtLastSave = dirty
	s.ps.lastBgsaveOK = true
	s.log.Info("DB saved on disk", "bytes", size, "ms", time.Since(start).Milliseconds())
	return nil
}

// startBGSave starts a BGSAVE; the caller checked that no job runs.
func (s *Server) startBGSave() {
	snap := s.snapshot()
	job := &bgJob{kind: bgRDB, cancel: make(chan struct{}), start: time.Now(), dirty: s.keyspace.Dirty}
	s.bg = job
	s.ps.lastBgsaveTry = job.start
	s.log.Info("background saving started", "keys", snap.Keys, "snapshot_pause_ms",
		fmt.Sprintf("%.3f", s.ps.lastPause.Seconds()*1000))
	path := s.rdbPath()
	go func() {
		if s.testBGJob != nil {
			s.testBGJob()
		}
		size, err := rdb.SaveFile(path, snap, job.cancel)
		s.bgDone <- bgResult{err: err, size: size}
	}()
}

// bgFinished runs on the executor when the job's goroutine is done.
func (s *Server) bgFinished(r bgResult) {
	job := s.bg
	s.bg = nil
	switch job.kind {
	case bgRDB:
		if r.err != nil {
			s.ps.lastBgsaveOK = false
			s.log.Error("background saving error", "err", r.err)
			break
		}
		s.ps.lastSave = time.Now().Unix()
		s.ps.dirtyAtLastSave = job.dirty
		s.ps.lastBgsaveOK = true
		s.log.Info("background saving terminated with success", "bytes", r.size,
			"ms", time.Since(job.start).Milliseconds())
	case bgRewrite:
		s.rewriteFinished(job, r)
	}
	s.startScheduledJobs()
}

// startScheduledJobs runs a job that was asked for while another one ran.
func (s *Server) startScheduledJobs() {
	if s.bg != nil {
		return
	}
	switch {
	case s.rewriteScheduled:
		s.rewriteScheduled = false
		_ = s.startRewrite() // logs its error
	case s.ps.bgsaveScheduled:
		s.ps.bgsaveScheduled = false
		s.startBGSave()
	}
}

// checkSavePoints is the cron rule: BGSAVE when a save rule is met.
func (s *Server) checkSavePoints(now time.Time) {
	if s.bg != nil || len(s.cfg.Save) == 0 {
		return
	}
	changes := s.keyspace.Dirty - s.ps.dirtyAtLastSave
	elapsed := now.Unix() - s.ps.lastSave
	if !s.ps.lastBgsaveOK && now.Sub(s.ps.lastBgsaveTry) < bgsaveRetryDelay {
		return
	}
	for _, p := range s.cfg.Save {
		if changes >= p.Changes && elapsed >= p.Seconds && changes > 0 {
			s.log.Info("save point reached, saving", "changes", changes, "seconds", p.Seconds)
			s.startBGSave()
			return
		}
	}
}

// stopBackgroundJob cancels the job in progress and waits for its
// goroutine; used by Close once the executor has stopped.
func (s *Server) stopBackgroundJob() {
	if s.bg == nil {
		return
	}
	close(s.bg.cancel)
	r := <-s.bgDone
	if r.err == nil {
		r.err = errors.New("canceled")
	}
	if s.bg.kind == bgRewrite {
		s.rewriteFinished(s.bg, r)
	}
	s.bg = nil
}

// rdbSource loads a snapshot file, key by key.
type rdbSource struct {
	path string
	// skipExpired: drop keys whose time has passed. True for a plain RDB
	// file, false for the base of an AOF, whose incr files may still use
	// those keys (as Redis' RDBFLAGS_AOF_PREAMBLE).
	skipExpired bool
	// temporary: delete the file once loaded (a master's snapshot).
	temporary bool
	f         *os.File
	dec       *rdb.Decoder
}

func (r *rdbSource) step(s *Server, deadline time.Time) (bool, error) {
	if r.dec == nil {
		f, err := os.Open(r.path)
		if err != nil {
			return false, err
		}
		dec, err := rdb.NewDecoder(f)
		if err != nil {
			_ = f.Close()
			return false, fmt.Errorf("%s: %w", r.path, err)
		}
		r.f, r.dec = f, dec
	}
	now := time.Now().UnixMilli()
	for i := 0; ; i++ {
		if i%64 == 63 && time.Now().After(deadline) {
			return false, nil
		}
		e, err := r.dec.Next()
		if errors.Is(err, io.EOF) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("%s: %w", r.path, err)
		}
		if e.DB >= s.keyspace.Count() {
			return false, fmt.Errorf("%s: key in database %d, only %d databases configured", r.path, e.DB, s.keyspace.Count())
		}
		s.load.keys++
		if r.skipExpired && e.Expire >= 0 && e.Expire < now {
			continue
		}
		s.keyspace.DB(e.DB).Restore(e.Key, db.ObjectFromSnapshot(e.Type, e.Str, e.Value), e.Expire, time.Now().UnixMilli())
	}
}

func (r *rdbSource) close() {
	if r.f != nil {
		_ = r.f.Close() // only read
		r.f, r.dec = nil, nil
	}
	if r.temporary {
		os.Remove(r.path)
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
