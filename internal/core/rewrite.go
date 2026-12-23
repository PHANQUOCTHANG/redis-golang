package core

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/rdb"
)

// AOF rewrite (BGREWRITEAOF): see the steps in persistence/aof/rewrite.go.
// The new base is a snapshot in the RDB format, like Redis 7's
// aof-use-rdb-preamble: much smaller and faster to load than commands.

// createAOF starts the AOF when there is none yet: its base is a snapshot
// of the dataset just loaded (from the RDB file, or empty), so turning the
// AOF on never loses the data that was only in the RDB file.
func (s *Server) createAOF() error {
	snap := s.keyspace.Snapshot(time.Now().UnixMilli())
	a, err := aof.Create(s.aofConfig(), func(w io.Writer) error { return rdb.Encode(w, snap, nil) })
	if err != nil {
		return fmt.Errorf("create AOF: %w", err)
	}
	s.aof = a
	s.feeds = append(s.feeds, a)
	return nil
}

// startRewrite starts a rewrite; the caller checked that no job runs.
func (s *Server) startRewrite() error {
	job := &bgJob{kind: bgRewrite, cancel: make(chan struct{})}
	cfg := s.aofConfig()
	if s.aof != nil {
		start, err := s.aof.BeginRewrite()
		if err != nil {
			s.log.Error("cannot start the AOF rewrite", "err", err)
			return err
		}
		job.rewrite = start
	} else {
		base, err := aof.OfflineBase(cfg)
		if err != nil {
			s.log.Error("cannot start the AOF rewrite", "err", err)
			return err
		}
		job.rewrite = aof.RewriteStart{Base: base}
	}
	// Same executor turn as BeginRewrite: no command runs in between, so
	// the snapshot plus the new incr file is exactly the dataset.
	snap := s.snapshot()
	job.start = time.Now()
	job.tmp = filepath.Join(cfg.Dir, job.rewrite.Base.Name)
	s.bg = job
	s.log.Info("background AOF rewrite started", "keys", snap.Keys,
		"snapshot_pause_ms", fmt.Sprintf("%.3f", s.ps.lastPause.Seconds()*1000))
	go func() {
		if s.testBGJob != nil {
			s.testBGJob()
		}
		size, err := rdb.SaveFile(job.tmp, snap, job.cancel)
		s.bgDone <- bgResult{err: err, size: size}
	}()
	return nil
}

// rewriteFinished installs the new base, or cleans up after a failure.
func (s *Server) rewriteFinished(job *bgJob, r bgResult) {
	err := r.err
	if err == nil {
		if s.aof != nil {
			err = s.aof.CompleteRewrite(job.rewrite)
		} else {
			err = aof.InstallOfflineBase(s.aofConfig(), job.rewrite.Base)
		}
	}
	if err != nil {
		// The manifest still lists the old base and every incr file: the
		// AOF stays complete; only the new base is dropped.
		os.Remove(job.tmp)
		s.aofRewriteFailed = true
		s.log.Error("background AOF rewrite failed", "err", err)
		return
	}
	s.aofRewriteFailed = false
	s.log.Info("background AOF rewrite finished", "base_bytes", r.size,
		"ms", time.Since(job.start).Milliseconds())
}

// checkAutoRewrite is the cron rule (auto-aof-rewrite-percentage and
// auto-aof-rewrite-min-size): rewrite once the AOF grew by the percentage
// since the last rewrite and is at least the minimum size.
func (s *Server) checkAutoRewrite() {
	if s.aof == nil || s.bg != nil || s.cfg.AutoAOFRewritePercentage <= 0 {
		return
	}
	size, base := s.aof.Size(), max(s.aof.BaseSize(), 1)
	if size < s.cfg.AutoAOFRewriteMinSize {
		return
	}
	if growth := (size - base) * 100 / base; growth >= int64(s.cfg.AutoAOFRewritePercentage) {
		s.log.Info("starting automatic AOF rewrite", "growth_percent", growth, "size", size)
		_ = s.startRewrite() // logs its error
	}
}
