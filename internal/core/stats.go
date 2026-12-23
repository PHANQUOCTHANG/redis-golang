package core

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

// serverStats are the counters INFO reports, executor only.
type serverStats struct {
	start       time.Time
	runID       string // random, new at every start, as in Redis
	connections int64  // total_connections_received
	commands    int64  // total_commands_processed
	rejected    int64  // rejected_connections (maxclients)
	queryLimit  int64  // client_query_buffer_limit_disconnections
	peakMemory  int64  // used_memory_peak
	// Resynchronizations served to replicas (sync_full ...).
	syncFull, syncPartialOK, syncPartialErr int64

	// instantaneous_ops_per_sec: commands per second over the last
	// opsSamples cron periods, as Redis' trackInstantaneousMetric.
	opsSamples [opsSampleCount]float64
	opsIdx     int
	lastSample time.Time
	lastCmds   int64
}

const opsSampleCount = 16

func newServerStats() serverStats {
	var id [20]byte
	_, _ = rand.Read(id[:])
	now := time.Now()
	return serverStats{start: now, runID: hex.EncodeToString(id[:]), lastSample: now}
}

// sampleOps records the command rate since the previous sample (cron).
func (st *serverStats) sampleOps(now time.Time) {
	elapsed := now.Sub(st.lastSample).Seconds()
	if elapsed <= 0 {
		return
	}
	st.opsSamples[st.opsIdx] = float64(st.commands-st.lastCmds) / elapsed
	st.opsIdx = (st.opsIdx + 1) % opsSampleCount
	st.lastSample, st.lastCmds = now, st.commands
}

// opsPerSec is the average rate over the samples.
func (st *serverStats) opsPerSec() int64 {
	var sum float64
	for _, v := range st.opsSamples {
		sum += v
	}
	return int64(sum / opsSampleCount)
}

// resetStats is CONFIG RESETSTAT: counters go back to zero; what describes
// the current state (connected clients, memory) does not change.
func (s *Server) resetStats() {
	st := &s.stats
	st.connections, st.commands, st.rejected, st.queryLimit = 0, 0, 0, 0
	st.syncFull, st.syncPartialOK, st.syncPartialErr = 0, 0, 0
	st.peakMemory = s.keyspace.UsedMemory()
	st.opsSamples = [opsSampleCount]float64{}
	st.lastCmds = 0
	ks := &s.keyspace.Stats
	ks.KeyspaceHits, ks.KeyspaceMisses, ks.ExpiredKeys, ks.EvictedKeys = 0, 0, 0, 0
}

// trackPeakMemory updates used_memory_peak.
func (s *Server) trackPeakMemory() int64 {
	used := s.keyspace.UsedMemory()
	if used > s.stats.peakMemory {
		s.stats.peakMemory = used
	}
	return used
}
