package core

import "time"

// serverCron runs Hz times a second inside the executor, like Redis'
// serverCron. Since it runs on the executor goroutine, it may touch the
// keyspace, but every job must stay short: clients wait meanwhile.
func (s *Server) serverCron() {
	if s.shuttingDown {
		return
	}
	now := time.Now().UnixMilli()
	// Redis gives active expiration 25% of the cron period.
	budget := time.Second / time.Duration(s.cfg.Hz) / 4
	if !s.isReplica() { // the master sends the DELs
		s.keyspace.ActiveExpireCycle(now, budget)
	}
	// Redis' activerehashing: 1ms per cron for resizes in progress.
	s.keyspace.Rehash(time.Millisecond)
	// Eviction that ran out of time in a command goes on here, even if no
	// command comes.
	s.performEvictions()
	s.closeIdleClients(now)
	s.replicationCron(time.Now())
	s.stats.sampleOps(time.Now())
	s.trackPeakMemory()
	s.checkSavePoints(time.Now())
	s.checkAutoRewrite()
	s.startScheduledJobs()
}
