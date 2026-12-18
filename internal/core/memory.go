package core

// applyMemoryConfig hands the memory settings to the keyspace, which
// tracks accesses according to the policy.
func (s *Server) applyMemoryConfig() {
	s.keyspace.LFU = s.cfg.MaxMemoryPolicy.LFU()
	s.keyspace.LFULogFactor = s.cfg.LFULogFactor
	s.keyspace.LFUDecayTime = s.cfg.LFUDecayTime
}
