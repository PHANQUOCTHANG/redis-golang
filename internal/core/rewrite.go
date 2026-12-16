package core

// AOF rewrite: added with BGREWRITEAOF.

// createAOF starts a new, empty AOF.
func (s *Server) createAOF() error { return s.startAOF(nil) }

func (s *Server) startRewrite() {}

func (s *Server) rewriteFinished(*bgJob, bgResult) {}
