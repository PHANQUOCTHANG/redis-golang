package core

import (
	"errors"
	"fmt"
)

// Graceful shutdown: SHUTDOWN, SIGTERM, SIGINT.
//
// Order, as in Redis' prepareForShutdown:
//  1. stop executing commands: from here the executor runs no other
//     client's command, so nothing can change after the data is saved;
//  2. cancel the background job (its temporary file is removed);
//  3. write and fsync what the AOF still buffers;
//  4. save the RDB file if save rules are set (or SAVE was asked for),
//     unless NOSAVE. If this fails the shutdown is aborted and the server
//     keeps running, unless FORCE: stopping now would lose data;
//  5. close every connection and stop.

// ShutdownMode says whether to save the RDB file on the way out.
type ShutdownMode int

const (
	// ShutdownDefault saves if save rules are configured.
	ShutdownDefault ShutdownMode = iota
	// ShutdownSave always saves.
	ShutdownSave
	// ShutdownNoSave never saves (the AOF is still flushed).
	ShutdownNoSave
)

// ShutdownOptions are SHUTDOWN's arguments.
type ShutdownOptions struct {
	Mode ShutdownMode
	// Force stops even if saving fails.
	Force bool
}

type shutdownRequest struct {
	opts  ShutdownOptions
	reply chan error
}

// Shutdown asks the executor to save and stop, as SIGTERM does. On
// success the server is stopping (wait for Done); on failure it keeps
// running and the error says why.
func (s *Server) Shutdown(opts ShutdownOptions) error {
	req := shutdownRequest{opts: opts, reply: make(chan error, 1)}
	select {
	case s.shutdownReq <- req:
	case <-s.done:
		return nil
	}
	select {
	case err := <-req.reply:
		return err
	case <-s.done:
		return nil
	}
}

var errShutdown = errors.New("Errors trying to SHUTDOWN. Check logs.")

// prepareForShutdown runs on the executor. On success the server is
// marked as stopping and Close is started.
func (s *Server) prepareForShutdown(opts ShutdownOptions) error {
	s.log.Info("user requested shutdown", "mode", opts.Mode, "force", opts.Force)
	s.stopBackgroundJob()

	if s.aof != nil {
		if err := s.syncAOF(); err != nil {
			s.log.Error("error flushing the AOF on shutdown", "err", err)
			if !opts.Force {
				return errShutdown
			}
		}
	}

	save := opts.Mode == ShutdownSave || (opts.Mode == ShutdownDefault && len(s.cfg.Save) > 0)
	if s.load != nil {
		// The dataset is incomplete: saving it would destroy the file
		// being loaded.
		save = false
	}
	if save {
		s.log.Info("saving the final RDB snapshot before exiting")
		if err := s.saveSync(); err != nil {
			s.log.Error("error trying to save the DB, can't exit", "err", err)
			if !opts.Force {
				return errShutdown
			}
		}
	}

	s.shuttingDown = true
	s.closeRequested = true
	s.log.Info("ready to exit, bye bye")
	return nil
}

// syncAOF writes and fsyncs everything the AOF buffers.
func (s *Server) syncAOF() error {
	if err := s.aof.Flush(); err != nil {
		return err
	}
	return s.aof.Sync()
}

// parseShutdown parses SHUTDOWN [NOSAVE | SAVE] [NOW] [FORCE]. NOW is
// accepted for compatibility: there are no replicas to wait for yet.
func parseShutdown(args [][]byte) (ShutdownOptions, error) {
	var o ShutdownOptions
	for _, a := range args[1:] {
		switch {
		case equalFold(a, "nosave") && o.Mode != ShutdownSave:
			o.Mode = ShutdownNoSave
		case equalFold(a, "save") && o.Mode != ShutdownNoSave:
			o.Mode = ShutdownSave
		case equalFold(a, "now"):
		case equalFold(a, "force"):
			o.Force = true
		default:
			return o, fmt.Errorf("syntax error")
		}
	}
	return o, nil
}

func (m ShutdownMode) String() string {
	switch m {
	case ShutdownSave:
		return "save"
	case ShutdownNoSave:
		return "nosave"
	}
	return "default"
}
