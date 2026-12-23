// Command redis-server runs the Redis-compatible server. Like Redis, it
// takes an optional redis.conf, then "--name value" options that override
// it; every option is a redis.conf directive:
//
//	redis-server /etc/redis.conf --port 6380 --appendonly yes --save ""
package main

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
)

// defaultSave are Redis' snapshot rules when no save directive is given.
const defaultSave = "3600 1 300 100 60 10000"

const usage = `Usage: redis-server [/path/to/redis.conf] [--option value ...]

Every option is a redis.conf directive, e.g.:
  redis-server --port 6380 --bind 0.0.0.0
  redis-server /etc/redis.conf --maxmemory 100mb --maxmemory-policy allkeys-lru
  redis-server --appendonly yes --appendfsync always --save ""
`

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "-h", "--help":
			fmt.Print(usage)
			return
		case "-v", "--version":
			fmt.Println("redis-golang, Redis", command.RedisVersion, "compatible")
			return
		}
	}
	cfg := core.DefaultConfig()
	cfg.GoMemoryLimit = true // this process is the server
	cfg.Save, _ = core.ParseSaveParams(defaultSave)
	if err := core.LoadConfig(&cfg, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "*** FATAL CONFIG FILE ERROR ***")
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	level, _ := core.ParseLogLevel(cfg.LogLevel)
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.Level(level)}))
	if cfg.ConfigFile != "" {
		log.Info("configuration loaded", "file", cfg.ConfigFile)
	}

	limitProcs(log)
	startPprof(log)
	srv := core.New(cfg, log)
	if err := srv.Start(); err != nil {
		log.Error("cannot start server", "err", err)
		os.Exit(1)
	}

	// Windows only delivers os.Interrupt; SIGTERM matters in containers.
	// A signal shuts down like SHUTDOWN: flush the AOF, save if save rules
	// are set. If saving fails the server keeps running; a second signal
	// forces the exit.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	for signals := 0; ; {
		select {
		case sg := <-sig:
			signals++
			log.Info("received signal, scheduling shutdown", "signal", sg.String())
			if err := srv.Shutdown(core.ShutdownOptions{Force: signals > 1}); err != nil {
				log.Error("shutdown aborted, still running (send the signal again to force)", "err", err)
				continue
			}
			<-srv.Done()
		case <-srv.Done():
		}
		break
	}
	if err := srv.Err(); err != nil {
		os.Exit(1)
	}
}
