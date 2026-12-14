// Command redis-server runs the Redis-compatible server.
//
//	redis-server --port 6380 --bind 127.0.0.1
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
)

func main() {
	cfg := core.DefaultConfig()
	flag.StringVar(&cfg.Bind, "bind", cfg.Bind, "interface to listen on (0.0.0.0 for all)")
	flag.IntVar(&cfg.Port, "port", cfg.Port, "TCP port")
	logLevel := flag.String("loglevel", "info", "debug, info, warn or error")
	flag.Parse()

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		fmt.Fprintln(os.Stderr, "invalid --loglevel:", *logLevel)
		os.Exit(2)
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	srv := core.New(cfg, log)
	if err := srv.Start(); err != nil {
		log.Error("cannot start server", "err", err)
		os.Exit(1)
	}

	// Windows only delivers os.Interrupt; SIGTERM matters in containers.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	s := <-sig
	log.Info("shutting down", "signal", s.String())
	if err := srv.Close(); err != nil {
		log.Error("shutdown", "err", err)
	}
}
