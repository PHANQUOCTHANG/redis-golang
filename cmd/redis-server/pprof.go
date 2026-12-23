package main

import (
	"log/slog"
	"net/http"
	_ "net/http/pprof" // registers its handlers on http.DefaultServeMux
	"os"
)

// pprofEnv names the environment variable that turns on the profiling
// endpoint: the address to listen on, e.g. "127.0.0.1:6060". It is not a
// redis.conf directive on purpose: Redis has none, and profiles expose the
// internals of the process, so nobody should enable it by copying a config.
const pprofEnv = "REDIS_GO_PPROF"

// startPprof serves net/http/pprof if pprofEnv is set.
func startPprof(log *slog.Logger) {
	addr := os.Getenv(pprofEnv)
	if addr == "" {
		return
	}
	log.Warn("profiling endpoint enabled, do not expose it", "addr", addr)
	go func() {
		if err := http.ListenAndServe(addr, nil); err != nil {
			log.Error("profiling endpoint stopped", "err", err)
		}
	}()
}
