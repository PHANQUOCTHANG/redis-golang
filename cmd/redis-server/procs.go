package main

import (
	"log/slog"
	"os"
	"runtime"
)

// maxProcs is how many OS threads run Go code at once, at most. One
// goroutine executes every command, so more threads do not run commands
// faster: they only share the socket I/O and the garbage collection. Past
// a few, the scheduler spends more time waking idle threads (futex calls)
// than they save. Measured in docs/BENCHMARK.md, phase 7.
const maxProcs = 4

// limitProcs applies maxProcs. It keeps a lower value (a small machine, a
// container's CPU limit) and never overrides the GOMAXPROCS variable.
func limitProcs(log *slog.Logger) {
	if os.Getenv("GOMAXPROCS") != "" || runtime.GOMAXPROCS(0) <= maxProcs {
		return
	}
	was := runtime.GOMAXPROCS(maxProcs)
	log.Info("limiting Go threads, set GOMAXPROCS to change it", "gomaxprocs", maxProcs, "cpus", was)
}
