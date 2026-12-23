#!/bin/sh
# Crash test of the persistence layer (docs/ROADMAP.md F3.8): kill -9 the
# server at random moments while clients write, restart, and check that no
# acknowledged write was lost. Durability is only judged on Linux, so on
# any other system the test runs in a Linux container.
#
#   scripts/crash_test.sh                  # 100 rounds, appendfsync always
#   ITERATIONS=20 FSYNC=everysec scripts/crash_test.sh
set -eu

ITERATIONS=${ITERATIONS:-100}
FSYNC=${FSYNC:-always}

if [ "$(uname -s)" = "Linux" ]; then
	bin=$(mktemp -d)/redis-server
	go build -o "$bin" ./cmd/redis-server
	exec go run ./test/crash -server "$bin" -iterations "$ITERATIONS" -fsync "$FSYNC"
fi

# Windows (Git Bash) or macOS: same script inside golang on Linux. The
# module cache is kept in a named volume between runs.
src=$(pwd -W 2>/dev/null || pwd)
MSYS_NO_PATHCONV=1 exec docker run --rm \
	-v "$src":/src -w /src \
	-v redis-golang-gomod:/go/pkg/mod \
	-e ITERATIONS="$ITERATIONS" -e FSYNC="$FSYNC" \
	golang:1.27.5-alpine3.25 sh scripts/crash_test.sh
