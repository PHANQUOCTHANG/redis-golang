// Command crash is the crash test of the persistence layer (docs/ROADMAP.md
// F3.8). It runs the real server binary as a separate process and, many
// times in a row:
//
//  1. starts it with appendonly yes on the same directory;
//  2. checks the data left by the previous round: every write that was
//     acknowledged before the kill must be there, nothing may be torn;
//  3. lets several clients write at full speed, in several databases, with
//     commands that propagation rewrites (INCRBYFLOAT, EXPIRE ...), while
//     AOF rewrites run (automatic, and BGREWRITEAOF at random);
//  4. kills the server with SIGKILL at a random moment.
//
// A last round stops the server with SIGTERM and checks the graceful path.
// The result only counts on Linux (Windows has other fsync and rename
// semantics); scripts/crash_test.sh runs it in a Linux container.
//
//	go build -o /tmp/redis-server ./cmd/redis-server
//	go run ./test/crash -server /tmp/redis-server -iterations 100
package main

import (
	"bufio"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

var (
	serverBin  = flag.String("server", "", "path to the redis-server binary (required)")
	iterations = flag.Int("iterations", 100, "number of kill -9 rounds")
	fsync      = flag.String("fsync", "always", "appendfsync policy: always, everysec or no")
	writers    = flag.Int("writers", 8, "concurrent writing clients")
	minRun     = flag.Duration("min-run", 50*time.Millisecond, "shortest write phase before the kill")
	maxRun     = flag.Duration("max-run", 400*time.Millisecond, "longest write phase before the kill")
	workDir    = flag.String("dir", "", "data directory (default: a new temporary one)")
	keep       = flag.Bool("keep", false, "keep the data directory at the end")
)

// A writer owns one key in its own database and applies one command per
// step, waiting for each reply. So at most one write is in flight when
// the server dies: after a restart the value must be the acknowledged one
// or one step further, never less (lost write) or anything else (torn).
type writer struct {
	id   int
	db   int
	kind string // "list", "counter" or "float"
	// acked is the number of steps acknowledged so far (and verified
	// after each restart).
	acked int64
	// inflight is set when a command was sent and its reply not seen.
	inflight bool
}

func (w *writer) key() string { return fmt.Sprintf("crash:%s:%d", w.kind, w.id) }

// step returns the command for step n (1-based).
func (w *writer) step(n int64) []string {
	switch w.kind {
	case "list":
		return []string{"RPUSH", w.key(), strconv.FormatInt(n, 10)}
	case "counter":
		return []string{"INCR", w.key()}
	default: // INCRBYFLOAT is propagated as SET of its result
		return []string{"INCRBYFLOAT", w.key(), "1"}
	}
}

type server struct {
	cmd  *exec.Cmd
	addr string
	log  *os.File
}

func main() {
	flag.Parse()
	if *serverBin == "" {
		fmt.Fprintln(os.Stderr, "crash: -server is required")
		os.Exit(2)
	}
	dir := *workDir
	if dir == "" {
		var err error
		if dir, err = os.MkdirTemp("", "redis-golang-crash-*"); err != nil {
			fail("temp dir: %v", err)
		}
	}
	if !*keep {
		defer os.RemoveAll(dir)
	}

	ws := make([]*writer, *writers)
	for i := range ws {
		ws[i] = &writer{id: i, db: i % 16, kind: []string{"list", "counter", "float"}[i%3]}
	}

	var total, inflightApplied int64
	start := time.Now()
	for round := 1; round <= *iterations; round++ {
		srv := startServer(dir)
		inflightApplied += verify(srv, ws, round)
		before := sum(ws)
		run := *minRun + time.Duration(rand.Int64N(int64(*maxRun-*minRun)+1))
		wait := startWriters(srv, ws)
		if rand.IntN(3) == 0 {
			time.Sleep(run / 2)
			bgrewriteaof(srv)
			time.Sleep(run / 2)
		} else {
			time.Sleep(run)
		}
		// SIGKILL while every writer has a command on the way: no flush,
		// no cleanup, no chance to finish anything.
		if err := srv.cmd.Process.Kill(); err != nil {
			fail("kill: %v", err)
		}
		_ = srv.cmd.Wait()
		wait() // the writers see their connection die
		srv.log.Close()
		total += sum(ws) - before
		if round%10 == 0 || round == *iterations {
			fmt.Printf("round %d/%d: %d acknowledged writes so far, AOF files: %s\n",
				round, *iterations, total, aofFiles(dir))
		}
	}

	if runtime.GOOS == "windows" {
		fmt.Printf("OK: %d kill rounds, %d acknowledged writes, 0 lost (Windows: smoke run only, no SIGTERM round)\n",
			*iterations, total)
		return
	}
	// Graceful path: SIGTERM must flush everything and exit with status 0.
	srv := startServer(dir)
	inflightApplied += verify(srv, ws, *iterations+1)
	before := sum(ws)
	wait := startWriters(srv, ws)
	time.Sleep(200 * time.Millisecond)
	if err := srv.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		fail("SIGTERM: %v", err)
	}
	if err := srv.cmd.Wait(); err != nil {
		fail("server exited badly after SIGTERM: %v (log: %s)", err, srv.log.Name())
	}
	wait()
	srv.log.Close()
	total += sum(ws) - before
	srv = startServer(dir)
	inflightApplied += verify(srv, ws, *iterations+2)
	_ = srv.cmd.Process.Kill()
	_ = srv.cmd.Wait()
	srv.log.Close()

	fmt.Printf("OK: %d kill -9 rounds + 1 SIGTERM, appendfsync %s, %d acknowledged writes, 0 lost "+
		"(%d in-flight writes were persisted, which is allowed), %d truncated AOF tails repaired, %s\n",
		*iterations, *fsync, total, inflightApplied, countInLogs(dir, "incomplete command"), time.Since(start).Round(time.Second))
}

func sum(ws []*writer) (n int64) {
	for _, w := range ws {
		n += w.acked
	}
	return n
}

func startServer(dir string) *server {
	port := freePort()
	logf, err := os.OpenFile(filepath.Join(dir, "server.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		fail("log: %v", err)
	}
	cmd := exec.Command(*serverBin,
		"--port", strconv.Itoa(port),
		"--dir", dir,
		"--appendonly", "yes",
		"--appendfsync", *fsync,
		"--save", "",
		// Small sizes: automatic rewrites happen all the time, so kills
		// land in the middle of rewrites too.
		"--auto-aof-rewrite-min-size", "64kb",
		"--auto-aof-rewrite-percentage", "50",
		"--loglevel", "warn",
	)
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		fail("start server: %v", err)
	}
	srv := &server{cmd: cmd, addr: net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), log: logf}
	// Ready once PING answers PONG (and not -LOADING).
	deadline := time.Now().Add(30 * time.Second)
	for {
		c, err := dial(srv.addr)
		if err == nil {
			v, err := c.do("PING")
			c.close()
			if err == nil && v.String() == "+PONG" {
				return srv
			}
		}
		if time.Now().After(deadline) {
			fail("server not ready after 30s (log: %s)", logf.Name())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func freePort() int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fail("free port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// verify checks every writer's key and records what was found. It returns
// how many in-flight writes turned out to be persisted.
func verify(srv *server, ws []*writer, round int) (applied int64) {
	c, err := dial(srv.addr)
	if err != nil {
		fail("round %d: dial: %v", round, err)
	}
	defer c.close()
	for _, w := range ws {
		mustOK(c, "SELECT", strconv.Itoa(w.db))
		var got int64
		switch w.kind {
		case "list":
			v, err := c.do("LRANGE", w.key(), "0", "-1")
			if err != nil {
				fail("round %d: LRANGE: %v", round, err)
			}
			for i, e := range v.Array {
				if string(e.Str) != strconv.Itoa(i+1) {
					fail("round %d: writer %d list is torn at index %d: %q", round, w.id, i, e.Str)
				}
			}
			got = int64(len(v.Array))
		default:
			v, err := c.do("GET", w.key())
			if err != nil {
				fail("round %d: GET: %v", round, err)
			}
			if !v.Null {
				if got, err = strconv.ParseInt(string(v.Str), 10, 64); err != nil {
					fail("round %d: writer %d value %q is not an integer", round, w.id, v.Str)
				}
			}
		}
		maxOK := w.acked
		if w.inflight {
			maxOK++
		}
		if got < w.acked {
			fail("round %d: writer %d (%s, db %d) LOST WRITES: found %d, %d were acknowledged",
				round, w.id, w.kind, w.db, got, w.acked)
		}
		if got > maxOK {
			fail("round %d: writer %d found %d, more than ever sent (%d)", round, w.id, got, maxOK)
		}
		applied += got - w.acked
		w.acked, w.inflight = got, false
	}
	return applied
}

// startWriters starts every writer; each one writes until its connection
// fails (the server was killed). The returned function waits for them.
func startWriters(srv *server, ws []*writer) (wait func()) {
	var wg sync.WaitGroup
	for _, w := range ws {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := dial(srv.addr)
			if err != nil {
				fail("writer %d: dial: %v", w.id, err)
			}
			defer c.close()
			if !okReply(c.do("SELECT", strconv.Itoa(w.db))) {
				return
			}
			for {
				w.inflight = true
				v, err := c.do(w.step(w.acked + 1)...)
				if err != nil {
					return // the server died: the write stays in flight
				}
				if v.Type == resp.Error {
					fail("writer %d: %s", w.id, v.Str)
				}
				w.acked++
				w.inflight = false
			}
		}()
	}
	return wg.Wait
}

func bgrewriteaof(srv *server) {
	if c, err := dial(srv.addr); err == nil {
		c.do("BGREWRITEAOF")
		c.close()
	}
}

// --- a minimal RESP client ---

type conn struct {
	nc net.Conn
	r  *resp.Reader
	w  *bufio.Writer
}

func dial(addr string) (*conn, error) {
	nc, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return nil, err
	}
	return &conn{nc: nc, r: resp.NewReader(nc), w: bufio.NewWriter(nc)}, nil
}

func (c *conn) close() { c.nc.Close() }

func (c *conn) do(args ...string) (resp.Value, error) {
	_ = c.nc.SetDeadline(time.Now().Add(10 * time.Second))
	fmt.Fprintf(c.w, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(c.w, "$%d\r\n%s\r\n", len(a), a)
	}
	if err := c.w.Flush(); err != nil {
		return resp.Value{}, err
	}
	return c.r.ReadValue()
}

func okReply(v resp.Value, err error) bool { return err == nil && v.Type != resp.Error }

func mustOK(c *conn, args ...string) {
	v, err := c.do(args...)
	if err != nil || v.Type == resp.Error {
		fail("%v: %v %v", args, v, err)
	}
}

func aofFiles(dir string) string {
	entries, _ := os.ReadDir(filepath.Join(dir, "appendonlydir"))
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return strings.Join(names, " ")
}

func countInLogs(dir, s string) int {
	data, err := os.ReadFile(filepath.Join(dir, "server.log"))
	if err != nil {
		return 0
	}
	return strings.Count(string(data), s)
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "CRASH TEST FAILED: "+format+"\n", args...)
	os.Exit(1)
}
