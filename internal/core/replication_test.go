package core

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
	"github.com/PHANQUOCTHANG/redis-golang/internal/network"
)

// replServer starts a server with its own directory (snapshots in transit
// are files).
func replServer(t testing.TB, mutate func(*Config)) *Server {
	t.Helper()
	dir := t.TempDir()
	return startServer(t, func(c *Config) {
		c.Dir = dir
		if mutate != nil {
			mutate(c)
		}
	})
}

func portOf(s *Server) string { return strconv.Itoa(s.Addr().(*net.TCPAddr).Port) }

func replicaOfServer(master *Server) func(*Config) {
	return func(c *Config) { c.ReplicaOf = "127.0.0.1 " + portOf(master) }
}

func replOffset(s *Server) int64 { return onExecutor(s, func() int64 { return s.repl.offset }) }

func linkUp(s *Server) bool {
	return onExecutor(s, func() bool { return s.repl.state == linkConnected })
}

func waitLink(t testing.TB, s *Server) {
	t.Helper()
	waitUntil(t, "the link with the master", func() bool { return linkUp(s) })
}

func waitUntil(t testing.TB, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func digestOf(s *Server) string {
	return onExecutor(s, func() string { return s.keyspace.Digest(0) })
}

// waitSame waits until the replica applied all of the master's stream,
// then requires identical datasets.
func waitSame(t testing.TB, master, rep *Server) {
	t.Helper()
	waitUntil(t, "the replica to catch up", func() bool { return linkUp(rep) && replOffset(rep) == replOffset(master) })
	if m, r := digestOf(master), digestOf(rep); m != r {
		t.Fatalf("datasets differ at offset %d:\nmaster %.600s\nreplica %.600s", replOffset(master), m, r)
	}
}

type syncCounts struct{ full, partial, failed int64 }

func syncs(s *Server) syncCounts {
	return onExecutor(s, func() syncCounts {
		return syncCounts{s.stats.syncFull, s.stats.syncPartialOK, s.stats.syncPartialErr}
	})
}

// tcpProxy forwards to a server and can cut the network.
type tcpProxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	down   bool
	conns  []net.Conn
}

func newProxy(t testing.TB, target *Server) *tcpProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &tcpProxy{ln: ln, target: target.Addr().String()}
	t.Cleanup(func() { ln.Close(); p.cut() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			if p.down {
				p.mu.Unlock()
				c.Close()
				continue
			}
			up, err := net.Dial("tcp", p.target)
			if err != nil {
				p.mu.Unlock()
				c.Close()
				continue
			}
			p.conns = append(p.conns, c, up)
			p.mu.Unlock()
			go func() { io.Copy(up, c); up.Close(); c.Close() }()
			go func() { io.Copy(c, up); up.Close(); c.Close() }()
		}
	}()
	return p
}

func (p *tcpProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	for _, c := range p.conns {
		c.Close()
	}
	p.conns = nil
}

func (p *tcpProxy) restore() {
	p.mu.Lock()
	p.down = false
	p.mu.Unlock()
}

func (p *tcpProxy) config(c *Config) {
	c.ReplicaOf = "127.0.0.1 " + strconv.Itoa(p.ln.Addr().(*net.TCPAddr).Port)
}

// mixedWrites runs writes of every kind, many of them not deterministic.
func mixedWrites(c *testConn, tag string, n int) {
	for i := range n {
		k := tag + strconv.Itoa(i%50)
		c.do("SELECT", strconv.Itoa(i%4))
		c.do("SET", "s"+k, strconv.Itoa(i), "EX", "1000")
		c.do("INCRBYFLOAT", "f"+k, "0.1")
		c.do("RPUSH", "l"+k, "a", "b", strconv.Itoa(i))
		c.do("LPOP", "l"+k)
		c.do("SADD", "set"+k, "x"+strconv.Itoa(i), "y"+strconv.Itoa(i))
		c.do("SPOP", "set"+k)
		c.do("HSET", "h"+k, "f"+strconv.Itoa(i%7), "v")
		c.do("ZADD", "z"+k, strconv.Itoa(i), "m"+strconv.Itoa(i%9))
		c.do("MULTI")
		c.do("INCR", "n"+k)
		c.do("SELECT", strconv.Itoa((i+1)%4))
		c.do("EXPIRE", "n"+k, "500")
		c.do("EXEC")
	}
}

func TestReplicaCopiesTheDatasetThenFollows(t *testing.T) {
	master := replServer(t, nil)
	c := dial(t, master)
	mixedWrites(c, "before", 100)

	rep := replServer(t, replicaOfServer(master))
	waitSame(t, master, rep)
	mixedWrites(c, "after", 100)
	c.do("SELECT", "2")
	c.do("FLUSHDB")
	c.do("SET", "last", "1")
	waitSame(t, master, rep)

	if got := syncs(master); got != (syncCounts{full: 1}) {
		t.Fatalf("syncs = %+v", got)
	}
	// The files in transit are gone, on both sides.
	for _, s := range []*Server{master, rep} {
		waitUntil(t, "temporary files to be deleted", func() bool {
			left, _ := filepath.Glob(filepath.Join(s.cfg.Dir, "temp-*"))
			return len(left) == 0
		})
	}
}

// Writes that run while the snapshot is taken, written, sent and loaded
// must reach the replica exactly once, for two replicas attaching at
// different moments.
func TestWritesDuringFullSync(t *testing.T) {
	master := replServer(t, nil)
	fill := dial(t, master)
	var pipe strings.Builder
	const keys = 20000
	for i := range keys {
		pipe.WriteString(encode("SET", "key:"+strconv.Itoa(i), strings.Repeat("v", 100)))
	}
	fill.send(pipe.String())
	for range keys {
		fill.read()
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 4 {
		c := dial(t, master)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				c.do("INCR", "counter")
				c.do("RPUSH", "list"+strconv.Itoa(w), strconv.Itoa(i))
				c.do("SPOP", "nothing")
			}
		}()
	}
	a := replServer(t, replicaOfServer(master))
	time.Sleep(20 * time.Millisecond)
	b := replServer(t, replicaOfServer(master))
	waitLink(t, a)
	waitLink(t, b)
	time.Sleep(100 * time.Millisecond)
	close(stop)
	wg.Wait()
	waitSame(t, master, a)
	waitSame(t, master, b)
}

func TestPartialResyncAfterACut(t *testing.T) {
	master := replServer(t, nil)
	proxy := newProxy(t, master)
	c := dial(t, master)
	c.do("SELECT", "3")
	c.do("SET", "a", "1")
	rep := replServer(t, proxy.config)
	waitSame(t, master, rep)

	proxy.cut()
	waitUntil(t, "the link to drop", func() bool { return !linkUp(rep) })
	// The missed part starts in the database selected before the cut: no
	// SELECT is repeated.
	c.do("SET", "b", "2")
	mixedWrites(c, "missed", 50)
	if got := dial(t, rep).do("DBSIZE"); got != ":0" { // db 0, still served
		t.Fatalf("DBSIZE = %s", got)
	}
	proxy.restore()
	waitSame(t, master, rep)
	if got := syncs(master); got != (syncCounts{full: 1, partial: 1}) {
		t.Fatalf("syncs = %+v, want one full and one partial", got)
	}
}

func TestFullResyncWhenTheBacklogIsTooShort(t *testing.T) {
	master := replServer(t, func(c *Config) { c.ReplBacklogSize = 1 << 10 })
	proxy := newProxy(t, master)
	c := dial(t, master)
	rep := replServer(t, proxy.config)
	waitSame(t, master, rep)
	proxy.cut()
	waitUntil(t, "the link to drop", func() bool { return !linkUp(rep) })
	mixedWrites(c, "missed", 50)
	proxy.restore()
	waitSame(t, master, rep)
	if got := syncs(master); got != (syncCounts{full: 2, failed: 1}) {
		t.Fatalf("syncs = %+v, want a second full one", got)
	}
}

func TestReplicaIsReadOnly(t *testing.T) {
	master := replServer(t, nil)
	m := dial(t, master)
	m.do("SET", "k", "v")
	rep := replServer(t, replicaOfServer(master))
	waitSame(t, master, rep)
	c := dial(t, rep)
	run(t, c,
		[2]string{"SET k x", "-" + errReadOnly},
		[2]string{"DEL k", "-" + errReadOnly},
		[2]string{"BLPOP l 0", "-" + errReadOnly},
		[2]string{"GET k", `"v"`},
		[2]string{"MULTI", "+OK"},
		[2]string{"GET k", "+QUEUED"},
		[2]string{"SET k x", "-" + errReadOnly},
		[2]string{"EXEC", "-" + errExecAbort},
		[2]string{"REPLICAOF 127.0.0.1 " + portOf(master), "+OK Already connected to specified master"},
	)
	if got := c.do("WAIT", "1", "0"); !strings.HasPrefix(got, "-ERR WAIT cannot be used with replica") {
		t.Fatalf("WAIT on a replica = %s", got)
	}
	waitUntil(t, "the first ACK", func() bool {
		return strings.Contains(m.do("INFO", "replication"), "state=online")
	})
	info := m.do("INFO", "replication")
	for _, want := range []string{"role:master", "connected_slaves:1", "slave0:ip=127.0.0.1,port=" + portOf(rep) + ","} {
		if !strings.Contains(info, want) {
			t.Errorf("master INFO lacks %q:\n%s", want, info)
		}
	}
	info = c.do("INFO", "replication")
	for _, want := range []string{"role:slave", "master_link_status:up", "master_port:" + portOf(master)} {
		if !strings.Contains(info, want) {
			t.Errorf("replica INFO lacks %q:\n%s", want, info)
		}
	}
	if got := m.do("CLIENT", "LIST", "TYPE", "replica"); !strings.Contains(got, "flags=S") {
		t.Errorf("CLIENT LIST TYPE replica = %s", got)
	}
	t.Log("ROLE:", m.do("ROLE"), c.do("ROLE"))
}

// Failover: a replica is promoted; the other replica and then the old
// master follow it without copying the dataset again.
func TestPromotionContinuesTheHistory(t *testing.T) {
	a := replServer(t, nil)
	ca := dial(t, a)
	mixedWrites(ca, "a", 20)
	b, d := replServer(t, replicaOfServer(a)), replServer(t, replicaOfServer(a))
	waitSame(t, a, b)
	waitSame(t, a, d)
	mixedWrites(ca, "b", 20)
	waitSame(t, a, b)
	waitSame(t, a, d)

	cb := dial(t, b)
	if got := cb.do("REPLICAOF", "NO", "ONE"); got != "+OK" {
		t.Fatal(got)
	}
	mixedWrites(cb, "new", 20)
	if got := dial(t, d).do("REPLICAOF", "127.0.0.1", portOf(b)); got != "+OK" {
		t.Fatal(got)
	}
	waitSame(t, b, d)
	ca.do("REPLICAOF", "127.0.0.1", portOf(b))
	waitSame(t, b, a)
	if got := syncs(b); got != (syncCounts{partial: 2}) {
		t.Fatalf("syncs = %+v, want two partial ones", got)
	}
}

// An old master that accepted writes nobody saw must not continue: its
// extra writes have to go.
func TestDivergedMasterIsResynchronized(t *testing.T) {
	a := replServer(t, nil)
	b := replServer(t, replicaOfServer(a))
	waitSame(t, a, b)
	dial(t, b).do("REPLICAOF", "NO", "ONE")
	ca := dial(t, a)
	mixedWrites(ca, "lost", 5)
	dial(t, b).do("SET", "kept", "1")
	ca.do("REPLICAOF", "127.0.0.1", portOf(b))
	waitSame(t, b, a)
	if got := syncs(b); got.full != 1 || got.partial != 0 {
		t.Fatalf("syncs = %+v, want a full one", got)
	}
}

func TestWait(t *testing.T) {
	master := replServer(t, nil)
	c := dial(t, master)
	run(t, c,
		[2]string{"WAIT 0 0", ":0"},
		[2]string{"WAIT 1 50", ":0"},
		[2]string{"WAIT x 0", "-ERR value is not an integer or out of range"},
		[2]string{"WAIT 1 x", "-ERR timeout is not an integer or out of range"},
		[2]string{"WAIT 1 -1", "-ERR timeout is negative"},
	)
	a, b := replServer(t, replicaOfServer(master)), replServer(t, replicaOfServer(master))
	waitSame(t, master, a)
	waitSame(t, master, b)
	c.do("SET", "warm", "up")
	if got := c.do("WAIT", "2", "10000"); got != ":2" {
		t.Fatalf("WAIT = %s", got)
	}
	// Far less than the one second between two regular ACKs.
	start := time.Now()
	for i := range 20 {
		c.do("SET", "k", strconv.Itoa(i))
		if got := c.do("WAIT", "2", "5000"); got != ":2" {
			t.Fatalf("WAIT = %s", got)
		}
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("20 WAITs took %v", d)
	}
	t.Logf("SET + WAIT 2: %v on average", time.Since(start)/20)
	// Commands sent behind a WAIT run after it, in order.
	c.send(encode("SET", "k", "x") + encode("WAIT", "3", "100") + encode("GET", "k"))
	for _, want := range []string{"+OK", ":2", `"x"`} {
		if got := c.read(); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
	c.do("MULTI")
	c.do("SET", "k", "y")
	c.do("WAIT", "5", "0")
	if got := c.do("EXEC"); strings.Contains(got, "-") {
		t.Fatalf("EXEC = %s", got)
	}
}

func TestReplicaDoesNotExpireOrEvict(t *testing.T) {
	master := replServer(t, func(c *Config) { c.Hz = 1 })
	m := dial(t, master)
	proxy := newProxy(t, master)
	rep := replServer(t, func(c *Config) {
		proxy.config(c)
		c.MaxMemory = 10 << 10
		c.MaxMemoryPolicy = db.AllKeysLRU
	})
	waitSame(t, master, rep)
	for i := range 200 {
		m.do("SET", "k"+strconv.Itoa(i), strings.Repeat("v", 500))
	}
	waitSame(t, master, rep)
	r := dial(t, rep)
	if got := r.do("DBSIZE"); got != ":200" {
		t.Fatalf("a replica over maxmemory evicted keys: DBSIZE %s", got)
	}

	m.do("FLUSHALL")
	m.do("SET", "ttl", "v", "PX", "300")
	waitSame(t, master, rep)
	proxy.cut() // the master's DEL cannot arrive
	time.Sleep(400 * time.Millisecond)
	run(t, r,
		[2]string{"GET ttl", "$nil"},
		[2]string{"EXISTS ttl", ":0"},
		[2]string{"KEYS *", "[]"},
		[2]string{"DBSIZE", ":1"}, // hidden, not deleted
		[2]string{"RANDOMKEY", `"ttl"`},
	)
	proxy.restore()
	waitUntil(t, "the master's DEL", func() bool { return r.do("DBSIZE") == ":0" })
	waitSame(t, master, rep)

	// Once promoted, it expires its own keys.
	m.do("SET", "ttl", "v", "PX", "200")
	waitSame(t, master, rep)
	r.do("REPLICAOF", "NO", "ONE")
	waitUntil(t, "the promoted server to expire the key", func() bool { return r.do("DBSIZE") == ":0" })
}

// The replica's AOF holds the master's dataset, not what it had before.
func TestReplicaAOF(t *testing.T) {
	master := replServer(t, nil)
	m := dial(t, master)
	mixedWrites(m, "x", 30)
	dir := t.TempDir()
	aofOn := func(c *Config) { c.Dir, c.AppendOnly = dir, true }
	rep := startServer(t, aofOn)
	r := dial(t, rep)
	r.do("SET", "old", "data")
	r.do("REPLICAOF", "127.0.0.1", portOf(master))
	waitSame(t, master, rep)
	mixedWrites(m, "y", 30)
	waitSame(t, master, rep)
	want := digestOf(rep)
	if err := rep.Close(); err != nil {
		t.Fatal(err)
	}
	again := startServer(t, aofOn)
	waitLoaded(t, again)
	if got := digestOf(again); got != want {
		t.Fatalf("the AOF gives another dataset:\n%.400s\nwant\n%.400s", got, want)
	}
}

func TestMasterAuth(t *testing.T) {
	master := replServer(t, func(c *Config) { c.RequirePass = "secret" })
	rep := replServer(t, func(c *Config) {
		replicaOfServer(master)(c)
		c.MasterAuth = "wrong"
	})
	time.Sleep(200 * time.Millisecond)
	if linkUp(rep) || syncs(master).full != 0 {
		t.Fatal("synchronized with a wrong password")
	}
	if got := dial(t, rep).do("CONFIG", "SET", "masterauth", "secret"); got != "+OK" {
		t.Fatal(got)
	}
	waitLink(t, rep)
}

// A master that sends something else than this server's snapshots (a real
// Redis does) must not cost the replica its dataset.
func TestForeignSnapshotIsRefused(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	served := make(chan struct{}, 10)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			buf := make([]byte, 4096)
			for _, reply := range []string{"+PONG\r\n", "+OK\r\n", "+OK\r\n",
				"\n\n+FULLRESYNC " + noReplID + " 0\r\n\n$9\r\nREDIS0011"} {
				if _, err := c.Read(buf); err != nil {
					break
				}
				io.WriteString(c, reply)
			}
			io.Copy(io.Discard, c)
			c.Close()
			served <- struct{}{}
		}
	}()
	s := replServer(t, nil)
	c := dial(t, s)
	c.do("SET", "mine", "1")
	c.do("REPLICAOF", "127.0.0.1", strconv.Itoa(ln.Addr().(*net.TCPAddr).Port))
	<-served
	<-served // it retried
	if got := c.do("GET", "mine"); got != `"1"` {
		t.Fatalf("GET = %s: the dataset was dropped", got)
	}
	files, _ := os.ReadDir(s.cfg.Dir)
	for _, f := range files {
		if strings.HasPrefix(f.Name(), "temp-") {
			t.Errorf("left behind: %s", f.Name())
		}
	}
}

func TestReplicaofUnblocksClients(t *testing.T) {
	s := replServer(t, nil)
	b := block(t, s, 1, "BLPOP", "list", "0")
	dial(t, s).do("REPLICAOF", "127.0.0.1", "1")
	if got := b.read(); !strings.HasPrefix(got, "-UNBLOCKED") {
		t.Fatalf("blocked client got %s", got)
	}
	b.expectClosed()
}

func TestReplicationCommandErrors(t *testing.T) {
	c := dial(t, replServer(t, nil))
	run(t, c,
		[2]string{"REPLICAOF localhost abc", "-ERR Invalid master port"},
		[2]string{"REPLICAOF NO ONE", "+OK"},
		[2]string{"MULTI", "+OK"},
		[2]string{"REPLICAOF NO ONE", "-" + errNoMulti},
		[2]string{"DISCARD", "+OK"},
		[2]string{"REPLCONF listening-port x", "-ERR value is not an integer or out of range"},
		[2]string{"REPLCONF foo bar", "-ERR Unrecognized REPLCONF option: foo"},
		[2]string{"REPLCONF listening-port", "-ERR syntax error"},
		[2]string{"PSYNC ? x", "-ERR value is not an integer or out of range"},
	)
}

// A replica that does not read is dropped at the replica output limit; the
// master keeps serving.
func TestSlowReplicaIsDropped(t *testing.T) {
	master := replServer(t, func(c *Config) {
		c.OutputLimitReplica = network.OutputLimit{Class: "slave", Hard: 1 << 20}
	})
	slow := dial(t, master)
	slow.send(encode("PSYNC", "?", "-1"))
	waitUntil(t, "the replica to attach", func() bool {
		return onExecutor(master, func() int { return len(master.repl.replicas) }) == 1
	})
	c := dial(t, master)
	val := strings.Repeat("x", 100<<10)
	waitUntil(t, "the slow replica to be dropped", func() bool {
		if got := c.do("SET", "k", val); got != "+OK" {
			t.Fatal(got)
		}
		return onExecutor(master, func() int { return len(master.repl.replicas) }) == 0
	})
}

// One million keys, as the roadmap asks; -short skips it.
func TestMillionKeysReachTwoReplicas(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("large dataset")
	}
	master := replServer(t, nil)
	first := replServer(t, replicaOfServer(master))
	waitSame(t, master, first)
	c := dial(t, master)
	const n, batch = 1_000_000, 10_000
	start := time.Now()
	for i := 0; i < n; i += batch {
		var b strings.Builder
		for j := i; j < i+batch; j++ {
			b.WriteString(encode("SET", "key:"+strconv.Itoa(j), fmt.Sprint("value:", j)))
		}
		c.send(b.String())
		for range batch {
			if got := c.read(); got != "+OK" {
				t.Fatal(got)
			}
		}
	}
	waitSame(t, master, first)
	t.Logf("1M writes streamed to a replica in %v", time.Since(start))
	start = time.Now()
	second := replServer(t, replicaOfServer(master))
	waitSame(t, master, second)
	t.Logf("full resynchronization of 1M keys in %v", time.Since(start))
	if got := dial(t, second).do("DBSIZE"); got != ":1000000" {
		t.Fatalf("DBSIZE = %s", got)
	}
}

// The definition of done of the phase: one master, two replicas, clients
// writing all along; one replica loses the network for five seconds and
// catches up without a second full resynchronization.
func TestClusterSurvivesAFiveSecondCut(t *testing.T) {
	if testing.Short() {
		t.Skip("takes over five seconds")
	}
	t.Parallel()
	master := replServer(t, func(c *Config) { c.ReplBacklogSize = 64 << 20 })
	proxy := newProxy(t, master)
	a, b := replServer(t, replicaOfServer(master)), replServer(t, proxy.config)
	waitSame(t, master, a)
	waitSame(t, master, b)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 3 {
		c := dial(t, master)
		_ = c.nc.SetDeadline(time.Now().Add(time.Minute))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				case <-time.After(time.Millisecond):
					mixedWrites(c, "w"+strconv.Itoa(w)+":", 1)
				}
			}
		}()
	}
	time.Sleep(200 * time.Millisecond)
	proxy.cut()
	time.Sleep(5 * time.Second)
	if linkUp(b) {
		t.Fatal("the cut replica still has its link")
	}
	proxy.restore()
	waitLink(t, b)
	close(stop)
	wg.Wait()
	waitSame(t, master, a)
	waitSame(t, master, b)
	if got := syncs(master); got != (syncCounts{full: 2, partial: 1}) {
		t.Fatalf("syncs = %+v, want two full and one partial", got)
	}
}
