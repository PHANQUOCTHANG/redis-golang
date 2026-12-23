package compat

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

// The random comparison (F7.1): long sequences of random commands of every
// group run on this server and on Redis, on two interleaved connections.
// Every reply must be the same, and so must the whole dataset, compared now
// and then: a command may reply correctly and still store the wrong thing.
//
// A sequence depends only on its seed. When one fails, the test removes the
// commands that do not matter and prints a short sequence that still fails.
//
//	COMPAT_SEED   first seed (default 1)
//	COMPAT_SEEDS  number of sequences (default 20)
//	COMPAT_STEPS  commands per sequence (default 3000)
const (
	defaultSeeds = 20
	defaultSteps = 3000
	dumpEvery    = 500
)

func envInt(t *testing.T, name string, def int) int {
	s := os.Getenv(name)
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return n
}

func startOurs(t *testing.T) *core.Server {
	cfg := core.DefaultConfig()
	cfg.Port = 0
	srv := core.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Close() })
	return srv
}

func TestRandomCompat(t *testing.T) {
	refAddr := os.Getenv("REDIS_REF_ADDR")
	if refAddr == "" {
		t.Skip("REDIS_REF_ADDR not set: no reference Redis to compare with")
	}
	ours := startOurs(t).Addr().String()
	first, seeds, steps := envInt(t, "COMPAT_SEED", 1), envInt(t, "COMPAT_SEEDS", defaultSeeds), envInt(t, "COMPAT_STEPS", defaultSteps)
	ok := map[string]int{} // successful replies per command
	total := 0
	for seed := first; seed < first+seeds; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			seq := randomSteps(uint64(seed), steps)
			r := &runner{t: t, ref: refAddr, ours: ours, ok: ok}
			m := r.run(seq)
			total += len(seq)
			if m == nil {
				return
			}
			small, sm := r.shrink(seq[:m.at+1], m)
			var b strings.Builder
			for _, s := range small {
				fmt.Fprintf(&b, "  %s\n", s)
			}
			t.Errorf("replies differ at command %d (COMPAT_SEED=%d)\n%s  redis: %s\n  ours:  %s", m.at, seed, b.String(), sm.want, sm.got)
		})
	}
	t.Logf("%d commands compared", total)
	if t.Failed() || steps < defaultSteps || seeds < defaultSeeds {
		return
	}
	// A command that only ever fails is not really compared.
	for name := range generatedCommands() {
		if ok[name] == 0 && name != "nosuch" {
			t.Errorf("%s never succeeded: its templates need better arguments", name)
		}
	}
}

// Commands without random templates, and why. All but the internal ones
// have scripts or tests of their own.
var notRandom = map[string]string{
	"auth": "changes nothing without a password; scripted", "hello": "reply holds the connection id; sent to switch to RESP3",
	"quit": "closes the connection", "shutdown": "stops the server",
	"subscribe": "several replies; used by the reading connection", "psubscribe": "as subscribe",
	"unsubscribe": "as subscribe", "punsubscribe": "as subscribe",
	"info": "describes the server", "memory": "sizes differ on purpose", "object": "encodings differ on purpose; scripted",
	"save": "writes files", "bgsave": "writes files", "bgrewriteaof": "writes files", "lastsave": "a time",
	"replicaof": "changes the role", "slaveof": "changes the role", "psync": "internal to replication", "replconf": "internal to replication",
}

func generatedCommands() map[string]bool {
	names := map[string]bool{}
	for _, group := range templates {
		for _, tm := range group {
			names[strings.ToLower(tm.nodes[0].text)] = true
		}
	}
	return names
}

// Every command of the server is compared at random or listed above. Needs
// no reference server, so a new command cannot be forgotten.
func TestRandomCompatCoversEveryCommand(t *testing.T) {
	c := dial(t, startOurs(t).Addr().String())
	generated := generatedCommands()
	known := map[string]bool{}
	for _, info := range c.doValue("COMMAND").Array {
		name := string(info.Array[0].Str)
		known[name] = true
		if _, excluded := notRandom[name]; excluded == generated[name] {
			t.Errorf("%s: must have either a random template or a reason in notRandom", name)
		}
	}
	if len(known) < 100 {
		t.Fatalf("COMMAND lists only %d commands", len(known))
	}
	for name := range notRandom {
		if !known[name] {
			t.Errorf("notRandom lists %s, which does not exist", name)
		}
	}
}

// mismatch is the first difference found: after command at.
type mismatch struct {
	at        int
	want, got string
}

type runner struct {
	t         *testing.T
	ref, ours string
	ok        map[string]int
}

// client is one of the two connections of a sequence, on both servers.
type client struct {
	ref, ours *conn
	multi     bool
	queued    []string // comparison modes of the commands queued by MULTI
}

func (c *client) close() {
	c.ref.nc.Close()
	c.ours.nc.Close()
}

// run plays the sequence on an empty dataset and returns the first
// difference, or nil.
func (r *runner) run(seq []step) *mismatch {
	open := func() *client { return &client{ref: dial(r.t, r.ref), ours: dial(r.t, r.ours)} }
	clients := [2]*client{open(), open()}
	sub, admin := open(), open()
	defer func() {
		for _, c := range []*client{clients[0], clients[1], sub, admin} {
			c.close()
		}
	}()
	for _, c := range []*conn{admin.ref, admin.ours} {
		c.do("FLUSHALL")
	}
	for _, c := range []*conn{sub.ref, sub.ours} {
		c.doN(2, "SUBSCRIBE", "ch0", "ch1")
		c.do("PSUBSCRIBE", "c*")
	}

	for from := 0; from < len(seq); {
		// Send a run of commands of one connection in one go.
		c := clients[seq[from].conn]
		to := from
		if seq[from].mode == "scan" {
			if m := r.scan(c, seq[from], from); m != nil {
				return m
			}
			to++
		} else {
			for to < len(seq) && to-from < 64 && seq[to].conn == seq[from].conn && seq[to].mode != "scan" {
				to++
			}
			c.ref.send(seq[from:to])
			c.ours.send(seq[from:to])
			for i := from; i < to; i++ {
				want, got := c.ref.read(seq[i].args), c.ours.read(seq[i].args)
				if !c.compare(seq[i], want, got) {
					return &mismatch{i, want.String(), got.String()}
				}
				if want.Type != resp.Error {
					r.ok[strings.ToLower(seq[i].args[0])]++
				}
			}
		}
		if from/dumpEvery != to/dumpEvery || to == len(seq) {
			if want, got := diffDumps(dump(admin.ref), dump(admin.ours)); want != got {
				return &mismatch{to - 1, "dataset: " + want, "dataset: " + got}
			}
		}
		from = to
	}
	if want, got := messages(sub.ref), messages(sub.ours); want != got {
		return &mismatch{len(seq) - 1, "messages: " + want, "messages: " + got}
	}
	return nil
}

func (r *runner) scan(c *client, s step, at int) *mismatch {
	if c.multi {
		return nil // would only queue the first page
	}
	args := s.args
	if args[0] == "SCAN" || args[0] == "scan" {
		args = args[1:]
	}
	if want, got := scanAll(c.ref, args), scanAll(c.ours, args); want != got {
		return &mismatch{at, want, got}
	}
	r.ok[strings.ToLower(s.args[0])]++
	return nil
}

// compare checks one reply, and follows MULTI to know how to compare the
// elements of the reply to EXEC.
func (c *client) compare(s step, want, got resp.Value) bool {
	name := strings.ToLower(s.args[0])
	if want.Type == resp.SimpleString {
		switch reply := string(want.Str); {
		case name == "multi" && reply == "OK":
			c.multi, c.queued = true, nil
		case reply == "QUEUED":
			c.queued = append(c.queued, s.mode)
			return want.String() == got.String()
		case name == "discard" || name == "reset":
			c.multi = false
		}
	}
	if name == "exec" && c.multi && len(s.args) == 1 {
		c.multi = false
		if want.Type != resp.Array || want.Null || len(want.Array) != len(c.queued) ||
			got.Type != resp.Array || len(got.Array) != len(want.Array) {
			return want.String() == got.String()
		}
		for i, mode := range c.queued {
			if !same(mode, want.Array[i], got.Array[i]) {
				return false
			}
		}
		return true
	}
	return same(s.mode, want, got)
}

func (c *conn) send(steps []step) {
	var b strings.Builder
	for _, s := range steps {
		fmt.Fprintf(&b, "*%d\r\n", len(s.args))
		for _, a := range s.args {
			fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
		}
	}
	_ = c.nc.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(c.nc, b.String()); err != nil {
		c.t.Fatal(err)
	}
}

func (c *conn) read(args []string) resp.Value {
	v, err := c.r.ReadValue()
	if err != nil {
		c.t.Fatalf("%s: reading the reply to %q: %v", c.nc.RemoteAddr(), args, err)
	}
	return v
}

// messages returns what a subscribed connection received so far.
func messages(c *conn) string {
	var out []string
	for v := c.doValue("PING"); ; v = c.read(nil) {
		if v.Type == resp.Array && len(v.Array) > 0 && string(v.Array[0].Str) == "pong" {
			return strings.Join(out, " ")
		}
		out = append(out, v.String())
	}
}

// entry is one key of a dump.
type entry struct {
	value string
	pttl  int64
}

// dump reads the whole dataset: type, value and time to live of every key.
func dump(c *conn) map[string]entry {
	read := map[string]struct {
		mode string
		args []string // the key goes after the first one
	}{
		"string": {"", []string{"GET"}}, "list": {"", []string{"LRANGE", "0", "-1"}}, "hash": {"pairs", []string{"HGETALL"}},
		"set": {"sort", []string{"SMEMBERS"}}, "zset": {"", []string{"ZRANGE", "0", "-1", "WITHSCORES"}},
	}
	out := map[string]entry{}
	for db := range 4 {
		c.do("SELECT", strconv.Itoa(db))
		for _, k := range c.doValue("KEYS", "*").Array {
			key := string(k.Str)
			typ := string(c.doValue("TYPE", key).Str)
			cmd := read[typ]
			v := c.doValue(slices.Concat(cmd.args[:1], []string{key}, cmd.args[1:])...)
			text := v.String()
			switch cmd.mode {
			case "sort":
				text = sortedString(v)
			case "pairs":
				text = sortedPairs(v)
			}
			out[fmt.Sprintf("db%d %q", db, key)] = entry{typ + " " + text, c.doValue("PTTL", key).Int}
		}
	}
	return out
}

// diffDumps describes the first key that differs, or returns "", "".
func diffDumps(want, got map[string]entry) (string, string) {
	keys := map[string]bool{}
	for k := range want {
		keys[k] = true
	}
	for k := range got {
		keys[k] = true
	}
	sorted := make([]string, 0, len(keys))
	for k := range keys {
		sorted = append(sorted, k)
	}
	sort.Strings(sorted)
	describe := func(m map[string]entry, k string) string {
		e, ok := m[k]
		if !ok {
			return k + " does not exist"
		}
		return fmt.Sprintf("%s = %s, pttl %d", k, e.value, e.pttl)
	}
	for _, k := range sorted {
		w, okW := want[k]
		g, okG := got[k]
		d := w.pttl - g.pttl
		if okW != okG || w.value != g.value || (w.pttl < 0) != (g.pttl < 0) || d < -10000 || d > 10000 {
			return describe(want, k), describe(got, k)
		}
	}
	return "", ""
}

// shrink removes commands as long as the sequence still fails: first big
// blocks, then smaller ones, down to single commands.
func (r *runner) shrink(seq []step, m *mismatch) ([]step, *mismatch) {
	deadline := time.Now().Add(40 * time.Second)
	for size := len(seq) / 2; size >= 1; {
		removed := false
		for from := 0; from < len(seq) && time.Now().Before(deadline); {
			to := min(from+size, len(seq))
			for to < len(seq) && to > 0 && seq[to-1].glued {
				to++
			}
			if from > 0 && seq[from-1].glued {
				from++
				continue
			}
			shorter := slices.Concat(seq[:from], seq[to:])
			if sm := r.run(shorter); sm != nil {
				seq, m, removed = shorter[:sm.at+1], sm, true
			} else {
				from = to
			}
		}
		if size > 1 || !removed {
			size /= 2
		}
	}
	return seq, m
}
