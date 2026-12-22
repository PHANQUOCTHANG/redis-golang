// Package compat sends the same command sequences to this server and to a
// real Redis and requires identical replies, byte for byte once decoded,
// error messages included. It is the strongest evidence of compatibility.
//
// It needs a reference server and is skipped without one:
//
//	docker run -d --rm -p 6391:6379 redis:7.4-alpine
//	REDIS_REF_ADDR=127.0.0.1:6391 go test ./test/compat
//
// Every new command must get scripts here.
package compat

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

// A script is run on a fresh dataset on both servers. Each line is one
// command, with optional prefixes:
//
//	~sort    compare array replies as sets (KEYS order is unspecified)
//	~pairs   compare a flat field/value array as a set of pairs (HGETALL)
//	~any     run, but do not compare (RANDOMKEY ...)
//	~near=N  integer replies may differ by N (PTTL)
//	~replies=N  the command gets N replies (SUBSCRIBE a b c): compare all
//	~scan    run "SCAN 0 <args>" to the end on both, compare the sorted keys;
//	         "~scan HSCAN key <args>" (or SSCAN, ZSCAN) walks a container,
//	         comparing its elements (field=value / member=score pairs)
type script struct {
	name  string
	lines []string
}

var scripts []script

// add registers a script; called from the per-group files' init.
func add(name string, lines ...string) {
	scripts = append(scripts, script{name: name, lines: lines})
}

func TestCompat(t *testing.T) {
	refAddr := os.Getenv("REDIS_REF_ADDR")
	if refAddr == "" {
		t.Skip("REDIS_REF_ADDR not set: no reference Redis to compare with")
	}
	cfg := core.DefaultConfig()
	cfg.Port = 0
	srv := core.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	ref := dial(t, refAddr)
	ours := dial(t, srv.Addr().String())
	if v := ref.do("HELLO"); !strings.Contains(v, `"version" "7.4.`) {
		t.Fatalf("reference must be Redis 7.4, HELLO says %s", v)
	}

	for _, s := range scripts {
		t.Run(s.name, func(t *testing.T) {
			for _, c := range []*conn{ref, ours} {
				c.do("SELECT", "0")
				c.do("FLUSHALL")
			}
			for _, line := range s.lines {
				mode, args := parseLine(t, line)
				if mode == "scan" {
					want, got := scanAll(ref, args), scanAll(ours, args)
					if want != got {
						t.Errorf("%s\n  redis: %s\n  ours:  %s", line, want, got)
					}
					continue
				}
				if n, ok := strings.CutPrefix(mode, "replies="); ok {
					count, _ := strconv.Atoi(n)
					want, got := ref.doN(count, args...), ours.doN(count, args...)
					if want != got {
						t.Errorf("%s\n  redis: %s\n  ours:  %s", line, want, got)
					}
					continue
				}
				want, got := ref.doValue(args...), ours.doValue(args...)
				if !same(mode, want, got) {
					t.Errorf("%s\n  redis: %s\n  ours:  %s", line, want, got)
				}
			}
		})
	}
}

func same(mode string, want, got resp.Value) bool {
	switch {
	case mode == "any":
		return true
	case mode == "shape":
		return sameShape(want, got)
	case mode == "sort":
		return sortedString(want) == sortedString(got)
	case mode == "pairs":
		return sortedPairs(want) == sortedPairs(got)
	case strings.HasPrefix(mode, "near="):
		n, _ := strconv.ParseInt(strings.TrimPrefix(mode, "near="), 10, 64)
		if want.Type == resp.Integer && got.Type == resp.Integer {
			d := want.Int - got.Int
			return -n <= d && d <= n
		}
	}
	return want.String() == got.String()
}

// sameShape reports whether the replies have the same type and number of
// elements; errors must be equal.
func sameShape(want, got resp.Value) bool {
	if want.Type == resp.Error {
		return want.String() == got.String()
	}
	return want.Type == got.Type && want.Null == got.Null && len(want.Array) == len(got.Array)
}

func sortedString(v resp.Value) string {
	if v.Type != resp.Array && v.Type != resp.Set {
		return v.String()
	}
	elems := make([]string, len(v.Array))
	for i, e := range v.Array {
		elems[i] = e.String()
	}
	slices.Sort(elems)
	return string(v.Type) + fmt.Sprint(elems)
}

// sortedPairs prints a flat [k1 v1 k2 v2 ...] array, or a RESP3 map, as its
// sorted pairs.
func sortedPairs(v resp.Value) string {
	if (v.Type != resp.Array && v.Type != resp.Map) || len(v.Array)%2 != 0 {
		return v.String()
	}
	pairs := make([]string, 0, len(v.Array)/2)
	for i := 0; i < len(v.Array); i += 2 {
		pairs = append(pairs, v.Array[i].String()+"="+v.Array[i+1].String())
	}
	slices.Sort(pairs)
	return string(v.Type) + fmt.Sprint(pairs)
}

// scanAll iterates SCAN (or HSCAN/SSCAN/ZSCAN key, when args start with
// one) to the end and returns the sorted, de-duplicated elements.
func scanAll(c *conn, args []string) string {
	prefix, pairs := []string{"SCAN"}, false
	if len(args) >= 2 {
		switch strings.ToUpper(args[0]) {
		case "HSCAN", "ZSCAN":
			pairs = !slices.ContainsFunc(args, func(a string) bool { return strings.EqualFold(a, "NOVALUES") })
			fallthrough
		case "SSCAN":
			prefix, args = args[:2], args[2:]
		}
	}
	seen := map[string]bool{}
	cursor := "0"
	for i := 0; i < 100_000; i++ {
		v := c.doValue(append(append(slices.Clone(prefix), cursor), args...)...)
		if v.Type != resp.Array || len(v.Array) != 2 {
			return v.String()
		}
		elems := v.Array[1].Array
		for j := 0; j < len(elems); j++ {
			if pairs && j+1 < len(elems) {
				seen[string(elems[j].Str)+"="+string(elems[j+1].Str)] = true
				j++
				continue
			}
			seen[string(elems[j].Str)] = true
		}
		cursor = string(v.Array[0].Str)
		if cursor == "0" {
			break
		}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return fmt.Sprint(keys)
}

// parseLine splits a script line into its mode and arguments. Arguments are
// separated by spaces; a Go-quoted argument ("a b", "\x00") may hold any byte.
func parseLine(t *testing.T, line string) (mode string, args []string) {
	if strings.HasPrefix(line, "~") {
		mode, line, _ = strings.Cut(line[1:], " ")
	}
	for line = strings.TrimSpace(line); line != ""; line = strings.TrimSpace(line) {
		if line[0] == '"' {
			end := 1
			for end < len(line) && (line[end] != '"' || line[end-1] == '\\') {
				end++
			}
			arg, err := strconv.Unquote(line[:end+1])
			if err != nil {
				t.Fatalf("bad quoted argument in %q: %v", line, err)
			}
			args = append(args, arg)
			line = line[end+1:]
			continue
		}
		sp := strings.IndexByte(line, ' ')
		if sp < 0 {
			sp = len(line)
		}
		args = append(args, line[:sp])
		line = line[sp:]
	}
	return mode, args
}

type conn struct {
	t  *testing.T
	nc net.Conn
	r  *resp.Reader
}

func dial(t *testing.T, addr string) *conn {
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	return &conn{t: t, nc: nc, r: resp.NewReader(nc)}
}

func (c *conn) doValue(args ...string) resp.Value {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	_ = c.nc.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(c.nc, b.String()); err != nil {
		c.t.Fatal(err)
	}
	v, err := c.r.ReadValue()
	if err != nil {
		c.t.Fatalf("%q: %v", args, err)
	}
	return v
}

func (c *conn) do(args ...string) string { return c.doValue(args...).String() }

// doN sends one command and reads n replies.
func (c *conn) doN(n int, args ...string) string {
	out := []string{c.doValue(args...).String()}
	for range n - 1 {
		v, err := c.r.ReadValue()
		if err != nil {
			c.t.Fatalf("%q: %v", args, err)
		}
		out = append(out, v.String())
	}
	return strings.Join(out, " ")
}
