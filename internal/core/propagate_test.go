package core

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
	"github.com/PHANQUOCTHANG/redis-golang/internal/propagate"
	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

// replay executes a propagated stream on a server that is not started, the
// way the AOF loader will, through a client whose replies are dropped.
func replay(t *testing.T, s *Server, stream []byte) int {
	t.Helper()
	fake := command.NewClient(0)
	r := resp.NewReader(bytes.NewReader(stream))
	n := 0
	for {
		args, err := r.ReadCommand()
		if err != nil {
			break
		}
		s.call(fake, args)
		if bytes.HasPrefix(fake.Reply.Bytes(), []byte("-")) {
			t.Fatalf("replaying %q: %s", args, fake.Reply.Bytes())
		}
		fake.Reply.Reset(0)
		n++
	}
	return n
}

// Three clients write at the same time in three databases, with commands
// whose effect depends on the clock or on chance. Replaying the propagated
// stream on an empty server must rebuild every database exactly.
func TestPropagatedStreamRebuildsInterleavedDatabases(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 0
	s := New(cfg, quietLogger())
	stream := &propagate.Stream{}
	s.feeds = append(s.feeds, stream)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for _, dbIndex := range []string{"0", "3", "15"} {
		c := dial(t, s)
		wg.Add(1)
		go func() {
			defer wg.Done()
			var pipe strings.Builder
			pipe.WriteString(encode("SELECT", dbIndex))
			for j := range 200 {
				k := fmt.Sprintf("k%d", j%20)
				pipe.WriteString(encode("INCR", "counter"))
				pipe.WriteString(encode("RPUSH", "list", k))
				pipe.WriteString(encode("SADD", "set:"+k, "a", "b", "c", "d"))
				pipe.WriteString(encode("SPOP", "set:"+k))
				pipe.WriteString(encode("INCRBYFLOAT", "float", "0.1"))
				pipe.WriteString(encode("HINCRBYFLOAT", "hash", k, "1.5"))
				pipe.WriteString(encode("ZINCRBY", "zset", "2.5", k))
				pipe.WriteString(encode("SET", "ttl:"+k, "v", "EX", "100"))
				pipe.WriteString(encode("EXPIRE", "list", "1000"))
				if j%50 == 49 {
					pipe.WriteString(encode("SPOP", "set:"+k, "2"))
					pipe.WriteString(encode("DEL", "float"))
				}
			}
			pipe.WriteString(encode("ECHO", "done"))
			c.send(pipe.String())
			for { // the pipeline ran once its last reply arrives
				v, err := c.r.ReadValue()
				if err != nil || v.String() == `"done"` {
					return
				}
			}
		}()
	}
	wg.Wait()

	// A key that expires: its deletion is propagated as DEL.
	c := dial(t, s)
	c.do("SELECT", "3")
	c.do("SET", "short", "v", "PX", "1")
	time.Sleep(10 * time.Millisecond)
	if got := c.do("GET", "short"); got != "$nil" {
		t.Fatalf("GET short = %s", got)
	}
	_ = s.Close()
	now := time.Now().UnixMilli()
	want := s.keyspace.Digest(now)

	if !bytes.Contains(stream.Buf, []byte(encode("SELECT", "15"))) {
		t.Fatal("stream never selected database 15")
	}
	if bytes.Contains(stream.Buf, []byte("SPOP")) || bytes.Contains(stream.Buf, []byte("INCRBYFLOAT")) ||
		bytes.Contains(stream.Buf, []byte("EXPIRE\r\n")) || bytes.Contains(stream.Buf, []byte("$2\r\nEX\r\n")) {
		t.Fatal("a non-deterministic command was propagated as is")
	}
	if !bytes.Contains(stream.Buf, []byte(encode("DEL", "short"))) {
		t.Fatal("expired key not propagated as DEL")
	}

	fresh := New(cfg, quietLogger())
	n := replay(t, fresh, stream.Buf)
	got := fresh.keyspace.Digest(now)
	if got != want {
		t.Fatalf("replay of %d commands differs\n--- replayed\n%s\n--- original\n%s", n, got, want)
	}
	for _, db := range []string{"db0\n", "db3\n", "db15\n"} {
		if !strings.Contains(got, db) {
			t.Fatalf("%s missing from replayed data:\n%s", db, got)
		}
	}
}
