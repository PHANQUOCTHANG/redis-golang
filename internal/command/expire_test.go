package command

import (
	"strconv"
	"testing"
)

// With a fixed logical clock the TTL arithmetic is exact.
func TestTTLRounding(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	run(t, r, c, "SET", "k", "v")
	tests := []struct {
		pexpire int64
		ttl     string
	}{{100499, ":100"}, {100500, ":101"}, {499, ":0"}, {500, ":1"}}
	for _, tt := range tests {
		run(t, r, c, "PEXPIRE", "k", strconv.FormatInt(tt.pexpire, 10))
		if got := run(t, r, c, "TTL", "k"); got != tt.ttl {
			t.Errorf("PEXPIRE %d: TTL = %s, want %s", tt.pexpire, got, tt.ttl)
		}
		if got := run(t, r, c, "PTTL", "k"); got != ":"+strconv.FormatInt(tt.pexpire, 10) {
			t.Errorf("PTTL = %s", got)
		}
	}
	// One ms after its expire time the key is gone.
	c.Now += 501
	if got := run(t, r, c, "TTL", "k"); got != ":-2" {
		t.Errorf("TTL after expiry = %s", got)
	}
}

func TestExpireFlags(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	run(t, r, c, "SET", "k", "v")
	steps := []struct {
		args []string
		want string
	}{
		{[]string{"EXPIRE", "k", "100", "XX"}, ":0"}, // no TTL yet
		{[]string{"EXPIRE", "k", "100", "GT"}, ":0"}, // no TTL counts as infinite
		{[]string{"EXPIRE", "k", "100", "LT"}, ":1"},
		{[]string{"EXPIRE", "k", "200", "NX"}, ":0"},
		{[]string{"EXPIRE", "k", "100", "GT"}, ":0"}, // equal is not greater
		{[]string{"EXPIRE", "k", "200", "GT"}, ":1"},
		{[]string{"EXPIRE", "k", "200", "LT"}, ":0"},
		{[]string{"EXPIRE", "k", "-1", "LT"}, ":1"}, // in the past: deleted
		{[]string{"TTL", "k"}, ":-2"},
	}
	for _, s := range steps {
		if got := run(t, r, c, s.args...); got != s.want {
			t.Fatalf("%q = %s, want %s", s.args, got, s.want)
		}
	}
}
