package network

import (
	"testing"
	"time"
)

func TestOutputLimitHard(t *testing.T) {
	l := OutputLimit{Hard: 100}
	var since time.Time
	now := time.Now()
	if l.exceeded(100, now, &since) {
		t.Fatal("100 bytes broke a 100 byte hard limit")
	}
	if !l.exceeded(101, now, &since) {
		t.Fatal("101 bytes did not break a 100 byte hard limit")
	}
}

// Over the soft limit, a client has SoftFor to read its replies; going
// back under the limit restarts the clock.
func TestOutputLimitSoft(t *testing.T) {
	l := OutputLimit{Soft: 10, SoftFor: time.Second}
	var since time.Time
	t0 := time.Now()
	steps := []struct {
		size   int
		at     time.Duration
		exceed bool
	}{
		{5, 0, false},
		{20, 0, false},                       // over: the clock starts
		{20, 900 * time.Millisecond, false},  // still within SoftFor
		{5, 950 * time.Millisecond, false},   // back under: clock reset
		{20, 1100 * time.Millisecond, false}, // over again: new clock
		{20, 2000 * time.Millisecond, false},
		{20, 2200 * time.Millisecond, true}, // over for more than SoftFor
	}
	for i, st := range steps {
		if got := l.exceeded(st.size, t0.Add(st.at), &since); got != st.exceed {
			t.Fatalf("step %d (%d bytes at %v): exceeded = %v", i, st.size, st.at, got)
		}
	}
}

func TestOutputLimitNone(t *testing.T) {
	var since time.Time
	if (OutputLimit{}).exceeded(1<<40, time.Now(), &since) {
		t.Fatal("the zero limit must not limit")
	}
}
