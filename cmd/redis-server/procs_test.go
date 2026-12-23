package main

import (
	"log/slog"
	"runtime"
	"testing"
)

func TestLimitProcs(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	before := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(before)
	cases := []struct {
		name  string
		env   string
		procs int
		want  int
	}{
		{"many CPUs", "", 14, maxProcs},
		{"few CPUs", "", 2, 2},
		{"set by the user", "14", 14, 14},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("GOMAXPROCS", c.env)
			runtime.GOMAXPROCS(c.procs)
			limitProcs(log)
			if got := runtime.GOMAXPROCS(0); got != c.want {
				t.Fatalf("GOMAXPROCS = %d, want %d", got, c.want)
			}
		})
	}
}
