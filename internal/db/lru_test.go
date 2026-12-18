package db

import "testing"

func TestIdleTime(t *testing.T) {
	ks := NewKeyspace(1)
	d := ks.DB(0)
	d.SetKey([]byte("k"), NewString([]byte("v")), false, t0)
	o := d.Peek([]byte("k"), t0)
	if got := IdleTime(o, t0+90_000); got != 90_000 {
		t.Fatalf("idle after 90s = %d ms", got)
	}
	// A read refreshes the access time; Peek and NoTouch do not.
	d.LookupReadNoTouch([]byte("k"), t0+50_000)
	d.Peek([]byte("k"), t0+50_000)
	if got := IdleTime(o, t0+90_000); got != 90_000 {
		t.Fatalf("NoTouch refreshed the access time: idle %d ms", got)
	}
	d.LookupRead([]byte("k"), t0+60_000)
	if got := IdleTime(o, t0+90_000); got != 30_000 {
		t.Fatalf("idle 30s after a read = %d ms", got)
	}
	// The 24-bit clock wraps (every ~194 days): idle time stays right,
	// give or take the second Redis' formula loses at the wrap.
	o.LRU = lruClockMask - 10
	wrapped := int64(lruClockMask+5) * 1000 // clock value 4 after the wrap
	if got := IdleTime(o, wrapped); got != 14_000 {
		t.Fatalf("idle across the wrap = %d ms", got)
	}
}

func TestLFUCounter(t *testing.T) {
	ks := NewKeyspace(1)
	ks.LFU = true
	d := ks.DB(0)
	d.SetKey([]byte("hot"), NewString([]byte("v")), false, t0)
	d.SetKey([]byte("cold"), NewString([]byte("v")), false, t0)
	hot, cold := d.Peek([]byte("hot"), t0), d.Peek([]byte("cold"), t0)
	if f := ks.Frequency(cold, t0); f != lfuInitVal {
		t.Fatalf("new key frequency %d, want %d", f, lfuInitVal)
	}
	for range 10000 {
		d.LookupRead([]byte("hot"), t0)
	}
	// Logarithmic: going from c to c+1 takes about 10*(c-5) hits, so
	// 10000 hits reach about 5+sqrt(10000/5) = 50, far from the 255 cap.
	f := ks.Frequency(hot, t0)
	if f < 35 || f > 65 {
		t.Fatalf("frequency after 10000 hits = %d", f)
	}
	// Overwriting a key keeps its counter.
	d.SetKey([]byte("hot"), NewString([]byte("w")), false, t0)
	if g := ks.Frequency(d.Peek([]byte("hot"), t0), t0); g != f {
		t.Fatalf("overwrite reset the counter: %d then %d", f, g)
	}
	// It decays by one per minute (lfu-decay-time 1) without access.
	if g := ks.Frequency(d.Peek([]byte("hot"), t0), t0+5*60_000); g != f-5 {
		t.Fatalf("after 5 idle minutes: %d, want %d", g, f-5)
	}
	if g := ks.Frequency(cold, t0+60*60_000); g != 0 {
		t.Fatalf("an hour later the cold key is at %d", g)
	}
	ks.LFUDecayTime = 0
	if g := ks.Frequency(cold, t0+60*60_000); g != lfuInitVal {
		t.Fatalf("decay disabled: %d", g)
	}
}

func TestLFUCounterSaturates(t *testing.T) {
	ks := NewKeyspace(1)
	ks.LFU, ks.LFULogFactor = true, 0 // every access counts
	d := ks.DB(0)
	d.SetKey([]byte("k"), NewString([]byte("v")), false, t0)
	for range 1000 {
		d.LookupRead([]byte("k"), t0)
	}
	if f := ks.Frequency(d.Peek([]byte("k"), t0), t0); f != 255 {
		t.Fatalf("frequency = %d, want the 255 cap", f)
	}
}
