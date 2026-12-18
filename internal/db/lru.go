package db

import "math/rand/v2"

// Access tracking for eviction, after Redis' evict.c.
//
// Every object has 24 bits (Object.LRU) that mean one of two things,
// depending on the maxmemory policy:
//
//   - LRU policies: the time of the last access, in seconds, on a clock
//     that wraps every 194 days. Idle time is the distance to now.
//   - LFU policies: 16 bits of time in minutes (the last decrement) and an
//     8-bit access counter. 8 bits only count to 255, so the counter is
//     logarithmic: the higher it is, the less likely an access bumps it
//     (lfu-log-factor). It also decays: it loses one for every
//     lfu-decay-time minutes without access, so a key that was hot an hour
//     ago does not stay protected forever.
//
// No list ordered by access is kept: eviction samples keys and compares
// these bits (see evict.go), which costs nothing on the hot path but one
// store per access.

// lruClockMask keeps the LRU clock to 24 bits like Redis' LRU_CLOCK.
const lruClockMask = 1<<24 - 1

// LRUClock converts a time in ms to the 24-bit LRU clock.
func LRUClock(nowMs int64) uint32 { return uint32(nowMs/1000) & lruClockMask }

// lfuInitVal is a new key's counter: above zero, so a key just written is
// not the first one evicted before it had a chance to be read.
const lfuInitVal = 5

// LFU settings, with Redis' defaults.
const (
	DefaultLFULogFactor = 10
	DefaultLFUDecayTime = 1
)

// lfuMinutes is the 16-bit minute clock of the LFU bits.
func lfuMinutes(nowMs int64) uint32 { return uint32(nowMs/60000) & 0xFFFF }

// lfuElapsed is the minutes since ldt, on the wrapping 16-bit clock.
func lfuElapsed(ldt uint32, nowMs int64) uint32 {
	now := lfuMinutes(nowMs)
	if now >= ldt {
		return now - ldt
	}
	return 65535 - ldt + now
}

// lfuDecayed is the counter of o after its decay up to now (Redis'
// LFUDecrAndReturn). It does not store anything.
func (ks *Keyspace) lfuDecayed(o *Object, nowMs int64) uint32 {
	ldt, counter := o.LRU>>8, o.LRU&0xFF
	if ks.LFUDecayTime <= 0 {
		return counter
	}
	periods := lfuElapsed(ldt, nowMs) / uint32(ks.LFUDecayTime)
	if periods >= counter {
		return 0
	}
	return counter - periods
}

// lfuLogIncr bumps the counter with probability 1/((counter-init)*factor+1).
func (ks *Keyspace) lfuLogIncr(counter uint32) uint32 {
	if counter == 255 {
		return 255
	}
	base := float64(counter) - lfuInitVal
	if base < 0 {
		base = 0
	}
	if rand.Float64() < 1/(base*float64(ks.LFULogFactor)+1) {
		counter++
	}
	return counter
}

// accessed records an access to o at now.
func (ks *Keyspace) accessed(o *Object, now int64) {
	if !ks.LFU {
		o.LRU = LRUClock(now)
		return
	}
	counter := ks.lfuLogIncr(ks.lfuDecayed(o, now))
	o.LRU = lfuMinutes(now)<<8 | counter
}

// created sets the access bits of a new object.
func (ks *Keyspace) created(o *Object, now int64) {
	if ks.LFU {
		o.LRU = lfuMinutes(now)<<8 | lfuInitVal
	} else {
		o.LRU = LRUClock(now)
	}
}

// IdleTime is how long o was not accessed, in ms (LRU policies; Redis'
// estimateObjectIdleTime). The clock has a resolution of one second.
func IdleTime(o *Object, now int64) int64 {
	clock := LRUClock(now)
	if clock >= o.LRU {
		return int64(clock-o.LRU) * 1000
	}
	return int64(clock+(lruClockMask-o.LRU)) * 1000
}

// Frequency is o's LFU counter, decayed to now (LFU policies).
func (ks *Keyspace) Frequency(o *Object, now int64) int {
	return int(ks.lfuDecayed(o, now))
}
