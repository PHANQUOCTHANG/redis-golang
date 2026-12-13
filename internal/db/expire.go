package db

import "time"

// Active expiration, after Redis' activeExpireCycle.
//
// Lazy expiration alone never frees a key that nobody reads again. So the
// executor's cron calls ActiveExpireCycle ten times a second: it samples
// keys that have a TTL, deletes those already expired, and keeps sampling a
// database while the sample says that many of its keys are expired. A time
// budget bounds each cycle, so a burst of expiring keys is spread over
// several cycles instead of blocking every client.
//
// There is deliberately no timer per key: millions of timers would cost far
// more memory and scheduling than sampling.

const (
	// ExpireSampleSize keys with a TTL are checked per round.
	ExpireSampleSize = 20
	// expireAcceptableStale: keep sampling a database while more than this
	// percentage of the sampled keys were expired.
	expireAcceptableStale = 10
)

// expireSample checks up to n keys with a TTL and deletes the expired ones.
func (d *DB) expireSample(now int64, n int, buf []string) (sampled, expired int, _ []string) {
	buf = d.expires.Sample(buf[:0], n)
	for _, k := range buf {
		if d.expireIfNeeded([]byte(k), now) {
			expired++
		}
	}
	return len(buf), expired, buf
}

// ActiveExpireCycle deletes expired keys, spending at most about budget.
// The next cycle resumes at the database where this one stopped, so every
// database gets its turn. It returns the number of keys deleted.
func (ks *Keyspace) ActiveExpireCycle(now int64, budget time.Duration) int {
	start := time.Now()
	total := 0
	for range ks.dbs {
		d := ks.dbs[ks.expireCursor]
		for d.ExpiresLen() > 0 {
			var sampled, expired int
			sampled, expired, ks.sampleBuf = d.expireSample(now, ExpireSampleSize, ks.sampleBuf)
			total += expired
			if time.Since(start) > budget {
				return total // out of time: resume in this database
			}
			if expired*100 <= sampled*expireAcceptableStale {
				break // few expired keys left here: move on
			}
		}
		ks.expireCursor = (ks.expireCursor + 1) % len(ks.dbs)
	}
	return total
}
