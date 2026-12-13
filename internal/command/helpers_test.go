package command

import "github.com/PHANQUOCTHANG/redis-golang/internal/db"

// testNow is the fixed logical time of handler unit tests (2026-01-01 UTC).
const testNow int64 = 1767225600000

func newTestCtx(id uint64) *Ctx {
	ks := db.NewKeyspace(16)
	return &Ctx{Client: NewClient(id), Keyspace: ks, DB: ks.DB(0), Now: testNow}
}
