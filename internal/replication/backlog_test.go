package replication

import (
	"bytes"
	"math/rand/v2"
	"testing"
)

// The backlog must agree with the whole stream kept in memory, for any
// sizes of writes, wrapped or not.
func TestBacklogMatchesTheStream(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for _, size := range []int{1, 7, 64} {
		const start = 101
		b := NewBacklog(size, start)
		var all []byte
		for range 500 {
			p := make([]byte, rng.IntN(2*size+2))
			for i := range p {
				p[i] = byte(rng.Uint32())
			}
			b.Write(p)
			all = append(all, p...)
			if want := int64(start + len(all)); b.Next() != want {
				t.Fatalf("Next = %d, want %d", b.Next(), want)
			}
			if want := min(len(all), size); b.Len() != want {
				t.Fatalf("Len = %d, want %d", b.Len(), want)
			}
			for off := b.First(); off <= b.Next(); off++ {
				got, ok := b.Since(off)
				if !ok || !bytes.Equal(got, all[off-start:]) {
					t.Fatalf("size %d: Since(%d) = %q, %v, want %q", size, off, got, ok, all[off-start:])
				}
			}
			if _, ok := b.Since(b.First() - 1); ok {
				t.Fatal("an overwritten offset was accepted")
			}
			if _, ok := b.Since(b.Next() + 1); ok {
				t.Fatal("a future offset was accepted")
			}
		}
	}
}
