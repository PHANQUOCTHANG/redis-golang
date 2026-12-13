package command

import (
	"fmt"
	"strconv"
	"testing"

	"strings"

	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

// The SCAN guarantee: a key that exists from the start to the end of the
// iteration is returned, exactly once, even if other keys are added and
// deleted meanwhile.
func TestScanGuarantee(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	for i := range 1000 {
		run(t, r, c, "SET", "stable:"+strconv.Itoa(i), "v")
		run(t, r, c, "SET", "churn:"+strconv.Itoa(i), "v")
	}
	seen := map[string]int{}
	cursor, step := "0", 0
	for {
		v := runValue(t, r, c, "SCAN", cursor, "COUNT", "37")
		cursor = string(v.Array[0].Str)
		for _, k := range v.Array[1].Array {
			seen[string(k.Str)]++
		}
		// Write while iterating.
		run(t, r, c, "DEL", "churn:"+strconv.Itoa(step))
		run(t, r, c, "SET", "new:"+strconv.Itoa(step), "v")
		step++
		if cursor == "0" {
			break
		}
	}
	for i := range 1000 {
		k := "stable:" + strconv.Itoa(i)
		if seen[k] != 1 {
			t.Fatalf("%s returned %d times", k, seen[k])
		}
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("%s returned %d times", k, n)
		}
	}
}

// Each connection has its own SCAN; another client's SCAN 0 does not reset it.
func TestScanPerClient(t *testing.T) {
	r := Builtin()
	a := newTestCtx(1)
	for i := range 30 {
		run(t, r, a, "SET", fmt.Sprint("k", i), "v")
	}
	b := &Ctx{Client: NewClient(2), Keyspace: a.Keyspace, DB: a.DB, Now: a.Now}
	va := runValue(t, r, a, "SCAN", "0", "COUNT", "10")
	runValue(t, r, b, "SCAN", "0", "COUNT", "5")
	va2 := runValue(t, r, a, "SCAN", string(va.Array[0].Str), "COUNT", "100")
	if n := len(va.Array[1].Array) + len(va2.Array[1].Array); n != 30 {
		t.Fatalf("client a saw %d keys, want 30", n)
	}
}

func runValue(t *testing.T, r *Registry, c *Ctx, args ...string) resp.Value {
	t.Helper()
	run(t, r, c, args...)
	v, err := resp.NewReader(strings.NewReader(string(c.Reply.Bytes()))).ReadValue()
	if err != nil {
		t.Fatal(err)
	}
	return v
}
