package command

import "math"

// MEMORY USAGE and MEMORY HELP. The sizes are estimates of the Go heap
// taken by a key (see internal/db/memory.go), not Redis' allocator figures,
// so they differ from a real Redis for the same data.

func registerMemory(r *Registry) {
	ro := FlagReadOnly
	r.Register(&Command{
		Name: "memory", Arity: -2,
		Subcommands: map[string]*Command{
			"usage": {Name: "usage", Arity: -3, Flags: ro, Handler: memoryUsage, FirstKey: 2, LastKey: 2, Step: 1},
			"help":  {Name: "help", Arity: 2, Flags: ro | FlagLoading | FlagStale, Handler: memoryHelp},
		},
	})
}

// memoryUsageSamples is Redis' default: 5 elements of a container are
// measured and the rest extrapolated.
const memoryUsageSamples = 5

// MEMORY USAGE key [SAMPLES count]: bytes, or nil if the key does not
// exist. SAMPLES 0 measures every element.
func memoryUsage(c *Ctx, args [][]byte) {
	samples := int64(memoryUsageSamples)
	for j := 3; j < len(args); j++ {
		if !equalFold(args[j], "samples") || j+1 >= len(args) {
			c.Reply.Error(ErrSyntax)
			return
		}
		n, ok := ParseInt(args[j+1])
		if !ok {
			c.Reply.Error(ErrNotInteger)
			return
		}
		if n < 0 {
			c.Reply.Error(ErrSyntax)
			return
		}
		samples = n
		j++
	}
	if samples == 0 || samples > math.MaxInt32 {
		samples = 0 // every element
	}
	size, ok := c.DB.MemoryUsage(args[2], int(samples), c.Now)
	if !ok {
		c.Reply.NullBulk()
		return
	}
	c.Reply.Integer(size)
}

func memoryHelp(c *Ctx, _ [][]byte) {
	lines := []string{
		"MEMORY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
		"USAGE <key> [SAMPLES <count>]",
		"    Return memory in bytes used by <key> and its value. Nested values are",
		"    sampled up to <count> times (default: 5, 0 means sample all).",
		"HELP",
		"    Print this help.",
	}
	c.Reply.ArrayHeader(len(lines))
	for _, l := range lines {
		c.Reply.SimpleString(l)
	}
}
