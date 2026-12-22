// Package command holds the command table and the command handlers.
// Handlers only know the Client (and, from phase 1, the keyspace); they never
// touch the network, so they can be tested without a socket.
package command

import (
	"slices"
	"strings"
)

// Handler runs a command. args[0] is the command name as the client sent it.
// The arity is already checked when a handler runs.
type Handler func(c *Ctx, args [][]byte)

// Flags describe how a command behaves. The dispatcher uses them to decide
// what a command may do in the current state (loading, OOM, MULTI, replica).
type Flags uint32

const (
	FlagWrite    Flags = 1 << iota // may modify the dataset
	FlagReadOnly                   // reads data, never modifies it
	FlagDenyOOM                    // may grow memory: refused when over maxmemory
	FlagAdmin                      // administrative (SAVE, SHUTDOWN, CONFIG ...)
	FlagPubSub                     // pub/sub related
	FlagNoScript                   // not allowed in scripts
	FlagLoading                    // allowed while the dataset is loading
	FlagStale                      // allowed on a replica with stale data
	FlagFast                       // O(1) or O(log N); never blocks for long
	FlagBlocking                   // may block the client (BLPOP ...)
	FlagNoAuth                     // allowed before the client authenticated
	FlagNoMulti                    // refused inside MULTI
)

var flagNames = []struct {
	flag Flags
	name string
}{
	{FlagWrite, "write"}, {FlagReadOnly, "readonly"}, {FlagDenyOOM, "denyoom"},
	{FlagAdmin, "admin"}, {FlagPubSub, "pubsub"}, {FlagNoScript, "noscript"},
	{FlagLoading, "loading"}, {FlagStale, "stale"}, {FlagFast, "fast"},
	{FlagBlocking, "blocking"}, {FlagNoAuth, "no_auth"}, {FlagNoMulti, "no_multi"},
}

// Names returns the flag names as COMMAND INFO prints them.
func (f Flags) Names() []string {
	var out []string
	for _, fn := range flagNames {
		if f&fn.flag != 0 {
			out = append(out, fn.name)
		}
	}
	return out
}

// Command describes one command or subcommand.
type Command struct {
	// Name is lowercase, e.g. "get", or "docs" for COMMAND DOCS.
	Name string
	// Arity counts the command name (and the subcommand name, for a
	// subcommand). Positive: exactly Arity arguments. Negative: at least -Arity.
	Arity   int
	Flags   Flags
	Handler Handler

	// Key positions, as in Redis' legacy key spec: keys are at FirstKey,
	// FirstKey+Step, ... up to LastKey. FirstKey 0 means no keys; LastKey -1
	// means the last argument, -2 the one before it.
	FirstKey, LastKey, Step int

	// Subcommands makes this a container command (COMMAND, CONFIG, CLIENT).
	// It is keyed by lowercase name.
	Subcommands map[string]*Command

	parent *Command
}

// Keys returns the key arguments of args (a full command line). The
// dispatcher will use it for WATCH, propagation and blocking.
func (c *Command) Keys(args [][]byte) [][]byte {
	if c.FirstKey <= 0 || c.FirstKey >= len(args) {
		return nil
	}
	last := c.LastKey
	if last < 0 {
		last = len(args) + last
	}
	last = min(last, len(args)-1)
	step := max(c.Step, 1)
	var keys [][]byte
	for i := c.FirstKey; i <= last; i += step {
		keys = append(keys, args[i])
	}
	return keys
}

// FullName is the name Redis uses in error messages: "get", "command|docs".
func (c *Command) FullName() string {
	if c.parent != nil {
		return c.parent.Name + "|" + c.Name
	}
	return c.Name
}

func (c *Command) arityOK(argc int) bool {
	if c.Arity >= 0 {
		return argc == c.Arity
	}
	return argc >= -c.Arity
}

// Registry is the command table.
type Registry struct {
	cmds map[string]*Command
}

// NewRegistry returns an empty table.
func NewRegistry() *Registry {
	return &Registry{cmds: make(map[string]*Command)}
}

// Register adds cmd and its subcommands. It panics on a duplicate name,
// which is a programming error.
func (r *Registry) Register(cmd *Command) {
	if _, dup := r.cmds[cmd.Name]; dup {
		panic("command registered twice: " + cmd.Name)
	}
	for _, sub := range cmd.Subcommands {
		sub.parent = cmd
	}
	r.cmds[cmd.Name] = cmd
}

// Len returns the number of top-level commands.
func (r *Registry) Len() int { return len(r.cmds) }

// Lookup returns the top-level command with that name (any case), or nil.
func (r *Registry) Lookup(name []byte) *Command { return lookup(r.cmds, name) }

// All returns the top-level commands sorted by name.
func (r *Registry) All() []*Command {
	out := make([]*Command, 0, len(r.cmds))
	for _, c := range r.cmds {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b *Command) int { return strings.Compare(a.Name, b.Name) })
	return out
}

// maxNameLen is longer than any command name; longer input cannot match.
const maxNameLen = 32

func lookup(m map[string]*Command, name []byte) *Command {
	if len(name) > maxNameLen {
		return nil
	}
	var buf [maxNameLen]byte
	lower := buf[:len(name)]
	for i, c := range name {
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		lower[i] = c
	}
	return m[string(lower)] // no allocation: the compiler optimizes map[string(bytes)]
}

// Resolve finds the command for args and checks its arity. On failure it
// returns the error reply Redis would send, word for word.
func (r *Registry) Resolve(args [][]byte) (*Command, string) {
	cmd := lookup(r.cmds, args[0])
	if cmd == nil {
		return nil, unknownCommandError(args)
	}
	if cmd.Subcommands != nil && len(args) >= 2 {
		sub := lookup(cmd.Subcommands, args[1])
		if sub == nil {
			return nil, "ERR unknown subcommand '" + truncate(string(args[1]), 128) +
				"'. Try " + strings.ToUpper(string(args[0])) + " HELP."
		}
		cmd = sub
	}
	if !cmd.arityOK(len(args)) {
		return nil, WrongArityError(cmd.FullName())
	}
	return cmd, ""
}

// WrongArityError is the reply for a wrong number of arguments.
func WrongArityError(fullName string) string {
	return "ERR wrong number of arguments for '" + fullName + "' command"
}

// unknownCommandError reproduces Redis 7: the name and the first arguments,
// quoted, are capped at 128 bytes.
func unknownCommandError(args [][]byte) string {
	var b strings.Builder
	b.WriteString("ERR unknown command '")
	b.WriteString(truncate(string(args[0]), 128))
	b.WriteString("', with args beginning with: ")
	var shown int
	for _, a := range args[1:] {
		if shown >= 128 {
			break
		}
		s := truncate(string(a), 128-shown)
		b.WriteString("'")
		b.WriteString(s)
		b.WriteString("' ")
		shown += len(s) + 3
	}
	return b.String()
}

// truncate caps s at n bytes, and at its first NUL byte: Redis formats
// these messages with printf's %s.
func truncate(s string, n int) string {
	if i := strings.IndexByte(s, 0); i >= 0 {
		s = s[:i]
	}
	if len(s) > n {
		return s[:n]
	}
	return s
}
