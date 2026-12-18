package command

import (
	"strings"
	"testing"
)

func argv(s ...string) [][]byte {
	out := make([][]byte, len(s))
	for i, a := range s {
		out[i] = []byte(a)
	}
	return out
}

func testRegistry() *Registry {
	r := NewRegistry()
	noop := func(*Ctx, [][]byte) {}
	r.Register(&Command{Name: "get", Arity: 2, Handler: noop})
	r.Register(&Command{Name: "del", Arity: -2, Handler: noop})
	r.Register(&Command{Name: "config", Arity: -2, Handler: noop, Subcommands: map[string]*Command{
		"get": {Name: "get", Arity: -3, Handler: noop},
	}})
	return r
}

func TestResolve(t *testing.T) {
	r := testRegistry()
	tests := []struct {
		args     []string
		wantName string
		wantErr  string
	}{
		{[]string{"GET", "k"}, "get", ""},
		{[]string{"gEt", "k"}, "get", ""},
		{[]string{"get"}, "", "ERR wrong number of arguments for 'get' command"},
		{[]string{"get", "a", "b"}, "", "ERR wrong number of arguments for 'get' command"},
		{[]string{"del", "a", "b", "c"}, "del", ""},
		{[]string{"del"}, "", "ERR wrong number of arguments for 'del' command"},
		{[]string{"config", "GET", "port"}, "config|get", ""},
		{[]string{"config", "get"}, "", "ERR wrong number of arguments for 'config|get' command"},
		{[]string{"config"}, "", "ERR wrong number of arguments for 'config' command"},
		{[]string{"config", "nope"}, "", "ERR unknown subcommand 'nope'. Try CONFIG HELP."},
		{[]string{"nope", "x"}, "", "ERR unknown command 'nope', with args beginning with: 'x' "},
		{[]string{strings.Repeat("g", 100)}, "", "ERR unknown command '" + strings.Repeat("g", 100) + "', with args beginning with: "},
	}
	for _, tt := range tests {
		cmd, errMsg := r.Resolve(argv(tt.args...))
		if errMsg != tt.wantErr {
			t.Errorf("%q: err = %q, want %q", tt.args, errMsg, tt.wantErr)
			continue
		}
		if tt.wantErr == "" && cmd.FullName() != tt.wantName {
			t.Errorf("%q: resolved %q, want %q", tt.args, cmd.FullName(), tt.wantName)
		}
	}
}

// Redis caps the echoed arguments at 128 bytes, quotes included.
func TestUnknownCommandArgsCapped(t *testing.T) {
	args := argv("nope", strings.Repeat("a", 60), strings.Repeat("b", 60), strings.Repeat("c", 60))
	got := unknownCommandError(args)
	want := "ERR unknown command 'nope', with args beginning with: '" + strings.Repeat("a", 60) + "' '" +
		strings.Repeat("b", 60) + "' '" + strings.Repeat("c", 2) + "' "
	if got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
}

func TestRegisterDuplicatePanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	r := testRegistry()
	r.Register(&Command{Name: "get", Arity: 2})
}

func TestLookupDoesNotAllocate(t *testing.T) {
	r := testRegistry()
	name := []byte("GET")
	if n := testing.AllocsPerRun(100, func() { _ = lookup(r.cmds, name) }); n != 0 {
		t.Fatalf("allocs = %v", n)
	}
}

func TestCommandKeys(t *testing.T) {
	tests := []struct {
		cmd  Command
		args []string
		want []string
	}{
		{Command{FirstKey: 1, LastKey: 1, Step: 1}, []string{"get", "k"}, []string{"k"}},
		{Command{FirstKey: 1, LastKey: -1, Step: 1}, []string{"del", "a", "b", "c"}, []string{"a", "b", "c"}},
		{Command{FirstKey: 1, LastKey: -1, Step: 2}, []string{"mset", "a", "1", "b", "2"}, []string{"a", "b"}},
		{Command{FirstKey: 1, LastKey: 2, Step: 1}, []string{"rename", "a", "b"}, []string{"a", "b"}},
		{Command{FirstKey: 1, LastKey: -2, Step: 1}, []string{"blpop", "a", "b", "0"}, []string{"a", "b"}},
		{Command{}, []string{"ping"}, nil},
	}
	for _, tt := range tests {
		got := tt.cmd.Keys(argv(tt.args...))
		var gs []string
		for _, k := range got {
			gs = append(gs, string(k))
		}
		if strings.Join(gs, ",") != strings.Join(tt.want, ",") {
			t.Errorf("%q: keys = %q, want %q", tt.args, gs, tt.want)
		}
	}
}

func TestFlagNames(t *testing.T) {
	got := (FlagWrite | FlagDenyOOM | FlagFast).Names()
	if strings.Join(got, ",") != "write,denyoom,fast" {
		t.Fatalf("got %v", got)
	}
}

// Every registered command must have a coherent definition.
func TestBuiltinTableIsCoherent(t *testing.T) {
	check := func(cmd *Command) {
		if cmd.Name != strings.ToLower(cmd.Name) {
			t.Errorf("%s: name must be lowercase", cmd.Name)
		}
		if cmd.Arity == 0 {
			t.Errorf("%s: arity 0", cmd.FullName())
		}
		if cmd.Handler == nil && cmd.Subcommands == nil { // a container only dispatches
			t.Errorf("%s: no handler", cmd.FullName())
		}
		if cmd.Flags&FlagWrite != 0 && cmd.Flags&FlagReadOnly != 0 {
			t.Errorf("%s: both write and readonly", cmd.FullName())
		}
		if cmd.FirstKey > 0 && (cmd.Step <= 0 || cmd.LastKey == 0) {
			t.Errorf("%s: incomplete key spec", cmd.FullName())
		}
		if cmd.FirstKey == 0 && (cmd.LastKey != 0 || cmd.Step != 0) {
			t.Errorf("%s: key spec without first key", cmd.FullName())
		}
		if (cmd.Flags&(FlagWrite|FlagReadOnly) != 0) && cmd.FirstKey == 0 && cmd.parent == nil && !keylessDataCommands[cmd.Name] {
			t.Errorf("%s: data command without key spec", cmd.FullName())
		}
	}
	for _, cmd := range Builtin().All() {
		check(cmd)
		for _, sub := range cmd.Subcommands {
			check(sub)
		}
	}
}

// Data commands that legitimately take no key argument.
var keylessDataCommands = map[string]bool{
	"keys": true, "scan": true, "dbsize": true, "randomkey": true,
	"flushdb": true, "flushall": true,
}
