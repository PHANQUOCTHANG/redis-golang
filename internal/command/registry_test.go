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
	noop := func(*Client, [][]byte) {}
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
