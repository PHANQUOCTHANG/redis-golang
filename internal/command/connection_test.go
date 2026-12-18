package command

import (
	"strconv"
	"strings"
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/resp"
)

// run resolves and executes one command like the executor does, and returns
// the decoded reply.
func run(t *testing.T, r *Registry, c *Ctx, args ...string) string {
	t.Helper()
	c.Reply.Reset(0)
	cmd, errMsg := r.Resolve(argv(args...))
	if cmd == nil {
		c.Reply.Error(errMsg)
	} else {
		cmd.Handler(c, argv(args...))
	}
	v, err := resp.NewReader(strings.NewReader(string(c.Reply.Bytes()))).ReadValue()
	if err != nil {
		t.Fatalf("%q: bad reply %q: %v", args, c.Reply.Bytes(), err)
	}
	return v.String()
}

// Expected replies were captured from Redis 7.4.
func TestConnectionCommands(t *testing.T) {
	r := Builtin()
	helloReply := `["server" "redis" "version" "` + RedisVersion + `" "proto" :2 "id" :7 "mode" "standalone" "role" "master" "modules" []]`
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"PING"}, "+PONG"},
		{[]string{"PING", "hi"}, `"hi"`},
		{[]string{"ECHO", "x"}, `"x"`},
		{[]string{"ECHO", ""}, `""`},
		{[]string{"ECHO"}, "-ERR wrong number of arguments for 'echo' command"},
		{[]string{"ECHO", "x", "y"}, "-ERR wrong number of arguments for 'echo' command"},
		{[]string{"HELLO"}, helloReply},
		{[]string{"HELLO", "2"}, helloReply},
		{[]string{"HELLO", "x"}, "-ERR Protocol version is not an integer or out of range"},
		{[]string{"HELLO", "1"}, "-NOPROTO unsupported protocol version"},
		{[]string{"HELLO", "3"}, `%["server" "redis" "version" "` + RedisVersion + `" "proto" :3 "id" :7 "mode" "standalone" "role" "master" "modules" []]`},
		{[]string{"HELLO", "3", "AUTH", "default", "pw", "SETNAME", "x"}, `%["server" "redis" "version" "` + RedisVersion + `" "proto" :3 "id" :7 "mode" "standalone" "role" "master" "modules" []]`},
		{[]string{"HELLO", "4"}, "-NOPROTO unsupported protocol version"},
		{[]string{"HELLO", "2", "BOGUS"}, "-ERR Syntax error in HELLO option 'BOGUS'"},
		{[]string{"HELLO", "2", "AUTH", "default"}, "-ERR Syntax error in HELLO option 'AUTH'"},
		{[]string{"HELLO", "2", "SETNAME"}, "-ERR Syntax error in HELLO option 'SETNAME'"},
		{[]string{"HELLO", "2", "AUTH", "bob", "pw"}, "-WRONGPASS invalid username-password pair or user is disabled."},
		{[]string{"HELLO", "2", "AUTH", "default", "pw"}, helloReply},
		{[]string{"HELLO", "2", "SETNAME", "a b"}, "-ERR Client names cannot contain spaces, newlines or special characters."},
		{[]string{"COMMAND", "DOCS"}, "[]"},
		{[]string{"COMMAND", "DOCS", "get"}, "[]"},
		{[]string{"COMMAND", "COUNT", "x"}, "-ERR wrong number of arguments for 'command|count' command"},
		{[]string{"COMMAND", "nope"}, "-ERR unknown subcommand 'nope'. Try COMMAND HELP."},
	}
	for _, tt := range tests {
		c := newTestCtx(7)
		if got := run(t, r, c, tt.args...); got != tt.want {
			t.Errorf("%q\n got  %s\n want %s", tt.args, got, tt.want)
		}
	}
}

func TestHelloSetName(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	run(t, r, c, "HELLO", "2", "AUTH", "default", "x", "SETNAME", "worker-1")
	if c.Name != "worker-1" {
		t.Fatalf("name = %q", c.Name)
	}
	// A rejected name leaves the old one in place.
	run(t, r, c, "HELLO", "2", "SETNAME", "bad\nname")
	if c.Name != "worker-1" {
		t.Fatalf("name changed to %q", c.Name)
	}
}

func TestQuit(t *testing.T) {
	c := newTestCtx(1)
	if got := run(t, Builtin(), c, "QUIT"); got != "+OK" {
		t.Fatalf("got %s", got)
	}
	if !c.CloseAfterReply {
		t.Fatal("QUIT must close the connection")
	}
}

func TestCommandIntrospection(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"COMMAND", "INFO", "ping"}, `[["ping" :-1 [+fast] :0 :0 :0 [] [] [] []]]`},
		{[]string{"COMMAND", "INFO", "nope"}, `[$nil]`},
		{[]string{"COMMAND", "GETKEYS", "ping"}, "-ERR The command has no key arguments"},
		{[]string{"COMMAND", "GETKEYS", "nope", "x"}, "-ERR Invalid command specified"},
		{[]string{"COMMAND", "GETKEYS", "echo", "a", "b"}, "-ERR Invalid number of arguments specified for command"},
	}
	for _, tt := range tests {
		if got := run(t, r, c, tt.args...); got != tt.want {
			t.Errorf("%q\n got  %s\n want %s", tt.args, got, tt.want)
		}
	}
	// COMMAND lists every command, and its subcommands are nested.
	got := run(t, r, c, "COMMAND")
	if !strings.Contains(got, `"command|getkeys"`) || !strings.Contains(got, `"hello"`) {
		t.Fatalf("COMMAND output incomplete: %s", got)
	}
}

func TestSelect(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	tests := []struct{ arg, want string }{
		{"3", "+OK"}, {"15", "+OK"}, {"16", "-ERR DB index is out of range"},
		{"-1", "-ERR DB index is out of range"}, {"x", "-ERR value is not an integer or out of range"},
		{"01", "-ERR value is not an integer or out of range"},
		{"99999999999", "-ERR value is out of range, value must between -2147483648 and 2147483647"},
	}
	for _, tt := range tests {
		if got := run(t, r, c, "SELECT", tt.arg); got != tt.want {
			t.Errorf("SELECT %s = %s, want %s", tt.arg, got, tt.want)
		}
	}
	if c.Client.DB != 15 || c.DB.ID != 15 {
		t.Fatalf("selected db = %d / %d, want 15", c.Client.DB, c.DB.ID)
	}
}

func TestCommandCount(t *testing.T) {
	r := Builtin()
	if got, want := run(t, r, newTestCtx(1), "COMMAND", "COUNT"), ":"+strconv.Itoa(r.Len()); got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}
