package compat

// CLIENT LIST and CLIENT INFO carry addresses, ids and ages, so only the
// replies that do not depend on the connection are compared.
func init() {
	add("client name",
		"CLIENT GETNAME", "CLIENT SETNAME app", "CLIENT GETNAME", "CLIENT SETNAME \"a b\"", "CLIENT SETNAME \"a\\nb\"",
		"CLIENT SETNAME", "CLIENT SETNAME a b", "CLIENT SETNAME \"\"", "CLIENT GETNAME", "CLIENT GETNAME x",
		"CLIENT SETINFO lib-name mylib", "CLIENT SETINFO LIB-VER 1.0", "CLIENT SETINFO lib-name \"a b\"",
		"CLIENT SETINFO lib-ver \"a b\"", "CLIENT SETINFO foo bar", "CLIENT SETINFO lib-name",
		"~any CLIENT ID", "CLIENT ID x", "CLIENT", "CLIENT FOO", "~any CLIENT INFO", "CLIENT INFO x",
	)
	add("client list",
		"~any CLIENT LIST", "~any CLIENT LIST TYPE normal", "CLIENT LIST TYPE replica", "CLIENT LIST TYPE master",
		"CLIENT LIST TYPE foo", "CLIENT LIST TYPE", "CLIENT LIST ID", "CLIENT LIST ID 0", "CLIENT LIST ID -1", "CLIENT LIST ID x",
		"CLIENT LIST ID 1 x", "CLIENT LIST ID 999999", "CLIENT LIST foo", "CLIENT LIST TYPE normal ID 1",
	)
	add("client kill",
		"CLIENT KILL", "CLIENT KILL 1.2.3.4:5", "CLIENT KILL ID 0", "CLIENT KILL ID -1", "CLIENT KILL ID x",
		"CLIENT KILL ID 999999", "CLIENT KILL TYPE foo", "CLIENT KILL TYPE replica", "CLIENT KILL USER bob",
		"CLIENT KILL SKIPME maybe", "CLIENT KILL MAXAGE x", "CLIENT KILL ID 1 SKIPME", "CLIENT KILL FOO bar",
		"CLIENT KILL ADDR 1.2.3.4:5", "CLIENT KILL LADDR 1.2.3.4:5", "CLIENT KILL MAXAGE 100000",
		"CLIENT KILL ID 999999 TYPE normal USER default SKIPME yes",
	)
	add("client config",
		"~pairs CONFIG GET maxclients", "~pairs CONFIG GET timeout", "CONFIG SET maxclients 0",
		"CONFIG SET timeout -1", "CONFIG SET timeout x", "CONFIG SET timeout 0",
	)
}
