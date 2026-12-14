package compat

func init() {
	add("ttl basics",
		"TTL nokey", "PTTL nokey", "EXPIRETIME nokey", "PEXPIRETIME nokey", "SET k v", "TTL k", "PTTL k",
		"EXPIRETIME k", "EXPIRE k 100", "TTL k", "~near=50 PTTL k", "PEXPIRE k 100500", "~near=1 TTL k", "PEXPIRE k 100499", "TTL k",
		"EXPIREAT k 4102444800", "EXPIRETIME k", "PEXPIRETIME k", "PEXPIREAT k 4102444800499", "EXPIRETIME k",
		"PEXPIREAT k 4102444800500", "EXPIRETIME k", "PERSIST k", "PERSIST k", "TTL k", "PERSIST nokey",
		"EXPIRE nokey 10", "TTL", "TTL a b", "EXPIRE k",
	)
	add("expire in the past deletes",
		"SET k v", "EXPIRE k -1", "EXISTS k", "SET k v", "EXPIRE k 0", "EXISTS k", "SET k v", "PEXPIREAT k 1",
		"EXISTS k", "SET k v", "EXPIREAT k 0", "GET k",
	)
	add("expire flags",
		"SET k v", "EXPIRE k 100 XX", "EXPIRE k 100 GT", "TTL k", "EXPIRE k 100 LT", "TTL k", "EXPIRE k 200 NX",
		"EXPIRE k 50 GT", "EXPIRE k 200 GT", "TTL k", "EXPIRE k 300 LT", "EXPIRE k 150 LT", "TTL k", "EXPIRE k 99 XX",
		"TTL k", "EXPIRE k 100 nx xx", "EXPIRE k 100 gt lt", "EXPIRE k 100 nx gt", "EXPIRE k 100 lt nx", "EXPIRE k 100 foo",
		"EXPIRE k abc foo", "EXPIRE k abc", "EXPIRE k 1.5", "EXPIRE k 100 GT GT", "EXPIRE nokey 100 XX",
	)
	add("expire overflow",
		"SET k v", "EXPIRE k 9223372036854775807", "PEXPIRE k 9223372036854775807", "EXPIREAT k -9223372036854775808",
		"EXPIREAT k 9223372036854775", "EXPIREAT k 9223372036854776", "PEXPIREAT k 9223372036854775807", "PEXPIRETIME k",
		"EXPIRE k -9223372036854775", "EXISTS k",
	)
	add("set and rename keep or drop ttl",
		"SET k v EX 100", "SET k v2", "TTL k", "SET k v EX 100", "APPEND k x", "INCRBYFLOAT n 1", "TTL k",
	)
}
