package command

// Builtin returns a table with every command the server implements.
func Builtin() *Registry {
	r := NewRegistry()
	registerConnection(r)
	registerServer(r)
	registerString(r)
	registerExpire(r)
	registerKeys(r)
	registerList(r)
	registerBlocking(r)
	registerHash(r)
	registerSet(r)
	registerZSet(r)
	registerScan(r)
	registerMemory(r)
	registerObject(r)
	return r
}
