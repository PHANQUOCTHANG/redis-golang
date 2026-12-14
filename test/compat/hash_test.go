package compat

import "fmt"

func init() {
	add("hset hget hdel",
		"HSET h f1 v1 f2 v2", "HSET h f1 x f3 v3", "HGET h f1", "HGET h nofield", "HGET nokey f", "HSET h f",
		"HSET h f1 v1 f2", "HSET h", "HMSET h a 1 b 2", "HMSET h a", "HMGET h a f1 nofield", "HMGET nokey a b",
		"HLEN h", "HLEN nokey", "HEXISTS h a", "HEXISTS h nofield", "HEXISTS nokey a", "HSTRLEN h f3",
		"HSTRLEN h nofield", "HSTRLEN nokey f", "HDEL h a nofield a", "HDEL h nofield", "HDEL nokey f",
		"~pairs HGETALL h", "HDEL h b f1 f2 f3", "EXISTS h", "HGETALL nokey", "HKEYS nokey", "HVALS nokey",
		`HSET bin "\x00k" "v\r\n"`, `HGET bin "\x00k"`,
	)
	add("hsetnx",
		"HSETNX h f v", "HSETNX h f w", "HGET h f", "HSETNX h", "HSETNX h f", "HSETNX h f v x",
	)
	add("hgetall hkeys hvals",
		"HSET h a 1 b 2 c 3", "~pairs HGETALL h", "~sort HKEYS h", "~sort HVALS h", "HSET h b 20", "~pairs HGETALL h",
		"HGETALL", "HKEYS h x",
	)
	add("hincrby",
		"HINCRBY h n 5", "HINCRBY h n -10", "HGET h n", "HINCRBY h n x", "HINCRBY h n 1.5", "HSET h s abc",
		"HINCRBY h s 1", "HSET h big 9223372036854775807", "HINCRBY h big 1", "HINCRBY h big 0",
		"HSET h small -9223372036854775808", "HINCRBY h small -1", "HINCRBY h small 1", "HSET h sp \" 1\"",
		"HINCRBY h sp 1", "HINCRBY nokey2 f x", "EXISTS nokey2", "HINCRBY h n 99999999999999999999",
	)
	add("hincrbyfloat",
		"HINCRBYFLOAT h f 10.5", "HINCRBYFLOAT h f 0.1", "HINCRBYFLOAT h f -5", "HINCRBYFLOAT h f 5.0e3",
		"HGET h f", "HINCRBYFLOAT h f x", "HINCRBYFLOAT h f inf", "HINCRBYFLOAT h f -infinity", "HINCRBYFLOAT h f nan",
		"HSET h s abc", "HINCRBYFLOAT h s 1", "HSET h i inf", "HINCRBYFLOAT h i 1", "HSET h n 3",
		"HINCRBYFLOAT h n 1", "HINCRBYFLOAT h z 1.23456789012345678901234", "HINCRBYFLOAT nokey2 f inf",
		"EXISTS nokey2",
	)
	add("hash wrong type and ttl",
		"SET s v", "HSET s f v", "HMSET s f v", "HSETNX s f v", "HGET s f", "HMGET s f", "HDEL s f", "HLEN s",
		"HSTRLEN s f", "HEXISTS s f", "HGETALL s", "HKEYS s", "HVALS s", "HINCRBY s f 1", "HINCRBYFLOAT s f 1",
		"HSET h f v", "GET h", "LPUSH h x", "TYPE h", "~scan TYPE hash", "EXPIRE h 100", "HSET h g w", "TTL h",
		"HDEL h f g", "TTL h", "HSET gone f v", "PEXPIREAT gone 1", "HGET gone f", "HLEN gone", "HSET gone f v",
		"TTL gone",
	)
	many := "HSET big"
	for i := range 300 {
		many += fmt.Sprintf(" f%d %d", i, i)
	}
	add("hash many fields", many, "HLEN big", "HGET big f150", "~pairs HGETALL big", "~sort HKEYS big",
		"HDEL big f0 f1 f2", "HLEN big",
	)
}
