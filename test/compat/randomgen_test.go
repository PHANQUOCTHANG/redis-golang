package compat

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Random commands are described by templates:
//
//	WORD        sent as it is
//	{name}      a random value of that kind, see (*gen).value
//	(a|b)       one of the alternatives
//	[a|b]       nothing, or one of the alternatives
//	<a b>       "a b" one to three times
//
// A line may start with a comparison mode:
//
//	~sort ~pairs ~near=N   as in the scripts
//	~shape                 same type and number of elements: the server picks
//	                       the elements at random
//	~scan                  iterate to the end, compare the union
//	~time                  the arguments hold a time to live: only mutate them
//	                       in ways that cannot give a short one, which could
//	                       run out on one server first
//	~fixed                 never mutate (it could block)
//
// Templates come in groups; weight is relative to the other groups, and the
// templates of a group are equally likely.
var randomGroups = []struct {
	weight int
	lines  []string
}{
	{20, []string{ // strings
		"~time SET {str} {val} [EX {ttl}|PX {pttl}|EXAT {at}|PXAT {pat}|KEEPTTL] [NX|XX] [GET]",
		"SET {str} {val}", "SET {num} {int}", "SET {num} {float}", "SET {any} {val}",
		"GET {str}", "GET {num}", "GETDEL {str}", "SETNX {str} {val}", "MGET <{any}>", "MSET <{str} {val}>",
		"MSETNX <{str} {val}>", "APPEND {str} {val}", "STRLEN {str}",
		"~time GETEX {str} [EX {ttl}|PX {pttl}|EXAT {at}|PXAT {pat}|PERSIST]",
		"~time SETEX {str} {ttl} {val}", "~time PSETEX {str} {pttl} {val}",
		"GETRANGE {str} {idx} {idx}", "SETRANGE {str} {offset} {val}",
		"INCR {num}", "DECR {num}", "INCRBY {num} {int}", "DECRBY {num} {int}", "INCRBYFLOAT {num} {float}",
		"INCR {str}", "INCRBYFLOAT {str} {float}",
	}},
	{20, []string{ // lists
		"LPUSH {list} <{elem}>", "RPUSH {list} <{elem}>", "LPUSH {list} <{elem}>", "RPUSH {list} <{elem}>",
		"LPUSHX {list} <{elem}>", "RPUSHX {list} <{elem}>",
		"LPOP {list} [{count}]", "RPOP {list} [{count}]", "LLEN {list}", "LINDEX {list} {idx}",
		"LINSERT {list} (BEFORE|AFTER) {elem} {elem}", "LRANGE {list} {idx} {idx}", "LRANGE {list} 0 -1",
		// Redis truncates LSET's index to 32 bits, so a huge one may write to
		// the wrong element; here it is out of range.
		"~fixed LSET {list} {small} {elem}", "LREM {list} {idx} {elem}", "LTRIM {list} {idx} {idx}",
		"LPOS {list} {elem} [RANK {idx}] [COUNT {count}] [MAXLEN {count}]",
		"LMOVE {list} {list} (LEFT|RIGHT) (LEFT|RIGHT)", "RPOPLPUSH {list} {list}",
	}},
	{2, []string{ // blocking: the timeout is short, and 0 would wait for ever
		"~fixed BLPOP <{list}> 0.01", "~fixed BRPOP <{list}> 0.01", "~fixed BRPOPLPUSH {list} {list} 0.01",
		"~fixed BLMOVE {list} {list} (LEFT|RIGHT) (LEFT|RIGHT) 0.01", "~fixed BLPOP {list} (-1|x|nan)",
	}},
	{16, []string{ // hashes
		"HSET {hash} <{field} {val}>", "HSET {hash} <{field} {int}>", "HSET {hash} <{field} {float}>",
		"HMSET {hash} <{field} {val}>", "HSETNX {hash} {field} {val}", "HGET {hash} {field}", "HMGET {hash} <{field}>",
		"HDEL {hash} <{field}>", "HEXISTS {hash} {field}", "HLEN {hash}", "HSTRLEN {hash} {field}",
		"HINCRBY {hash} {field} {int}", "HINCRBYFLOAT {hash} {field} {float}",
		"~pairs HGETALL {hash}", "~sort HKEYS {hash}", "~sort HVALS {hash}",
		"~scan HSCAN {hash} [MATCH {glob}] [COUNT {pos}]", "~scan HSCAN {hash} [MATCH {glob}] NOVALUES",
	}},
	{18, []string{ // sets
		"SADD {set} <{elem}>", "SADD {set} <{elem}>", "SADD {set} <{int}>", "SREM {set} <{elem}>", "SCARD {set}",
		"SISMEMBER {set} {elem}", "SMISMEMBER {set} <{elem}>", "SMOVE {set} {set} {elem}", "~sort SMEMBERS {set}",
		"~sort SINTER <{set}>", "~sort SUNION <{set}>", "~sort SDIFF <{set}>",
		"SINTERSTORE {set} <{set}>", "SUNIONSTORE {set} <{set}>", "SDIFFSTORE {set} <{set}>",
		"~shape SRANDMEMBER {set} [{count}]", "~shape SPOP {set} [{count}]", "~scan SSCAN {set} [MATCH {glob}] [COUNT {pos}]",
	}},
	{26, []string{ // sorted sets
		"ZADD {zset} <{score} {elem}>", "ZADD {zset} <{score} {elem}>", "ZADD {zset} <{score} {elem}>",
		"ZADD {zset} [NX|XX] [GT|LT] [CH] [INCR] <{score} {elem}>", "ZADD {zset} [XX] [GT|LT] [CH] INCR {score} {elem}",
		"ZINCRBY {zset} {score} {elem}", "ZREM {zset} <{elem}>", "ZCARD {zset}", "ZSCORE {zset} {elem}",
		"ZMSCORE {zset} <{elem}>", "ZRANK {zset} {elem} [WITHSCORE]", "ZREVRANK {zset} {elem} [WITHSCORE]",
		"ZCOUNT {zset} {min} {max}", "ZPOPMIN {zset} [{count}]", "ZPOPMAX {zset} [{count}]",
		"ZRANGE {zset} {idx} {idx} [REV] [WITHSCORES]", "ZRANGE {zset} {min} {max} BYSCORE [LIMIT {idx} {idx}] [WITHSCORES]",
		"ZRANGE {zset} {max} {min} BYSCORE REV [LIMIT {idx} {idx}] [WITHSCORES]",
		"ZRANGESTORE {zset} {zset} {idx} {idx} [REV]", "ZRANGESTORE {zset} {zset} {min} {max} BYSCORE [REV] [LIMIT {idx} {idx}]",
		"ZREVRANGE {zset} {idx} {idx} [WITHSCORES]", "ZRANGEBYSCORE {zset} {min} {max} [WITHSCORES] [LIMIT {idx} {idx}]",
		"ZREVRANGEBYSCORE {zset} {max} {min} [WITHSCORES] [LIMIT {idx} {idx}]",
		"ZREMRANGEBYRANK {zset} {idx} {idx}", "ZREMRANGEBYSCORE {zset} {min} {max}",
		"~scan ZSCAN {zset} [MATCH {glob}] [COUNT {pos}]",
	}},
	// Ranges by member, on keys of their own: Redis leaves the result
	// unspecified unless every member has the same score.
	{6, []string{
		"~fixed ZADD {samescore} <0 {elem}>", "~fixed ZADD {samescore} <0 {elem}>", "ZLEXCOUNT {samescore} {lex} {lex}",
		"ZRANGE {samescore} {lex} {lex} BYLEX [REV] [LIMIT {idx} {idx}] [WITHSCORES]",
		"ZRANGEBYLEX {samescore} {lex} {lex} [LIMIT {idx} {idx}]", "ZREVRANGEBYLEX {samescore} {lex} {lex} [LIMIT {idx} {idx}]",
		"ZREMRANGEBYLEX {samescore} {lex} {lex}",
	}},
	{10, []string{ // keys
		"DEL <{any}>", "UNLINK <{any}>", "EXISTS <{any}>", "TYPE {any}", "RENAME {any} {any}", "RENAMENX {any} {any}",
		"DBSIZE", "~sort KEYS {glob}", "~shape RANDOMKEY",
		"~scan SCAN [MATCH {glob}] [COUNT {pos}] [TYPE (string|list|hash|set|zset|nope)]",
	}},
	{12, []string{ // expiration
		"~time EXPIRE {any} {ttl} [NX|XX|GT|LT]", "~time PEXPIRE {any} {pttl} [NX|XX|GT|LT]",
		"~time EXPIREAT {any} {at} [NX|XX|GT|LT]", "~time PEXPIREAT {any} {pat} [NX|XX|GT|LT]",
		"~time EXPIRE {any} (0|-1)", "PERSIST {any}",
		"~near=5 TTL {any}", "~near=5000 PTTL {any}", "~near=5 EXPIRETIME {any}", "~near=5000 PEXPIRETIME {any}",
	}},
	{3, []string{"MULTI"}},
	{5, []string{"EXEC", "EXEC", "EXEC", "EXEC", "DISCARD"}},
	{3, []string{"WATCH <{any}>", "WATCH <{any}>", "UNWATCH"}},
	{3, []string{ // Pub/Sub: another connection reads the messages
		"PUBLISH {chan} {val}", "PUBLISH {chan} {val}", "PUBSUB NUMSUB <{chan}>", "PUBSUB NUMPAT", "~sort PUBSUB CHANNELS [{glob}]",
	}},
	{3, []string{ // connection
		"SELECT (0|0|0|1|2|16|x)", "PING [{val}]", "ECHO {val}", "CLIENT SETNAME (a|b|app-1)", "CLIENT GETNAME",
		"~fixed WAIT 0 10", "~shape ROLE", // the offset depends on what ran before
		"COMMAND GETKEYS (GET {any}|MSET <{any} {val}>|SINTER <{set}>|PING)",
		"NOSUCH <{val}>", "CONFIG GET maxmemory-policy", "SLOWLOG RESET",
	}},
	{1, []string{"FLUSHDB [ASYNC|SYNC]", "FLUSHDB", "FLUSHALL", "RESET"}},
}

// node is a parsed template: a word, a placeholder, or a group of
// alternative sequences.
type node struct {
	kind byte // 'w', '{', '(', '[', '<'
	text string
	alts [][]node
}

type template struct {
	mode  string
	nodes []node
}

var templates = func() [][]template {
	out := make([][]template, len(randomGroups))
	for i, g := range randomGroups {
		for _, line := range g.lines {
			mode, rest := "", line
			if line[0] == '~' {
				mode, rest, _ = strings.Cut(line[1:], " ")
			}
			alts, tail := parseAlts(rest)
			if len(alts) != 1 || tail != "" {
				panic("bad template: " + line)
			}
			out[i] = append(out[i], template{mode, alts[0]})
		}
	}
	return out
}()

// parseAlts parses "a b|c ..." up to an unmatched closing bracket.
func parseAlts(s string) (alts [][]node, rest string) {
	seq := []node{}
	for {
		s = strings.TrimLeft(s, " ")
		if s == "" || strings.IndexByte(")]>", s[0]) >= 0 {
			return append(alts, seq), s
		}
		switch s[0] {
		case '|':
			alts, seq, s = append(alts, seq), []node{}, s[1:]
		case '(', '[', '<':
			n := node{kind: s[0]}
			n.alts, s = parseAlts(s[1:])
			if s == "" {
				panic("bad template: missing closing bracket")
			}
			seq, s = append(seq, n), s[1:]
		case '{':
			end := strings.IndexByte(s, '}')
			seq, s = append(seq, node{kind: '{', text: s[1:end]}), s[end+1:]
		default:
			end := strings.IndexAny(s, " |()[]<>{")
			if end < 0 {
				end = len(s)
			}
			seq, s = append(seq, node{kind: 'w', text: s[:end]}), s[end:]
		}
	}
}

// step is one command of a random sequence.
type step struct {
	conn int // which of the two client connections sends it
	mode string
	args []string
	// glued: must be kept together with the next step (SPOP, then the DEL
	// that makes the servers agree again).
	glued bool
}

func (s step) String() string {
	b := fmt.Sprintf("[%d]", s.conn)
	if s.mode != "" {
		b += " ~" + s.mode
	}
	for _, a := range s.args {
		if a == "" || strings.ContainsAny(a, " \"\\\x00\r\n") || !utf8.ValidString(a) {
			a = strconv.Quote(a)
		}
		b += " " + a
	}
	return b
}

type gen struct {
	rng  *rand.Rand
	used map[int]bool // times to live given out: GT and LT need them distinct
}

// randomSteps returns the sequence of n commands of a seed; always the same.
func randomSteps(seed uint64, n int) []step {
	g := &gen{rng: rand.New(rand.NewPCG(seed, 7)), used: map[int]bool{}}
	total := 0
	for _, gr := range randomGroups {
		total += gr.weight
	}
	var steps []step
	if g.rng.IntN(2) == 0 { // half of the sequences speak RESP3 on one connection
		steps = append(steps, step{conn: g.rng.IntN(2), mode: "any", args: []string{"HELLO", "3"}})
	}
	for len(steps) < n {
		w, group := g.rng.IntN(total), 0
		for w >= randomGroups[group].weight {
			w -= randomGroups[group].weight
			group++
		}
		tm := templates[group][g.rng.IntN(len(templates[group]))]
		st := step{mode: tm.mode, args: g.expand(tm.nodes, nil)}
		if g.rng.IntN(5) == 0 {
			st.conn = 1
		}
		spop := st.args[0] == "SPOP"
		g.mutate(&st, spop)
		steps = append(steps, st)
		if spop {
			steps[len(steps)-1].glued = true
			steps = append(steps, step{conn: st.conn, args: []string{"DEL", st.args[1]}})
		}
	}
	return steps
}

func (g *gen) expand(nodes []node, out []string) []string {
	for _, n := range nodes {
		switch n.kind {
		case 'w':
			out = append(out, n.text)
		case '{':
			out = append(out, g.value(n.text))
		case '[':
			if g.rng.IntN(2) == 0 {
				continue
			}
			fallthrough
		case '(':
			out = g.expand(n.alts[g.rng.IntN(len(n.alts))], out)
		case '<':
			for range 1 + g.rng.IntN(3) {
				out = g.expand(n.alts[0], out)
			}
		}
	}
	return out
}

func (g *gen) pick(options ...string) string { return options[g.rng.IntN(len(options))] }

// Few keys, fields and members, so that commands meet each other's data.
var keyKinds = []string{"str", "num", "list", "hash", "set", "zset"}

func (g *gen) value(kind string) string {
	n := g.rng.IntN
	switch kind {
	case "str", "num", "list", "hash", "set", "zset":
		switch r := n(100); {
		case r < 4:
			return "missing"
		case r < 10:
			return g.value("any") // often the wrong type
		}
		return kind + strconv.Itoa(n(3))
	case "any":
		return keyKinds[n(len(keyKinds))] + strconv.Itoa(n(3))
	case "samescore":
		return "samescore" + strconv.Itoa(n(2))
	case "field":
		return "f" + strconv.Itoa(n(6))
	case "elem":
		if n(4) == 0 {
			return g.value("val")
		}
		return string(rune('a' + n(8)))
	case "val":
		// At most 64 bytes: with a longer member Redis changes the encoding of
		// a sorted set, and then prints -0 and the scores of ZSCAN differently.
		return g.pick("", "a", "hello", "Hello World", "10", "-3", "3.5", "007", "\x00\xff\r\n", "\"q\\", strings.Repeat("x", 60),
			"v"+strconv.Itoa(n(100)))
	case "int":
		return g.pick(strconv.Itoa(n(20)-10), strconv.Itoa(n(20)-10), strconv.Itoa(n(1e9)), "9223372036854775807",
			"-9223372036854775808", "9223372036854775800")
	case "float":
		return g.pick(strconv.Itoa(n(20)-10), "0.1", "0.2", "-2.25", "3.0", "1e3", "5e-3", "1.7976931348623157e10", "100000000000000000",
			fmt.Sprintf("%d.%d", n(1000), n(1000)))
	case "score":
		return g.pick(strconv.Itoa(n(10)), strconv.Itoa(n(10)), strconv.Itoa(-n(10)), "0.1", "1.5", "-0", "1e20", "1e-7", "inf", "-inf",
			"3.3333333333333335", "123456789.125")
	case "min":
		return g.pick("-inf", strconv.Itoa(n(6)-3), "("+strconv.Itoa(n(6)-3), "1.5", "(-inf")
	case "max":
		return g.pick("+inf", "inf", strconv.Itoa(n(10)), "("+strconv.Itoa(n(10)), "5.5", "(+inf")
	case "lex":
		c := string(rune('a' + n(8)))
		return g.pick("-", "+", "["+c, "("+c, "["+c)
	case "small":
		return strconv.Itoa(n(13) - 6)
	case "idx":
		if n(25) == 0 { // arithmetic on these must not overflow
			return g.pick("9223372036854775807", "-9223372036854775808", "-9223372036854775807", "4294967296", "-2147483649")
		}
		return strconv.Itoa(n(13) - 6)
	case "offset", "count":
		if n(25) == 0 {
			return g.pick("9223372036854775807", "9223372036854775800", "4294967296")
		}
		return strconv.Itoa(n(12))
	case "pos":
		return strconv.Itoa(1 + n(20))
	case "glob":
		return g.pick("*", "a*", "[a-d]", "?", "*1", "str*", "[^a]*", "f[0-3]", `\*`, "", "c*")
	case "chan":
		return "ch" + strconv.Itoa(n(3))
	case "ttl", "at", "pttl", "pat":
		// Hours, and at least 100 seconds apart from each other.
		v := 0
		for v == 0 || g.used[v] {
			v = 100 * (100 + n(1_000_000))
		}
		g.used[v] = true
		if strings.HasSuffix(kind, "at") {
			v += 4102444800 // 2100-01-01
		}
		if kind[0] == 'p' {
			v *= 1000
		}
		return strconv.Itoa(v)
	}
	panic("unknown placeholder {" + kind + "}")
}

// mutate changes the letter case of the command name, and now and then
// breaks the arguments: error replies must be the same, too.
func (g *gen) mutate(st *step, spop bool) {
	switch g.rng.IntN(20) {
	case 0:
		st.args[0] = strings.ToLower(st.args[0])
	case 1:
		if st.mode == "fixed" || st.mode == "scan" || spop {
			break
		}
		junk := []string{"", "x", "0", "-1", "1", "1.5", "nan", "9223372036854775807", "9223372036854775808", " 1", "+1", "(1"}
		ops := 4
		if st.mode == "time" {
			junk, ops = []string{"", "x", "0", "-1", "nan", "9223372036854775807", "9223372036854775808", "-9223372036854775808"}, 3
		}
		if len(st.args) == 1 {
			st.args = append(st.args, g.pick(junk...))
			break
		}
		i := 1 + g.rng.IntN(len(st.args)-1)
		switch g.rng.IntN(ops) {
		case 0:
			st.args = append(st.args[:i:i], st.args[i+1:]...)
		case 1:
			st.args = append(st.args, st.args[i])
		case 2:
			st.args[i] = g.pick(junk...)
		case 3:
			j := 1 + g.rng.IntN(len(st.args)-1)
			st.args[i], st.args[j] = st.args[j], st.args[i]
		}
	}
	if st.mode == "time" || st.mode == "fixed" {
		st.mode = ""
	}
}
