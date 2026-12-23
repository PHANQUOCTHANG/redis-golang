package core

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
	"github.com/PHANQUOCTHANG/redis-golang/internal/network"
	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
)

// Configuration, as Redis reads it: a redis.conf file of "name value"
// lines, then command-line options "--name value" that override it, then
// CONFIG SET at runtime for the parameters that may change while the
// server runs. All three go through one table, so a parameter is parsed
// and printed the same way everywhere.

// configParam is one configuration parameter.
type configParam struct {
	name string
	// get prints the value as CONFIG GET and CONFIG REWRITE write it.
	get func(*Config) string
	// set parses a value into the configuration. A value of several
	// words (save "3600 1 300 100") comes as one string.
	set func(*Config, string) error
	// mutable: CONFIG SET may change it while the server runs; apply, if
	// set, then makes the server follow the new value.
	mutable bool
	apply   func(*Server)
}

// configTable lists every parameter, by name.
var configTable = func() map[string]*configParam {
	m := make(map[string]*configParam)
	for _, p := range configParams() {
		m[p.name] = p
	}
	return m
}()

func configParams() []*configParam {
	memory := func(s *Server) { s.applyMemoryConfig() }
	return []*configParam{
		strParam("bind", func(c *Config) *string { return &c.Bind }, false),
		intParam("port", func(c *Config) *int { return &c.Port }, 0, 65535, false),
		intParam("databases", func(c *Config) *int { return &c.Databases }, 1, 1<<20, false),
		intParam("hz", func(c *Config) *int { return &c.Hz }, 1, 500, false),
		{name: "loglevel", get: func(c *Config) string { return c.LogLevel }, set: func(c *Config, v string) error {
			v = strings.ToLower(v)
			if _, err := ParseLogLevel(v); err != nil {
				return err
			}
			c.LogLevel = v
			return nil
		}},
		{name: "requirepass", get: func(c *Config) string { return c.RequirePass },
			set: func(c *Config, v string) error { c.RequirePass = v; return nil }, mutable: true},

		{name: "replicaof", get: func(c *Config) string { return c.ReplicaOf }, set: func(c *Config, v string) error {
			if strings.EqualFold(v, "no one") {
				v = ""
			}
			if v != "" {
				if _, _, err := parseReplicaOf(v); err != nil {
					return err
				}
			}
			c.ReplicaOf = v
			return nil
		}},
		{name: "masterauth", get: func(c *Config) string { return c.MasterAuth },
			set: func(c *Config, v string) error { c.MasterAuth = v; return nil }, mutable: true},
		withRange(memoryParam("repl-backlog-size", func(c *Config) *int64 { return &c.ReplBacklogSize }, true,
			func(s *Server) { s.resizeBacklog() }), func(c *Config) int64 { return c.ReplBacklogSize }, 1, maxReplBacklogSize),
		intParam("repl-timeout", func(c *Config) *int { return &c.ReplTimeout }, 1, math.MaxInt32, true),
		intParam("repl-ping-replica-period", func(c *Config) *int { return &c.ReplPingPeriod }, 1, math.MaxInt32, true),

		strParam("dir", func(c *Config) *string { return &c.Dir }, false),
		boolParam("appendonly", func(c *Config) *bool { return &c.AppendOnly }, false),
		strParam("appendfilename", func(c *Config) *string { return &c.AppendFilename }, false),
		strParam("appenddirname", func(c *Config) *string { return &c.AppendDirname }, false),
		{name: "appendfsync", get: func(c *Config) string { return c.AppendFsync.String() }, set: func(c *Config, v string) error {
			f, err := aof.ParseFsync(strings.ToLower(v))
			if err != nil {
				return errors.New("argument(s) must be one of the following: always, everysec, no")
			}
			c.AppendFsync = f
			return nil
		}},
		boolParam("aof-load-truncated", func(c *Config) *bool { return &c.AOFLoadTruncated }, false),
		strParam("dbfilename", func(c *Config) *string { return &c.DBFilename }, true),
		{name: "save", get: func(c *Config) string { return formatSaveParams(c.Save) }, set: func(c *Config, v string) error {
			p, err := ParseSaveParams(v)
			if err != nil {
				return errors.New("Invalid save parameters")
			}
			c.Save = p
			return nil
		}, mutable: true},
		boolParam("stop-writes-on-bgsave-error", func(c *Config) *bool { return &c.StopWritesOnBgsaveError }, true),
		intParam("auto-aof-rewrite-percentage", func(c *Config) *int { return &c.AutoAOFRewritePercentage }, 0, 1<<31-1, true),
		memoryParam("auto-aof-rewrite-min-size", func(c *Config) *int64 { return &c.AutoAOFRewriteMinSize }, true, nil),
		withRange(memoryParam("client-query-buffer-limit", func(c *Config) *int64 { return &c.QueryBufferLimit }, true, nil),
			func(c *Config) int64 { return c.QueryBufferLimit }, 1<<20, math.MaxInt64),
		{name: "client-output-buffer-limit", get: formatOutputLimits, set: parseOutputLimits},

		{name: "slowlog-log-slower-than", get: func(c *Config) string { return strconv.FormatInt(c.SlowlogLogSlowerThan, 10) },
			set: func(c *Config, v string) error {
				n, err := strconv.ParseInt(v, 10, 64)
				if err != nil {
					return errors.New("argument couldn't be parsed into an integer")
				}
				if n < -1 {
					return errors.New("argument must be between -1 and 9223372036854775807 inclusive")
				}
				c.SlowlogLogSlowerThan = n
				return nil
			}, mutable: true},
		intParam("maxclients", func(c *Config) *int { return &c.MaxClients }, 1, maxClientsLimit, true),
		intParam("timeout", func(c *Config) *int { return &c.Timeout }, 0, math.MaxInt32, true),
		withApply(intParam("slowlog-max-len", func(c *Config) *int { return &c.SlowlogMaxLen }, 0, math.MaxInt, true),
			func(s *Server) { s.trimSlowlog() }),

		memoryParam("maxmemory", func(c *Config) *int64 { return &c.MaxMemory }, true, memory),
		{name: "maxmemory-policy", get: func(c *Config) string { return c.MaxMemoryPolicy.String() }, set: func(c *Config, v string) error {
			p, err := db.ParsePolicy(strings.ToLower(v))
			if err != nil {
				return errors.New("argument(s) must be one of the following: volatile-lru, volatile-lfu, " +
					"volatile-random, volatile-ttl, allkeys-lru, allkeys-lfu, allkeys-random, noeviction")
			}
			c.MaxMemoryPolicy = p
			return nil
		}, mutable: true, apply: memory},
		withApply(intParam("maxmemory-samples", func(c *Config) *int { return &c.MaxMemorySamples }, 1, 64, true), memory),
		withApply(intParam("lfu-log-factor", func(c *Config) *int { return &c.LFULogFactor }, 0, 1<<31-1, true), memory),
		withApply(intParam("lfu-decay-time", func(c *Config) *int { return &c.LFUDecayTime }, 0, 1<<31-1, true), memory),
	}
}

// maxReplBacklogSize bounds repl-backlog-size. The backlog is allocated at
// once, and Go cannot recover from an allocation the machine refuses: a
// size mistyped in CONFIG SET would kill the server.
const maxReplBacklogSize = 1 << 30

// withRange refuses the values of p outside [lo, hi].
func withRange(p *configParam, get func(*Config) int64, lo, hi int64) *configParam {
	set := p.set
	p.set = func(c *Config, v string) error {
		next := *c
		if err := set(&next, v); err != nil {
			return err
		}
		if n := get(&next); n < lo || n > hi {
			return fmt.Errorf("argument must be between %d and %d inclusive", lo, hi)
		}
		*c = next
		return nil
	}
	return p
}

func withApply(p *configParam, apply func(*Server)) *configParam {
	p.apply = apply
	return p
}

func strParam(name string, field func(*Config) *string, mutable bool) *configParam {
	return &configParam{name: name, mutable: mutable,
		get: func(c *Config) string { return *field(c) },
		set: func(c *Config, v string) error { *field(c) = v; return nil }}
}

func boolParam(name string, field func(*Config) *bool, mutable bool) *configParam {
	return &configParam{name: name, mutable: mutable,
		get: func(c *Config) string {
			if *field(c) {
				return "yes"
			}
			return "no"
		},
		set: func(c *Config, v string) error {
			switch strings.ToLower(v) {
			case "yes":
				*field(c) = true
			case "no":
				*field(c) = false
			default:
				return errors.New("argument must be 'yes' or 'no'")
			}
			return nil
		}}
}

func intParam(name string, field func(*Config) *int, lo, hi int, mutable bool) *configParam {
	return &configParam{name: name, mutable: mutable,
		get: func(c *Config) string { return strconv.Itoa(*field(c)) },
		set: func(c *Config, v string) error {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return errors.New("argument couldn't be parsed into an integer")
			}
			if n < int64(lo) || n > int64(hi) {
				return fmt.Errorf("argument must be between %d and %d inclusive", lo, hi)
			}
			*field(c) = int(n)
			return nil
		}}
}

func memoryParam(name string, field func(*Config) *int64, mutable bool, apply func(*Server)) *configParam {
	return &configParam{name: name, mutable: mutable, apply: apply,
		get: func(c *Config) string { return strconv.FormatInt(*field(c), 10) },
		set: func(c *Config, v string) error {
			n, err := ParseMemory(v)
			if err != nil {
				return errors.New("argument must be a memory value")
			}
			*field(c) = n
			return nil
		}}
}

// parseReplicaOf splits "host port".
func parseReplicaOf(v string) (host string, port int, err error) {
	f := strings.Fields(v)
	if len(f) != 2 {
		return "", 0, errors.New("argument must be <host> <port>")
	}
	port, err = strconv.Atoi(f[1])
	if err != nil || port < 1 || port > 65535 {
		return "", 0, errors.New("Invalid master port")
	}
	return f[0], port, nil
}

// ParseMemory parses a size as redis.conf writes it: 1024, 1k (1000),
// 1kb (1024), 64mb, 1gb, in any case. A size beyond 64 bits is an error.
func ParseMemory(v string) (int64, error) {
	s := strings.ToLower(v)
	mul := int64(1)
	for _, u := range []struct {
		suffix string
		mul    int64
	}{{"kb", 1 << 10}, {"mb", 1 << 20}, {"gb", 1 << 30}, {"k", 1000}, {"m", 1000 * 1000}, {"g", 1000 * 1000 * 1000}, {"b", 1}} {
		if strings.HasSuffix(s, u.suffix) {
			s, mul = strings.TrimSuffix(s, u.suffix), u.mul
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64/mul {
		return 0, fmt.Errorf("invalid size %q", v)
	}
	return n * mul, nil
}

// ParseLogLevel accepts Redis' level names (debug, verbose, notice,
// warning) and the usual ones (info, warn, error).
func ParseLogLevel(v string) (slogLevel int, err error) {
	switch v {
	case "debug", "verbose":
		return -4, nil
	case "notice", "info":
		return 0, nil
	case "warning", "warn":
		return 4, nil
	case "error":
		return 8, nil
	}
	return 0, errors.New("argument(s) must be one of the following: debug, verbose, notice, warning")
}

func formatSaveParams(ps []SaveParam) string {
	parts := make([]string, 0, 2*len(ps))
	for _, p := range ps {
		parts = append(parts, strconv.FormatInt(p.Seconds, 10), strconv.FormatInt(p.Changes, 10))
	}
	return strings.Join(parts, " ")
}

func formatOutputLimits(c *Config) string {
	var parts []string
	for _, l := range []network.OutputLimit{c.OutputLimitNormal, c.OutputLimitReplica, c.OutputLimitPubSub} {
		parts = append(parts, l.Class, strconv.Itoa(l.Hard), strconv.Itoa(l.Soft), strconv.FormatInt(int64(l.SoftFor/time.Second), 10))
	}
	return strings.Join(parts, " ")
}

// parseOutputLimits parses "<class> <hard> <soft> <seconds>" groups.
func parseOutputLimits(c *Config, v string) error {
	f := strings.Fields(v)
	if len(f) == 0 || len(f)%4 != 0 {
		return errors.New("wrong number of arguments")
	}
	for i := 0; i < len(f); i += 4 {
		hard, err1 := ParseMemory(f[i+1])
		soft, err2 := ParseMemory(f[i+2])
		secs, err3 := strconv.ParseInt(f[i+3], 10, 64)
		if err1 != nil || err2 != nil || err3 != nil || secs < 0 {
			return errors.New("Wrong client output buffer limit")
		}
		l := network.OutputLimit{Class: strings.ToLower(f[i]), Hard: int(hard), Soft: int(soft), SoftFor: time.Duration(secs) * time.Second}
		switch l.Class {
		case "normal":
			c.OutputLimitNormal = l
		case "pubsub":
			c.OutputLimitPubSub = l
		case "slave", "replica":
			l.Class = "slave" // the name Redis prints
			c.OutputLimitReplica = l
		default:
			return errors.New("Invalid client class specified in buffer limit configuration.")
		}
	}
	return nil
}

// LoadConfig applies a redis-server command line to cfg, as Redis does:
// an optional config file first, then "--name value ..." options, which
// win over the file.
//
//	redis-server /etc/redis.conf --port 6380 --save ""
func LoadConfig(cfg *Config, args []string) error {
	var text strings.Builder
	if len(args) > 0 && !strings.HasPrefix(args[0], "--") {
		path := args[0]
		args = args[1:]
		f, err := os.Open(path)
		if err != nil {
			return fmt.Errorf("can't open config file %q: %w", path, err)
		}
		defer f.Close()
		b, err := io.ReadAll(f)
		if err != nil {
			return err
		}
		text.Write(b)
		text.WriteByte('\n')
		cfg.ConfigFile = path
	}
	// Each option starts a line; the words after it are its value.
	for i, a := range args {
		if strings.HasPrefix(a, "--") {
			if i > 0 {
				text.WriteByte('\n')
			}
			text.WriteString(a[2:])
			continue
		}
		if i == 0 {
			return fmt.Errorf("invalid argument %q: options start with --", a)
		}
		text.WriteByte(' ')
		text.WriteString(quoteArg(a))
	}
	return ParseConfig(cfg, text.String())
}

// quoteArg quotes a command-line value for the config parser, so that ""
// (save "") and values with spaces survive.
func quoteArg(a string) string {
	if a != "" && !strings.ContainsAny(a, " \t\"'\\") {
		return a
	}
	return strconv.Quote(a)
}

// ParseConfig applies the lines of a redis.conf. Blank lines and lines
// starting with # are skipped. Several "save" lines add up (the first one
// replaces the default rules); "save ”" removes them all.
func ParseConfig(cfg *Config, text string) error {
	sc := bufio.NewScanner(strings.NewReader(text))
	sc.Buffer(nil, 1<<20)
	firstSave := true
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		words, err := SplitArgs(line)
		if err != nil {
			return fmt.Errorf("config line %d (%s): %w", n, line, err)
		}
		name := strings.ToLower(words[0])
		p := configTable[name]
		if p == nil || len(words) < 2 {
			return fmt.Errorf("config line %d (%s): bad directive or wrong number of arguments", n, line)
		}
		value := strings.Join(words[1:], " ")
		if name == "save" && !firstSave && value != "" {
			value = formatSaveParams(cfg.Save) + " " + value
		}
		if name == "save" {
			firstSave = false
		}
		if err := p.set(cfg, value); err != nil {
			return fmt.Errorf("config line %d (%s): %w", n, line, err)
		}
	}
	return sc.Err()
}

// SplitArgs splits a config line into words like Redis' sdssplitargs:
// separated by spaces, "double quotes" with \n \t \xHH escapes, 'single
// quotes' taken literally. A closing quote must be followed by a space.
func SplitArgs(line string) ([]string, error) {
	var out []string
	i := 0
	for {
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i == len(line) {
			return out, nil
		}
		var w strings.Builder
		switch line[i] {
		case '"':
			i++
			for {
				if i == len(line) {
					return nil, errors.New("unbalanced quotes")
				}
				ch := line[i]
				if ch == '"' {
					i++
					break
				}
				if ch == '\\' && i+1 < len(line) {
					i++
					switch e := line[i]; e {
					case 'n':
						w.WriteByte('\n')
					case 't':
						w.WriteByte('\t')
					case 'r':
						w.WriteByte('\r')
					case 'x':
						if i+2 < len(line) {
							if b, err := strconv.ParseUint(line[i+1:i+3], 16, 8); err == nil {
								w.WriteByte(byte(b))
								i += 2
								break
							}
						}
						w.WriteByte('x')
					default:
						w.WriteByte(e)
					}
					i++
					continue
				}
				w.WriteByte(ch)
				i++
			}
		case '\'':
			i++
			end := strings.IndexByte(line[i:], '\'')
			if end < 0 {
				return nil, errors.New("unbalanced quotes")
			}
			w.WriteString(line[i : i+end])
			i += end + 1
		default:
			for i < len(line) && line[i] != ' ' && line[i] != '\t' {
				w.WriteByte(line[i])
				i++
			}
			out = append(out, w.String())
			continue
		}
		if i < len(line) && line[i] != ' ' && line[i] != '\t' {
			return nil, errors.New("closing quote must be followed by a space")
		}
		out = append(out, w.String())
	}
}

// configNames lists the parameter names, sorted.
func configNames() []string {
	names := make([]string, 0, len(configTable))
	for n := range configTable {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}
