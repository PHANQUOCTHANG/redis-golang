// Command redis-server runs the Redis-compatible server.
//
//	redis-server --port 6380 --bind 127.0.0.1 --appendonly yes --dir /data
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
	"github.com/PHANQUOCTHANG/redis-golang/internal/network"
	"github.com/PHANQUOCTHANG/redis-golang/internal/persistence/aof"
)

const defaultSave = "3600 1 300 100 60 10000"

func main() {
	cfg := core.DefaultConfig()
	flag.StringVar(&cfg.Bind, "bind", cfg.Bind, "interface to listen on (0.0.0.0 for all)")
	flag.IntVar(&cfg.Port, "port", cfg.Port, "TCP port")
	logLevel := flag.String("loglevel", "info", "debug, info, warn or error")

	flag.StringVar(&cfg.Dir, "dir", cfg.Dir, "working directory for the RDB file and the AOF directory")
	yesNo(&cfg.AppendOnly, "appendonly", "log every write to the append-only file (yes|no)")
	flag.StringVar(&cfg.AppendFilename, "appendfilename", cfg.AppendFilename, "AOF file name prefix")
	flag.StringVar(&cfg.AppendDirname, "appenddirname", cfg.AppendDirname, "AOF directory, inside --dir")
	flag.Func("appendfsync", "always, everysec or no (default everysec)", func(v string) error {
		f, err := aof.ParseFsync(v)
		cfg.AppendFsync = f
		return err
	})
	yesNo(&cfg.AOFLoadTruncated, "aof-load-truncated", "start even if the AOF ends with an incomplete command (yes|no)")
	flag.StringVar(&cfg.DBFilename, "dbfilename", cfg.DBFilename, "RDB file name, inside --dir")
	// Redis' default snapshot rules; --save "" disables them.
	cfg.Save, _ = core.ParseSaveParams(defaultSave)
	flag.Func("save", `snapshot rules "<seconds> <changes> ..." ("" for none, default "`+defaultSave+`")`, func(v string) error {
		p, err := core.ParseSaveParams(v)
		cfg.Save = p
		return err
	})
	yesNo(&cfg.StopWritesOnBgsaveError, "stop-writes-on-bgsave-error", "refuse writes while the last background save failed (yes|no)")
	flag.IntVar(&cfg.AutoAOFRewritePercentage, "auto-aof-rewrite-percentage", cfg.AutoAOFRewritePercentage,
		"rewrite the AOF when it grew by this percentage since the last rewrite (0 disables)")
	flag.Func("auto-aof-rewrite-min-size", "smallest AOF size for an automatic rewrite, e.g. 64mb (default 64mb)", func(v string) error {
		n, err := parseMemory(v)
		cfg.AutoAOFRewriteMinSize = n
		return err
	})
	flag.Func("client-output-buffer-limit",
		`"<class> <hard> <soft> <seconds>", class normal or pubsub, e.g. "pubsub 32mb 8mb 60"; may be repeated`,
		func(v string) error { return parseOutputLimit(&cfg, v) })
	flag.Func("maxmemory", "limit of the dataset's estimated size, e.g. 100mb (default 0: no limit)", func(v string) error {
		n, err := parseMemory(v)
		cfg.MaxMemory = n
		return err
	})
	flag.IntVar(&cfg.MaxMemorySamples, "maxmemory-samples", cfg.MaxMemorySamples, "keys sampled per database to pick one to evict")
	flag.Func("maxmemory-policy", "noeviction, allkeys-lru, allkeys-lfu, allkeys-random, volatile-lru, volatile-lfu, volatile-random or volatile-ttl (default noeviction)",
		func(v string) error {
			p, err := db.ParsePolicy(strings.ToLower(v))
			cfg.MaxMemoryPolicy = p
			return err
		})
	flag.IntVar(&cfg.LFULogFactor, "lfu-log-factor", cfg.LFULogFactor, "how slowly the LFU counter grows")
	flag.IntVar(&cfg.LFUDecayTime, "lfu-decay-time", cfg.LFUDecayTime, "minutes without access that cost the LFU counter one (0: no decay)")
	flag.Parse()

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		fmt.Fprintln(os.Stderr, "invalid --loglevel:", *logLevel)
		os.Exit(2)
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	srv := core.New(cfg, log)
	if err := srv.Start(); err != nil {
		log.Error("cannot start server", "err", err)
		os.Exit(1)
	}

	// Windows only delivers os.Interrupt; SIGTERM matters in containers.
	// A signal shuts down like SHUTDOWN: flush the AOF, save if save rules
	// are set. If saving fails the server keeps running; a second signal
	// forces the exit.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	for signals := 0; ; {
		select {
		case sg := <-sig:
			signals++
			log.Info("received signal, scheduling shutdown", "signal", sg.String())
			if err := srv.Shutdown(core.ShutdownOptions{Force: signals > 1}); err != nil {
				log.Error("shutdown aborted, still running (send the signal again to force)", "err", err)
				continue
			}
			<-srv.Done()
		case <-srv.Done():
		}
		break
	}
	if err := srv.Err(); err != nil {
		os.Exit(1)
	}
}

// yesNo defines a boolean flag written yes or no, as in redis.conf.
func yesNo(p *bool, name, usage string) {
	def := "no"
	if *p {
		def = "yes"
	}
	flag.Func(name, usage+" (default "+def+")", func(v string) error {
		switch v {
		case "yes":
			*p = true
		case "no":
			*p = false
		default:
			return fmt.Errorf("must be yes or no")
		}
		return nil
	})
}

// parseOutputLimit parses a client-output-buffer-limit setting.
func parseOutputLimit(cfg *core.Config, v string) error {
	f := strings.Fields(v)
	if len(f) != 4 {
		return fmt.Errorf("want <class> <hard> <soft> <seconds>, got %q", v)
	}
	hard, err := parseMemory(f[1])
	if err != nil {
		return err
	}
	soft, err := parseMemory(f[2])
	if err != nil {
		return err
	}
	secs, err := strconv.ParseInt(f[3], 10, 64)
	if err != nil || secs < 0 {
		return fmt.Errorf("invalid seconds %q", f[3])
	}
	l := network.OutputLimit{Class: f[0], Hard: int(hard), Soft: int(soft), SoftFor: time.Duration(secs) * time.Second}
	switch f[0] {
	case "normal":
		cfg.OutputLimitNormal = l
	case "pubsub":
		cfg.OutputLimitPubSub = l
	default:
		return fmt.Errorf("unknown client class %q (normal or pubsub)", f[0])
	}
	return nil
}

// parseMemory parses a size as redis.conf writes it: 1024, 1k, 64mb, 1gb.
func parseMemory(v string) (int64, error) {
	s := strings.ToLower(v)
	mul := int64(1)
	for _, u := range []struct {
		suffix string
		mul    int64
	}{{"kb", 1 << 10}, {"mb", 1 << 20}, {"gb", 1 << 30}, {"k", 1000}, {"m", 1000 * 1000}, {"g", 1000 * 1000 * 1000}} {
		if strings.HasSuffix(s, u.suffix) {
			s, mul = strings.TrimSuffix(s, u.suffix), u.mul
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid size %q", v)
	}
	return n * mul, nil
}
