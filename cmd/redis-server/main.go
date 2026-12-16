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
	"syscall"

	"github.com/PHANQUOCTHANG/redis-golang/internal/core"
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
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	select {
	case s := <-sig:
		log.Info("shutting down", "signal", s.String())
		if err := srv.Close(); err != nil {
			log.Error("shutdown", "err", err)
		}
	case <-srv.Done():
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
