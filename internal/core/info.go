package core

import (
	"fmt"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
)

// INFO [section ...]: "key:value" lines grouped in "# Section" blocks, the
// format monitoring tools parse. Field names follow Redis where the value
// means the same; Go-specific figures have a go_ prefix.

// infoSections in the order INFO prints them; all of them are default.
var infoSections = []struct {
	name  string
	write func(s *Server, b *infoBuilder)
}{
	{"server", (*Server).infoServer},
	{"clients", (*Server).infoClients},
	{"memory", (*Server).infoMemory},
	{"persistence", (*Server).infoPersistence},
	{"stats", (*Server).infoStats},
	{"replication", (*Server).infoReplication},
	{"keyspace", (*Server).infoKeyspace},
}

func (s *Server) registerInfoCommand() {
	s.registry.Register(&command.Command{Name: "info", Arity: -1,
		Flags:   command.FlagLoading | command.FlagStale,
		Handler: func(c *command.Ctx, args [][]byte) { c.Reply.Verbatim(s.info(args[1:])) }})
}

// info renders the sections asked for: none, "default", "all" or
// "everything" mean every section; unknown names are ignored.
func (s *Server) info(args [][]byte) string {
	want := map[string]bool{}
	all := len(args) == 0
	for _, a := range args {
		name := strings.ToLower(string(a))
		switch name {
		case "default", "all", "everything":
			all = true
		default:
			want[name] = true
		}
	}
	var b infoBuilder
	for _, sec := range infoSections {
		if !all && !want[sec.name] {
			continue
		}
		if b.Len() > 0 {
			b.WriteString("\r\n")
		}
		b.WriteString("# " + strings.ToUpper(sec.name[:1]) + sec.name[1:] + "\r\n")
		sec.write(s, &b)
	}
	return b.String()
}

type infoBuilder struct{ strings.Builder }

func (b *infoBuilder) field(name string, v any) {
	_, _ = fmt.Fprintf(b, "%s:%v\r\n", name, v)
}

func (s *Server) infoServer(b *infoBuilder) {
	now := time.Now()
	uptime := int64(now.Sub(s.stats.start).Seconds())
	b.field("redis_version", command.RedisVersion)
	b.field("redis_mode", "standalone")
	b.field("os", runtime.GOOS+" "+runtime.GOARCH)
	b.field("arch_bits", strconv.IntSize)
	b.field("go_version", runtime.Version())
	b.field("process_id", os.Getpid())
	b.field("run_id", s.stats.runID)
	port := s.cfg.Port
	if a, ok := s.Addr().(*net.TCPAddr); ok {
		port = a.Port // the real one when configured with port 0
	}
	b.field("tcp_port", port)
	b.field("server_time_usec", now.UnixMicro())
	b.field("uptime_in_seconds", uptime)
	b.field("uptime_in_days", uptime/86400)
	b.field("hz", s.cfg.Hz)
	b.field("executable", executable())
	b.field("config_file", s.cfg.ConfigFile)
}

func executable() string {
	p, err := os.Executable()
	if err != nil {
		return ""
	}
	return p
}

func (s *Server) infoClients(b *infoBuilder) {
	pubsub, watching := 0, 0
	for _, c := range s.clients {
		if c.Sub.Count() > 0 {
			pubsub++
		}
		if len(c.Watch.Keys) > 0 {
			watching++
		}
	}
	b.field("connected_clients", len(s.clients))
	b.field("maxclients", s.cfg.MaxClients)
	b.field("blocked_clients", len(s.blocking.clients))
	b.field("pubsub_clients", pubsub)
	b.field("watching_clients", watching)
	b.field("total_watched_keys", len(s.watched))
}

func (s *Server) infoMemory(b *infoBuilder) {
	used := s.trackPeakMemory()
	// The Go runtime's view: everything on the heap, garbage included, and
	// what the process took from the OS. ReadMemStats stops the world for
	// a moment, which INFO can afford and every write could not.
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	rss := int64(m.Sys - m.HeapReleased)
	b.field("used_memory", used)
	b.field("used_memory_human", humanBytes(used))
	b.field("used_memory_estimated", "yes") // see internal/db/memory.go
	b.field("used_memory_peak", s.stats.peakMemory)
	b.field("used_memory_peak_human", humanBytes(s.stats.peakMemory))
	b.field("used_memory_rss", rss)
	b.field("used_memory_rss_human", humanBytes(rss))
	b.field("maxmemory", s.cfg.MaxMemory)
	b.field("maxmemory_human", humanBytes(s.cfg.MaxMemory))
	b.field("maxmemory_policy", s.cfg.MaxMemoryPolicy)
	ratio := 0.0
	if used > 0 {
		ratio = float64(rss) / float64(used)
	}
	b.field("mem_fragmentation_ratio", strconv.FormatFloat(ratio, 'f', 2, 64))
	b.field("go_heap_alloc", m.HeapAlloc)
	b.field("go_heap_inuse", m.HeapInuse)
	b.field("go_heap_objects", m.HeapObjects)
	b.field("go_gc_count", m.NumGC)
	b.field("go_gc_pause_total_usec", m.PauseTotalNs/1000)
	b.field("go_goroutines", runtime.NumGoroutine())
}

// humanBytes formats a size like Redis' bytesToHuman: 1.50M.
func humanBytes(n int64) string {
	f := float64(n)
	for _, u := range []struct {
		unit string
		size float64
	}{{"P", 1 << 50}, {"T", 1 << 40}, {"G", 1 << 30}, {"M", 1 << 20}, {"K", 1 << 10}} {
		if f >= u.size {
			return strconv.FormatFloat(f/u.size, 'f', 2, 64) + u.unit
		}
	}
	return strconv.FormatInt(n, 10) + "B"
}

func (s *Server) infoPersistence(b *infoBuilder) {
	status := func(ok bool) string {
		if ok {
			return "ok"
		}
		return "err"
	}
	b.field("loading", boolInt(s.load != nil))
	b.field("rdb_changes_since_last_save", s.keyspace.Dirty-s.ps.dirtyAtLastSave)
	b.field("rdb_bgsave_in_progress", boolInt(s.bg != nil && s.bg.kind == bgRDB))
	b.field("rdb_last_save_time", s.ps.lastSave)
	b.field("rdb_last_bgsave_status", status(s.ps.lastBgsaveOK))
	b.field("rdb_saves_scheduled", boolInt(s.ps.bgsaveScheduled))
	b.field("snapshot_last_pause_usec", s.ps.lastPause.Microseconds())
	b.field("aof_enabled", boolInt(s.cfg.AppendOnly))
	b.field("aof_rewrite_in_progress", boolInt(s.bg != nil && s.bg.kind == bgRewrite))
	b.field("aof_rewrite_scheduled", boolInt(s.rewriteScheduled))
	b.field("aof_last_bgrewrite_status", status(!s.aofRewriteFailed))
	b.field("aof_last_write_status", status(s.aofError() == nil))
	if s.aof != nil {
		b.field("aof_current_size", s.aof.Size())
		b.field("aof_base_size", s.aof.BaseSize())
		b.field("aof_fsyncs", s.aof.Fsyncs())
	}
}

func (s *Server) infoStats(b *infoBuilder) {
	ks := s.keyspace.Stats
	b.field("total_connections_received", s.stats.connections)
	b.field("total_commands_processed", s.stats.commands)
	b.field("instantaneous_ops_per_sec", s.stats.opsPerSec())
	b.field("rejected_connections", s.stats.rejected)
	b.field("client_query_buffer_limit_disconnections", s.stats.queryLimit)
	b.field("sync_full", s.stats.syncFull)
	b.field("sync_partial_ok", s.stats.syncPartialOK)
	b.field("sync_partial_err", s.stats.syncPartialErr)
	b.field("expired_keys", ks.ExpiredKeys)
	b.field("evicted_keys", ks.EvictedKeys)
	b.field("keyspace_hits", ks.KeyspaceHits)
	b.field("keyspace_misses", ks.KeyspaceMisses)
	b.field("pubsub_channels", len(s.pubsub.channels))
	b.field("pubsub_patterns", len(s.pubsub.patterns))
}

func (s *Server) infoKeyspace(b *infoBuilder) {
	for i := range s.keyspace.Count() {
		d := s.keyspace.DB(i)
		if d.Len() == 0 {
			continue
		}
		_, _ = fmt.Fprintf(b, "db%d:keys=%d,expires=%d,avg_ttl=0\r\n", i, d.Len(), d.ExpiresLen())
	}
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
