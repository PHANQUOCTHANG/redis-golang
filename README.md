# redis-golang

[![ci](https://github.com/PHANQUOCTHANG/redis-golang/actions/workflows/ci.yml/badge.svg?branch=development)](https://github.com/PHANQUOCTHANG/redis-golang/actions/workflows/ci.yml)

A Redis-compatible in-memory server written from scratch in Go, using only the standard library. It speaks RESP2 and RESP3, so `redis-cli`, `redis-benchmark` and `go-redis` work with it unchanged.

It is a learning project, not a replacement for Redis in production. The goal is to rebuild the parts that make Redis interesting (single-threaded execution, incremental rehashing, crash-safe persistence, approximated LRU/LFU eviction) and to check the result against a real Redis 7.4.

- **150 commands** on strings, lists, hashes, sets and sorted sets, plus transactions, Pub/Sub and blocking operations
- **Persistence**: append-only file with group commit and background rewrite, and point-in-time snapshots
- **Replication**: read-only replicas with full and partial resynchronization, `WAIT` and manual failover
- **Memory limit**: `maxmemory` with all eight Redis eviction policies
- **Operations**: `redis.conf`, `CONFIG`, `INFO`, `SLOWLOG`, `CLIENT`, password authentication
- **Tested against Redis**: CI sends the same command sequences to this server and to Redis 7.4 and compares the replies

## Quick start

You need Go 1.26 or later.

```bash
git clone https://github.com/PHANQUOCTHANG/redis-golang.git
cd redis-golang
go run ./cmd/redis-server
```

The server listens on `127.0.0.1:6380`, which leaves 6379 free for a real Redis. In another terminal:

```console
$ redis-cli -p 6380
127.0.0.1:6380> SET greeting hello EX 60
OK
127.0.0.1:6380> ZADD scores 10 alice 20 bob
(integer) 2
127.0.0.1:6380> ZRANGE scores 0 -1 WITHSCORES
1) "alice"
2) "10"
3) "bob"
4) "20"
```

No `redis-cli` on your machine? Docker Compose starts this server, a Redis 7.4 for comparison (on port 6379) and a tools container:

```bash
docker compose up -d --build
docker compose run --rm cli redis-cli -h redis-go -p 6380 ping
```

The data is kept in a Docker volume, so it survives `docker compose down`; add `-v` to delete it. The servers have no password, so Compose opens their ports to your machine only. Set `requirepass` before opening them to a network.

## Configuration

The command line works like Redis: an optional config file, then `--name value` options that override it.

```bash
# Durable: fsync before every reply
go run ./cmd/redis-server --appendonly yes --appendfsync always

# A 100 MB cache that evicts the least recently used keys, with no snapshots
go run ./cmd/redis-server --maxmemory 100mb --maxmemory-policy allkeys-lru --save ""

# A read-only replica of another server
go run ./cmd/redis-server --port 6381 --replicaof "127.0.0.1 6380"

# From a file
go run ./cmd/redis-server /etc/redis.conf --port 7000
```

Only the directives below are known. Any other one stops the server at startup, so a stock `redis.conf` has to be trimmed first.

| Group | Directives |
|---|---|
| Server | `bind`, `port`, `databases`, `hz`, `loglevel`, `dir` |
| Clients | `requirepass`\*, `maxclients`\*, `timeout`\*, `client-query-buffer-limit`\*, `client-output-buffer-limit` |
| Memory | `maxmemory`\*, `maxmemory-policy`\*, `maxmemory-samples`\*, `lfu-log-factor`\*, `lfu-decay-time`\* |
| AOF | `appendonly`, `appendfsync`, `appendfilename`, `appenddirname`, `aof-load-truncated`, `auto-aof-rewrite-percentage`\*, `auto-aof-rewrite-min-size`\* |
| Replication | `replicaof`, `masterauth`\*, `repl-backlog-size`\*, `repl-timeout`\*, `repl-ping-replica-period`\* |
| Snapshots | `save`\*, `dbfilename`\*, `stop-writes-on-bgsave-error`\* |
| Slow log | `slowlog-log-slower-than`\*, `slowlog-max-len`\* |

\* can be changed at runtime with `CONFIG SET`.

## Supported commands

| Group | Commands |
|---|---|
| Strings | `APPEND` `DECR` `DECRBY` `GET` `GETDEL` `GETEX` `GETRANGE` `INCR` `INCRBY` `INCRBYFLOAT` `MGET` `MSET` `MSETNX` `PSETEX` `SET` `SETEX` `SETNX` `SETRANGE` `STRLEN` |
| Lists | `LINDEX` `LINSERT` `LLEN` `LMOVE` `LPOP` `LPOS` `LPUSH` `LPUSHX` `LRANGE` `LREM` `LSET` `LTRIM` `RPOP` `RPOPLPUSH` `RPUSH` `RPUSHX` |
| Blocking lists | `BLMOVE` `BLPOP` `BRPOP` `BRPOPLPUSH` |
| Hashes | `HDEL` `HEXISTS` `HGET` `HGETALL` `HINCRBY` `HINCRBYFLOAT` `HKEYS` `HLEN` `HMGET` `HMSET` `HSCAN` `HSET` `HSETNX` `HSTRLEN` `HVALS` |
| Sets | `SADD` `SCARD` `SDIFF` `SDIFFSTORE` `SINTER` `SINTERSTORE` `SISMEMBER` `SMEMBERS` `SMISMEMBER` `SMOVE` `SPOP` `SRANDMEMBER` `SREM` `SSCAN` `SUNION` `SUNIONSTORE` |
| Sorted sets | `ZADD` `ZCARD` `ZCOUNT` `ZINCRBY` `ZLEXCOUNT` `ZMSCORE` `ZPOPMAX` `ZPOPMIN` `ZRANGE` `ZRANGEBYLEX` `ZRANGEBYSCORE` `ZRANGESTORE` `ZRANK` `ZREM` `ZREMRANGEBYLEX` `ZREMRANGEBYRANK` `ZREMRANGEBYSCORE` `ZREVRANGE` `ZREVRANGEBYLEX` `ZREVRANGEBYSCORE` `ZREVRANK` `ZSCAN` `ZSCORE` |
| Keys | `DBSIZE` `DEL` `EXISTS` `FLUSHALL` `FLUSHDB` `KEYS` `OBJECT` (`ENCODING` `FREQ` `IDLETIME`) `RANDOMKEY` `RENAME` `RENAMENX` `SCAN` `TYPE` `UNLINK` |
| Expiration | `EXPIRE` `EXPIREAT` `EXPIRETIME` `PERSIST` `PEXPIRE` `PEXPIREAT` `PEXPIRETIME` `PTTL` `TTL` |
| Transactions | `DISCARD` `EXEC` `MULTI` `UNWATCH` `WATCH` |
| Pub/Sub | `PSUBSCRIBE` `PUBLISH` `PUBSUB` (`CHANNELS` `NUMPAT` `NUMSUB`) `PUNSUBSCRIBE` `SUBSCRIBE` `UNSUBSCRIBE` |
| Connection | `AUTH` `CLIENT` (`GETNAME` `ID` `INFO` `KILL` `LIST` `SETINFO` `SETNAME`) `ECHO` `HELLO` `PING` `QUIT` `RESET` `SELECT` |
| Replication | `PSYNC` `REPLCONF` `REPLICAOF` `ROLE` `SLAVEOF` `WAIT` |
| Server | `BGREWRITEAOF` `BGSAVE` `COMMAND` (`COUNT` `DOCS` `GETKEYS` `INFO`) `CONFIG` (`GET` `RESETSTAT` `SET`) `INFO` `LASTSAVE` `MEMORY` (`USAGE`) `SAVE` `SHUTDOWN` `SLOWLOG` (`GET` `LEN` `RESET`) |

## How it works

```
 client ──► reader goroutine ──► channel ──► executor (one goroutine) ──► keyspace
   ▲        parse RESP                       run commands one by one        │
   │                                         evict, expire, cron            │ effects
   │                                                │                       ▼
   └────── writer goroutine ◄── replies, sent only after ◄────────── AOF write (+ fsync)
           output buffer limits
```

- **One executor.** Each connection has goroutines for I/O, but a single goroutine runs every command. Commands are atomic without a lock on the data, and `MULTI`/`EXEC` is one turn of the loop.
- **Own data structures.** The [hash table](internal/datastruct/dict/dict.go) rehashes incrementally and supports a stateless `SCAN` cursor. Sorted sets use a [skiplist](internal/datastruct/skiplist/skiplist.go) with spans, for ranks in O(log N). Lists are [linked blocks](internal/datastruct/quicklist/quicklist.go).
- **Effects are logged, not commands.** `SPOP` is written to the AOF as the removal of the member it picked, and a relative expiry as an absolute time, so replaying the file always gives the same data.
- **Disk errors reach the client.** If writing the AOF fails, or the background fsync of `everysec` does, writes get `-MISCONF` until it works again. With `always` the server stops instead of confirming a write that is not on disk.
- **Group commit.** With `appendfsync always`, all commands of one loop turn share a single fsync, and their replies wait for it.
- **Replication uses the same stream as the AOF.** The master keeps the end of it in a ring buffer, so a replica that loses its link for a moment receives only what it missed. Only the master expires and evicts keys, so clocks never make two copies differ.
- **Eviction by sampling.** There is no global LRU list. The server samples a few keys, keeps the 16 best candidates in a pool and evicts the best one, as Redis does.

| Package | Role |
|---|---|
| [`internal/resp`](internal/resp) | RESP2/RESP3 parser and writer |
| [`internal/network`](internal/network) | Connections and output buffer limits |
| [`internal/core`](internal/core) | Executor, dispatch, transactions, Pub/Sub, blocking, config, stats |
| [`internal/command`](internal/command) | Command table and handlers |
| [`internal/db`](internal/db) | Keyspace, expiration, memory accounting, eviction |
| [`internal/datastruct`](internal/datastruct) | dict, skiplist, quicklist, set, zset, glob |
| [`internal/persistence`](internal/persistence) | AOF and snapshot files |
| [`internal/replication`](internal/replication) | Replication backlog |

## Performance

Median of 5 rounds on one laptop, with both servers and `redis-benchmark` in Linux containers (50 clients). The ratio to Redis matters more than the absolute numbers, which vary by 10–30% between runs.

| Command | This server | Redis 7.4 | Ratio | Ratio, pipeline of 16 |
|---|---:|---:|---:|---:|
| `SET` | 58,083 req/s | 78,226 req/s | 74% | 74% |
| `GET` | 48,979 req/s | 69,124 req/s | 71% | 71% |
| `INCR` | 61,538 req/s | 72,904 req/s | 84% | 63% |
| `LPUSH` | 66,152 req/s | 72,376 req/s | 91% | 194% |
| `HSET` | 65,573 req/s | 78,328 req/s | 84% | 92% |
| `ZADD` | 53,380 req/s | 75,853 req/s | 70% | 56% |

A CPU profile shows where the gap comes from: socket system calls and switching between goroutines, not the commands. For that reason the server runs Go code on at most 4 threads; set the `GOMAXPROCS` environment variable to change it. A key also takes more memory here: about 242 bytes against 187 in the `maxmemory` run. [docs/BENCHMARK.md](docs/BENCHMARK.md) has every result, the scripts to reproduce them and an analysis (in Vietnamese).

To profile a running server, start it with `REDIS_GO_PPROF=127.0.0.1:6060` and use `go tool pprof http://127.0.0.1:6060/debug/pprof/profile`. The endpoint is off by default and has no authentication, so keep it on loopback.

## Tests

```bash
make test     # unit and integration tests (go-redis against a live server)
make race     # the same with the race detector
make compat   # compare replies with Redis 7.4 (needs Docker)
make crash    # kill -9 during writes, 100 times (needs Docker outside Linux)
make fuzz     # fuzz the protocol parser and the glob matcher
```

The crash test kills the server while clients write, restarts it and checks the data. In a recorded run of 100 rounds with `appendfsync always`, none of the 17,045 acknowledged writes was lost. It kills the process, not the machine, so it does not cover power loss.

The compatibility test runs hand-written scripts, then 60,000 random commands of every group on two interleaved connections, and compares each reply and the whole dataset with Redis. On a difference it prints a shortened sequence that still fails. For a longer run, choose other seeds: `COMPAT_SEED=1000 COMPAT_SEEDS=200 make compat`.

CI runs the race, compatibility, fuzz and crash tests on every pull request, with `golangci-lint` and `govulncheck`. [CONTRIBUTING.md](CONTRIBUTING.md) describes the branches and the pull requests.

## Differences from Redis

- **Not implemented:** Cluster, Sentinel, Lua scripts and functions, streams, bitmaps, HyperLogLog, geo commands, modules, ACL users (only `default` with `requirepass`), keyspace notifications, client-side caching.
- **Missing commands on the supported types:**
  - Keys: `COPY` `DUMP` `MOVE` `RESTORE` `SORT` `SWAPDB` `TOUCH`
  - Strings: `GETSET` `LCS` `SUBSTR`
  - Lists: `BLMPOP` `LMPOP`
  - Hashes: `HRANDFIELD`, and the expiration of single fields (`HEXPIRE`, `HTTL`...)
  - Sets: `SINTERCARD`
  - Sorted sets: `BZMPOP` `BZPOPMAX` `BZPOPMIN` `ZDIFF` `ZDIFFSTORE` `ZINTER` `ZINTERCARD` `ZINTERSTORE` `ZMPOP` `ZRANDMEMBER` `ZUNION` `ZUNIONSTORE`
  - Server: `LATENCY` `MONITOR` `TIME` `WAITAOF`
- **Snapshot files are not interchangeable.** They use this project's own format, so neither server can load the other's, and a real Redis cannot replicate this server or the other way round.
- **Replication is simpler.** A replica cannot have replicas of its own, `PUBLISH` does not reach replicas, a restarted replica always copies the whole dataset, and there is no automatic failover: `REPLICAOF NO ONE` promotes a replica by hand.
- **Snapshots pause the server.** Go cannot `fork()`, so `BGSAVE` and `BGREWRITEAOF` first copy the keyspace in the executor. That took 244 ms for 1 million string keys. The file is then written in the background, except on a replica with the AOF on: after a full resynchronization it writes the new AOF base before it serves clients again.
- **`used_memory` is an estimate of the dataset.** It was within 3% of the live Go heap when measured, but it leaves out client buffers and garbage not yet collected, so the process uses more than `maxmemory`: 130 MiB for a 100 MB limit in the benchmark.
- **No compact encodings.** Small hashes, sets, lists and sorted sets use the full structures, and `OBJECT ENCODING` says so.
- **Sorted set scores follow Redis' small encoding.** Once a sorted set has more than 128 members, or one longer than 64 bytes, Redis can keep a score of `-0` and prints 17 digits in `ZSCAN` (`0.10000000000000001`). Here `-0` is always stored as `0` and `ZSCAN` prints `0.1`.
- **`LSET` with an index beyond 32 bits is out of range.** Redis truncates the index and may overwrite another element.
- **`repl-backlog-size` is at most 1 GB.** The backlog is allocated at once, so a larger value is refused instead of risking the server.
- **Normal clients have an output limit.** A client that leaves more than 256 MB of replies unread is disconnected by default; Redis sets no limit. Before `AUTH` the limit is 1 MB. The limit is checked once a command is done, so a single command with a huge reply can go far past it: `SRANDMEMBER s -60000000` took 1.3 GB before the client was cut off.
- **`client-query-buffer-limit` counts waiting commands only**: those sent while the client is blocked, or queued in `MULTI`. Redis also applies it to a single large command.
- **`COMMAND DOCS` is empty**, and there is no `CONFIG REWRITE`.

## License

[MIT](LICENSE)
