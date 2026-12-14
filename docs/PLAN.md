# Kế hoạch tổng thể: redis-golang

> Mục tiêu: xây dựng một in-memory key-value server **tương thích giao thức Redis** bằng Go,
> dùng được với client thật (`redis-cli`, `go-redis`, `redis-benchmark`), có persistence,
> transaction, pub/sub, blocking command và replication master–replica.

---

## Mục lục

1. [Phạm vi và nguyên tắc](#1-phạm-vi-và-nguyên-tắc)
2. [Kiến trúc tổng thể](#2-kiến-trúc-tổng-thể)
3. [Cấu trúc thư mục](#3-cấu-trúc-thư-mục)
4. [Nghiệp vụ chi tiết từng module](#4-nghiệp-vụ-chi-tiết-từng-module)
5. [Lộ trình theo giai đoạn](#5-lộ-trình-theo-giai-đoạn)
6. [Chiến lược kiểm thử](#6-chiến-lược-kiểm-thử)
7. [Hiệu năng và benchmark](#7-hiệu-năng-và-benchmark)
8. [Môi trường phát triển (Windows)](#8-môi-trường-phát-triển-windows)
9. [Rủi ro và quyết định kỹ thuật](#9-rủi-ro-và-quyết-định-kỹ-thuật)
10. [Gợi ý trình bày trên CV](#10-gợi-ý-trình-bày-trên-cv)

---

## 1. Phạm vi và nguyên tắc

### 1.1 Trong phạm vi

| Nhóm | Nội dung |
|---|---|
| Giao thức | RESP2 đầy đủ, RESP3 (qua `HELLO 3`), inline command, pipelining |
| Kiểu dữ liệu | String, List, Hash, Set, Sorted Set |
| Keyspace | 16 database (`SELECT`), TTL, `SCAN`, `KEYS`, `RENAME`, `TYPE` |
| Hết hạn | Xoá lười (lazy) + xoá chủ động (active expire cycle) |
| Bộ nhớ | `maxmemory` + các chính sách eviction (LRU/LFU xấp xỉ, random, ttl) |
| Persistence | AOF (multi-part như Redis 7) + RDB snapshot |
| Transaction | `MULTI` / `EXEC` / `DISCARD` / `WATCH` |
| Pub/Sub | `SUBSCRIBE`, `PSUBSCRIBE`, `PUBLISH` |
| Blocking | `BLPOP`, `BRPOP`, `BLMOVE` (tuỳ chọn) |
| Replication | Master → replica: full sync, partial sync (backlog), `WAIT` |
| Vận hành | `INFO`, `CONFIG GET/SET`, `CLIENT`, `SLOWLOG`, `SHUTDOWN`, `requirepass`/`AUTH` |

### 1.2 Ngoài phạm vi (ghi rõ trong README)

- Redis Cluster (16384 slot), Sentinel, Lua scripting / Functions, Streams, Modules, ACL đầy đủ (chỉ có `requirepass` với user `default`).
- Các kiểu đặc biệt: Bitmap (`SETBIT`, `BITCOUNT`...), HyperLogLog, Geo.
- `SORT`, `OBJECT`/`DEBUG` ngoài các subcommand nêu ở §4.6, `SWAPDB`, `MOVE`, `COPY`.
- Keyspace notifications (`notify-keyspace-events`), client-side caching (`CLIENT TRACKING`).
- Lan truyền `PUBLISH` sang replica; replica nhiều tầng (replica của replica); I/O threads.
- Định dạng RDB tương thích byte-by-byte với Redis thật (để ở mục mở rộng).

### 1.3 Nguyên tắc (rút kinh nghiệm từ kafka-golang)

1. **Chỉ ghi vào README những tính năng đã chạy end-to-end**, không để khung tính năng nằm đó mà không dùng tới.
2. **Tính tương thích phải được chứng minh bằng client thật**: mỗi lệnh có integration test dùng `go-redis`.
3. **Thông báo lỗi giống Redis từng chữ** (client và người dùng dựa vào đó).
4. **Mỗi con số hiệu năng đều có lệnh benchmark tái hiện được** và có số liệu Redis thật để so sánh.
5. Core server **không dùng thư viện ngoài**; thư viện ngoài chỉ dùng trong test (`go-redis`).

---

## 2. Kiến trúc tổng thể

### 2.1 Mô hình đồng thời: I/O nhiều goroutine, thực thi một goroutine

Redis thật chạy lệnh trên **một luồng duy nhất**. Mọi tính chất quan trọng đều dựa trên điều này:
lệnh atomic, `MULTI/EXEC` không bị xen ngang, `INCR` không cần lock.
Dự án giữ nguyên tính chất đó:

```
               ┌──────────────┐   Command batch   ┌─────────────────────────────┐
 client A ───► │ reader gor.  │ ────────────────► │                             │
               └──────────────┘                   │    EXECUTOR (1 goroutine)    │
               ┌──────────────┐                   │  - bảng lệnh, keyspace       │
 client B ───► │ reader gor.  │ ────────────────► │  - transaction, watch        │
               └──────────────┘                   │  - blocking, pub/sub         │
                                                  │  - propagate → AOF/replica   │
               ┌──────────────┐   Reply bytes     │  - cron (hz = 10)            │
 client A ◄─── │ writer gor.  │ ◄──────────────── │                             │
               └──────────────┘                   └──────────────┬──────────────┘
                                                                 │ job (fsync, rewrite,
                                                                 ▼ snapshot, gửi RDB)
                                                  ┌─────────────────────────────┐
                                                  │ Background workers          │
                                                  └─────────────────────────────┘
```

- **Reader goroutine** (mỗi kết nối 1 cái): đọc socket, parse RESP, gom nhiều lệnh pipeline thành **một batch** rồi gửi vào channel của executor. Một batch đi một lần qua channel, nhờ vậy chi phí chuyển giữa các goroutine được chia đều cho nhiều lệnh.
- **Executor** (duy nhất): vòng lặp `select` trên channel lệnh, ticker cron, channel kết quả của job nền và timer cho blocking. **Dữ liệu chỉ được chạm vào tại đây, nên không cần mutex.**
- **Writer goroutine** (mỗi kết nối 1 cái): nhận các byte reply và ghi ra socket bằng `bufio.Writer`, flush khi hàng đợi rỗng. Executor **không bao giờ chờ** một client chậm: nếu hàng đợi output vượt giới hạn thì ngắt kết nối client đó (giống `client-output-buffer-limit`).
- **Background workers**: những việc tốn I/O như fsync, ghi snapshot hay gửi RDB cho replica. Kết quả được báo về executor qua channel.

> Phương án thay thế là map chia shard, mỗi shard có mutex riêng. Throughput đa lõi cao hơn,
> nhưng `MULTI/EXEC`, `WATCH`, lệnh nhiều key và blocking sẽ phức tạp hơn nhiều. **Không chọn.**

### 2.2 Vòng đời một lệnh

```
socket → resp.Reader → []Command → executor
   → tra bảng lệnh (tên, arity, flags)
   → kiểm tra: AUTH? đang MULTI? đang subscribe? replica read-only? OOM?
   → (nếu cần) eviction để giải phóng bộ nhớ
   → handler(ctx, args) → ghi reply vào output buffer của client
   → nếu là lệnh ghi: dirty++, touch WATCH, propagate (AOF + replica), đánh thức blocking
   → ghi slowlog nếu chậm, cập nhật thống kê
```

### 2.3 Server cron (giống `serverCron`, `hz = 10`)

Chạy mỗi 100ms trong executor:
- Active expire cycle (giới hạn thời gian mỗi lần chạy).
- Fsync AOF nếu `appendfsync everysec`.
- Kiểm tra điều kiện `save` để kích hoạt snapshot RDB.
- Kiểm tra AOF rewrite tự động (`auto-aof-rewrite-percentage`).
- Ngắt client idle (`timeout`), gửi `REPLCONF ACK` (phía replica), ping replica (phía master).
- Cập nhật thống kê: ops/sec, ước lượng bộ nhớ.

---

## 3. Cấu trúc thư mục

```
redis-golang/
├── cmd/
│   └── redis-server/
│       └── main.go              # parse flag + file config, khởi động server, bắt tín hiệu
├── internal/
│   ├── config/
│   │   ├── config.go            # struct Config, giá trị mặc định
│   │   ├── parser.go            # đọc file dạng redis.conf
│   │   └── runtime.go           # CONFIG GET/SET: tham số nào đổi được lúc chạy
│   ├── resp/
│   │   ├── reader.go            # parse RESP2/RESP3 + inline, giới hạn kích thước
│   │   ├── writer.go            # encode reply theo protocol version của client
│   │   ├── value.go             # kiểu Value dùng chung
│   │   └── reader_fuzz_test.go  # go test -fuzz
│   ├── network/
│   │   ├── listener.go          # TCP accept, maxclients
│   │   └── conn.go              # reader/writer goroutine, output buffer limit
│   ├── core/
│   │   ├── server.go            # struct Server, vòng lặp executor
│   │   ├── client.go            # trạng thái client: db, multi, watch, subs, blocked, resp ver
│   │   ├── cron.go              # serverCron
│   │   ├── dispatch.go          # kiểm tra trước khi gọi handler, call(), propagate
│   │   └── shutdown.go
│   ├── command/
│   │   ├── registry.go          # bảng lệnh: name, arity, flags, key spec, handler
│   │   ├── connection.go        # PING ECHO SELECT AUTH HELLO QUIT RESET CLIENT
│   │   ├── keys.go              # DEL EXISTS TYPE EXPIRE TTL PERSIST RENAME KEYS SCAN OBJECT ...
│   │   ├── string.go            # SET GET INCR APPEND GETRANGE MSET ...
│   │   ├── list.go              # LPUSH RPOP LRANGE LINSERT LMOVE BLPOP ...
│   │   ├── hash.go              # HSET HGET HGETALL HINCRBY HSCAN ...
│   │   ├── set.go               # SADD SMEMBERS SINTER SUNION SPOP SSCAN ...
│   │   ├── zset.go              # ZADD ZRANGE ZRANK ZSCORE ZRANGEBYSCORE ZSCAN ...
│   │   ├── txn.go               # MULTI EXEC DISCARD WATCH UNWATCH
│   │   ├── pubsub.go            # SUBSCRIBE PSUBSCRIBE PUBLISH PUBSUB ...
│   │   ├── server.go            # INFO CONFIG DBSIZE FLUSHDB FLUSHALL SAVE BGSAVE MEMORY ...
│   │   └── replication.go       # REPLICAOF REPLCONF PSYNC WAIT ROLE
│   ├── db/
│   │   ├── db.go                # Database: dict + expires; lookupRead/lookupWrite
│   │   ├── object.go            # Object{Type, Value, LRU/LFU}
│   │   ├── expire.go            # lazy expire + active expire cycle
│   │   ├── evict.go             # maxmemory, các policy, eviction pool
│   │   └── watch.go             # map key → danh sách client đang WATCH
│   ├── datastruct/
│   │   ├── dict/                # hash table riêng: rehash dần, SCAN cursor đảo bit
│   │   ├── skiplist/            # skiplist cho zset (có span để tính rank)
│   │   ├── quicklist/           # list: deque theo khối (hoặc ring buffer)
│   │   ├── set/                 # set (tuỳ chọn intset cho tập số nhỏ)
│   │   └── glob/                # so khớp pattern: * ? [a-z] [^x] \
│   ├── blocking/
│   │   └── blocking.go          # key → hàng đợi client FIFO, timeout heap
│   ├── pubsub/
│   │   └── pubsub.go            # channel → clients, pattern → clients
│   ├── persistence/
│   │   ├── aof/
│   │   │   ├── writer.go        # buffer, chính sách fsync
│   │   │   ├── loader.go        # replay khi khởi động, xử lý đuôi file bị cụt
│   │   │   ├── rewrite.go       # BGREWRITEAOF
│   │   │   └── manifest.go      # base + incr + manifest (giống Redis 7)
│   │   └── rdb/
│   │       ├── encoder.go       # snapshot → file (magic, version, CRC)
│   │       └── decoder.go
│   ├── replication/
│   │   ├── master.go            # quản lý replica, backlog, propagate
│   │   ├── replica.go           # handshake, nhận RDB, áp stream lệnh
│   │   └── backlog.go           # ring buffer có offset
│   └── stats/
│       ├── info.go              # sinh nội dung INFO
│       └── slowlog.go
├── test/
│   └── integration/             # test dùng go-redis chạy với server thật
├── scripts/
│   ├── bench.sh                 # chạy redis-benchmark với cả hai server
│   └── crash_test.sh            # kill -9 khi đang ghi, kiểm tra khôi phục
├── docs/
│   ├── PLAN.md                  # tài liệu này
│   ├── ARCHITECTURE.md
│   └── BENCHMARK.md
├── redis.conf.example
├── Dockerfile                   # build GOOS=linux cho crash test / benchmark
├── docker-compose.yml           # server Go + redis:7 tham chiếu cùng một mạng
├── Makefile
├── .github/workflows/ci.yml     # vet, test -race, fuzz ngắn, integration
├── go.mod
└── README.md
```

**Vì sao chia như vậy:**

- `resp`, `datastruct` **không phụ thuộc gì** trong dự án nên test độc lập được và tái sử dụng được.
- `db` chỉ biết về dữ liệu, không biết về mạng. `command` chỉ biết `db` và `client`, nên test handler được mà không cần socket.
- `core` là nơi duy nhất ghép tất cả lại; toàn bộ trạng thái thay đổi được nằm dưới quyền executor.
- `persistence` và `replication` cùng ăn **một luồng propagate**, nên AOF và replica luôn thấy cùng một chuỗi thay đổi.

---

## 4. Nghiệp vụ chi tiết từng module

### 4.1 RESP (giao thức)

**RESP2** (mặc định):

| Ký tự đầu | Kiểu | Ví dụ |
|---|---|---|
| `+` | Simple string | `+OK\r\n` |
| `-` | Error | `-ERR unknown command 'foo'\r\n` |
| `:` | Integer | `:1000\r\n` |
| `$` | Bulk string | `$5\r\nhello\r\n`, null: `$-1\r\n` |
| `*` | Array | `*2\r\n$3\r\nGET\r\n$1\r\nk\r\n`, null array: `*-1\r\n` |

**RESP3** (sau khi client gửi `HELLO 3`) thêm các kiểu: `_` null, `#` boolean, `,` double, `%` map, `~` set, `>` push (dùng cho pub/sub). Writer phải encode **theo phiên bản của từng client**. Ví dụ `HGETALL` trả array phẳng với RESP2 nhưng trả map với RESP3.

**Inline command**: khi dòng không bắt đầu bằng `*`, tách theo khoảng trắng (`PING\r\n` gõ qua telnet).

**Giới hạn bảo vệ** (tránh hết RAM khi gặp độ dài giả mạo):
- Bulk string tối đa `proto-max-bulk-len` (mặc định 512MB).
- Số phần tử array có giới hạn trên. Chỉ cấp phát theo dữ liệu đã đọc thực tế, không `make` theo con số client gửi lên.
- Query buffer mỗi client có giới hạn (`client-query-buffer-limit`).
- Lỗi giao thức: trả `-ERR Protocol error: ...` rồi **đóng kết nối**.

**Pipelining**: reader đọc hết những gì đang có trong buffer thành nhiều lệnh, writer flush một lần. Đây là yếu tố hiệu năng quan trọng nhất (`redis-benchmark -P 16`).

### 4.2 Bảng lệnh và dispatch

Mỗi lệnh khai báo:

```go
type Command struct {
    Name     string
    Arity    int      // >0: đúng N tham số; <0: tối thiểu |N|. Tính cả tên lệnh.
    Flags    Flags    // Write, ReadOnly, DenyOOM, Admin, PubSub, NoScript, Loading, Stale, Fast, Blocking
    FirstKey int      // vị trí key đầu, 0 nếu không có key
    LastKey  int      // -1 = đến cuối
    Step     int
    Handler  func(c *Client, args [][]byte)
}
```

Thứ tự kiểm tra trong `dispatch` (giống `processCommand` của Redis):

1. Lệnh không tồn tại → `-ERR unknown command 'xxx', with args beginning with: ...`
2. Sai số tham số → `-ERR wrong number of arguments for 'get' command`
3. Chưa `AUTH` khi có `requirepass` → `-NOAUTH Authentication required.` Trước khi xác thực **chỉ cho phép** `AUTH`, `HELLO`, `QUIT`, `RESET`.
4. Server đang nạp AOF/RDB lúc khởi động và lệnh không có flag `Loading` → `-LOADING Redis is loading the dataset in memory`. Chỉ các lệnh như `PING`, `INFO`, `QUIT`, `SHUTDOWN` được chạy trong lúc này.
5. Client đang ở chế độ subscribe (RESP2) mà gửi lệnh không cho phép → lỗi.
6. Replica nhận lệnh ghi từ client thường → `-READONLY You can't write against a read only replica.`
7. Hết bộ nhớ và lệnh có flag `DenyOOM` → chạy eviction; nếu vẫn không đủ → `-OOM command not allowed when used memory > 'maxmemory'.`
8. Đang `MULTI` và lệnh không phải `EXEC/DISCARD/MULTI/WATCH` → xếp hàng, trả `+QUEUED`.
9. Gọi handler, đo thời gian, propagate nếu dữ liệu thay đổi.

**Thời gian logic**: executor đọc đồng hồ **một lần trước mỗi lệnh** (với `MULTI/EXEC` là một lần cho cả khối) rồi dùng giá trị đó cho mọi phép kiểm tra hết hạn trong lệnh. Nhờ vậy một key không thể "vừa còn vừa hết hạn" trong cùng một lệnh hay transaction (giống `server.mstime` của Redis). Các hàm của `db` nhận thời gian qua tham số, không tự gọi `time.Now()`, nên test được bằng đồng hồ giả.

**Lệnh "bắt tay" mà client thật gửi khi kết nối** (phải xử lý, nếu không client sẽ chạy lỗi hoặc rơi về chế độ khác):
- `go-redis` v9 gửi `HELLO 3 [AUTH <user> <pass>] [SETNAME <name>]` (nếu bị lỗi thì tự quay về RESP2 và gửi `AUTH` riêng) và `CLIENT SETINFO` (bỏ qua lỗi).
  - Trước giai đoạn có RESP3: trả lỗi cho `HELLO` để client tự quay về.
  - Từ khi có RESP3: `HELLO` phải xử lý đủ cả `AUTH` và `SETNAME`. Sai mật khẩu → `-WRONGPASS invalid username-password pair or user is disabled.` Phiên bản giao thức không hỗ trợ → `-NOPROTO`.
- `redis-cli` 7+ gửi `COMMAND DOCS` để hiện gợi ý; trả mảng rỗng là đủ.
- `RESET`: thoát `MULTI`, bỏ `WATCH`, huỷ mọi subscription, về DB 0, về RESP2, huỷ xác thực (nếu có `requirepass`), trả `+RESET`.

### 4.3 Keyspace và database

- 16 database độc lập, mỗi database có **hai bảng**: `dict` (key → Object) và `expires` (key → thời điểm hết hạn, ms unix).
- Mỗi key giữ **đúng một kiểu**. Sai kiểu → `-WRONGTYPE Operation against a key holding the wrong kind of value`.
- `lookupKeyRead/Write`: kiểm tra hết hạn trước khi trả về (lazy expire), cập nhật LRU/LFU, tăng `keyspace_hits/misses`.
- Container rỗng thì **tự xoá key** (ví dụ `LPOP` phần tử cuối cùng thì key biến mất). Đây là hành vi Redis mà nhiều bản clone làm sai.
- `EXISTS k k` trả `2` (đếm trùng). `DEL` trả số key thực sự đã xoá.
- `RENAME` giữ nguyên TTL; `SET` thường **xoá TTL** (trừ khi có `KEEPTTL`).

**SCAN**: client giữ cursor; mọi phần tử tồn tại suốt quá trình duyệt **phải được trả ít nhất một lần**, kể cả khi bảng đang rehash. Redis dùng thuật toán **cursor đảo bit** trên hash table có kích thước luỹ thừa 2. Map của Go không cho thứ tự ổn định, vì vậy:
- **MVP**: chụp danh sách key khi bắt đầu SCAN. Đơn giản nhưng tốn bộ nhớ và chưa giống thật.
- **Bản chuẩn**: tự cài `datastruct/dict` (bucket luỹ thừa 2, rehash dần qua 2 bảng, cursor đảo bit). Đây là điểm kỹ thuật đáng giá để nói khi phỏng vấn.

`KEYS pattern` và `SCAN MATCH` dùng chung `glob`: `*`, `?`, `[abc]`, `[^a]`, `[a-z]`, `\` để escape.

### 4.4 Các kiểu dữ liệu

| Kiểu | Cấu trúc trong Go | Ghi chú nghiệp vụ |
|---|---|---|
| String | `[]byte`; tuỳ chọn lưu `int64` khi giá trị là số nguyên | `INCR` trên giá trị không phải số → `-ERR value is not an integer or out of range`; tràn int64 cũng lỗi. `SETRANGE`/`APPEND` giới hạn 512MB |
| List | Quicklist (danh sách liên kết các khối slice) hoặc ring buffer deque | `LPUSH`/`RPOP` O(1); `LRANGE` hỗ trợ chỉ số âm; `LINSERT`, `LREM`, `LPOS`, `LMOVE` |
| Hash | `map[string][]byte` | `HSET` trả số field **mới**; `HINCRBY`, `HSCAN` |
| Set | `map[string]struct{}`, tuỳ chọn intset | `SINTER` duyệt từ tập nhỏ nhất; `SPOP`/`SRANDMEMBER` (số âm cho phép trùng) |
| Sorted Set | **Skiplist + map member→score** | Xem chi tiết bên dưới |

**Sorted Set**, phần khó và đáng làm kỹ nhất:
- Skiplist: tối đa 32 tầng, xác suất lên tầng p = 0.25. Mỗi node lưu `span` ở từng tầng để tính `ZRANK` trong O(log N).
- Thứ tự: theo **score**, nếu bằng score thì so **member theo từ điển**.
- Map `member → score` để `ZSCORE` chạy O(1).
- `ZADD` có các cờ `NX | XX | GT | LT | CH | INCR`, trả số phần tử được thêm (hoặc thay đổi, nếu có `CH`).
- Khoảng: `ZRANGE ... BYSCORE/BYLEX/REV LIMIT`, khoảng loại trừ `(1.5`, vô cực `-inf` `+inf`.
- Score là float64; trả `NaN` thì báo lỗi. Format số trong reply phải giống Redis (ví dụ `1`, không phải `1.000000`).

### 4.5 Hết hạn (expiration)

- Lưu **thời điểm tuyệt đối** (ms). `EXPIRE`/`PEXPIRE`/`EXPIREAT`/`PEXPIREAT` đều quy về `PEXPIREAT`. Hỗ trợ các cờ `NX XX GT LT` (Redis 7).
- `TTL` trả `-2` nếu key không tồn tại, `-1` nếu không có TTL.
- TTL ≤ 0 khi `EXPIRE` thì **xoá key luôn**.
- **Lazy**: mỗi lần truy cập kiểm tra hết hạn rồi mới xoá.
- **Active cycle** (trong cron): với mỗi DB, lấy ngẫu nhiên ~20 key từ `expires`, xoá key đã hết hạn. Nếu tỷ lệ key hết hạn còn cao thì lặp tiếp, nhưng **dừng khi vượt ngân sách thời gian** để không làm nghẽn executor.
- Khi xoá do hết hạn: propagate `DEL` (hoặc `UNLINK`) sang AOF/replica, và chạm WATCH.
- **Trên replica**: không tự xoá key mà chờ `DEL` từ master, nhưng khi đọc vẫn trả nil cho key đã hết hạn về mặt logic.

### 4.6 Bộ nhớ và eviction

- Go có GC nên không đo bộ nhớ chính xác như `zmalloc`. Có hai cách:
  1. Ước lượng theo từng object (kích thước key, value, overhead cấu trúc), cộng/trừ mỗi khi ghi. Nhanh nhưng là xấp xỉ.
  2. `runtime.ReadMemStats` trong cron. Chính xác hơn nhưng tốn kém và có độ trễ.
  → Dùng (1) để quyết định eviction, (2) để hiển thị `INFO memory`. **Ghi rõ đây là ước lượng.**
- Các policy: `noeviction` (mặc định), `allkeys-lru`, `volatile-lru`, `allkeys-lfu`, `volatile-lfu`, `allkeys-random`, `volatile-random`, `volatile-ttl`.
- LRU/LFU **xấp xỉ bằng lấy mẫu** (`maxmemory-samples 5`) kèm một eviction pool nhỏ, giống Redis, không duy trì danh sách LRU toàn cục.
- LFU: bộ đếm logarit 8 bit, giảm dần theo thời gian (`lfu-log-factor`, `lfu-decay-time`).
- **Hệ quả của một lần eviction** (giống hệt khi key hết hạn):
  - Propagate `DEL k` sang AOF và replica (xem §4.10).
  - Chạm WATCH: client nào đang `WATCH k` sẽ bị đánh dấu dirty.
  - Tăng `evicted_keys` trong `INFO stats`.
- **Replica không tự eviction** (`replica-ignore-maxmemory yes`, mặc định của Redis): replica chỉ xoá key khi nhận `DEL` từ master, nếu không dữ liệu hai bên sẽ lệch.
- **Lệnh để kiểm chứng** (chỉ làm các subcommand này):
  - `OBJECT ENCODING k`, `OBJECT IDLETIME k` (chế độ LRU), `OBJECT FREQ k` (chế độ LFU; nếu không ở chế độ LFU thì báo lỗi như Redis).
  - `MEMORY USAGE k`: trả số byte ước lượng của key, dùng chung hàm ước lượng ở trên.

### 4.7 Transaction

- `MULTI` → client vào trạng thái queue. Các lệnh tiếp theo trả `+QUEUED`.
- **Lỗi lúc xếp hàng** (sai cú pháp, sai arity, lệnh không tồn tại) → đánh dấu transaction hỏng, `EXEC` trả `-EXECABORT Transaction discarded because of previous errors.`
- **Lỗi lúc chạy** (ví dụ `WRONGTYPE`) **không rollback**: các lệnh khác vẫn chạy, mảng kết quả chứa lỗi ở đúng vị trí.
- `WATCH k`: khi bất kỳ lệnh ghi nào chạm `k` (kể cả hết hạn, `FLUSHDB`, client khác), mọi client đang watch `k` bị đánh dấu dirty, và `EXEC` của họ trả **null array**.
- `EXEC`/`DISCARD` luôn `UNWATCH`. Không cho `WATCH` bên trong `MULTI`.
- Lệnh blocking trong `MULTI` chạy như bản không blocking.
- Propagate cả khối được bọc trong `MULTI ... EXEC` để AOF/replica áp dụng atomic.

### 4.8 Pub/Sub

- `SUBSCRIBE ch...`, `PSUBSCRIBE pattern...`, `UNSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH ch msg` (trả số client đã nhận), `PUBSUB CHANNELS/NUMSUB/NUMPAT`.
- Định dạng tin nhắn: `["message", channel, payload]` hoặc `["pmessage", pattern, channel, payload]`. RESP3 dùng kiểu push `>`.
- Ở RESP2, client đang subscribe chỉ được gọi `(P)SUBSCRIBE`, `(P)UNSUBSCRIBE`, `PING`, `QUIT`, `RESET`.
- Pub/sub **không lưu trữ**: subscriber không online thì mất tin.
- Subscriber chậm làm output buffer phình ra → ngắt kết nối khi vượt giới hạn (mặc định của Redis: 32MB cứng, hoặc 8MB kéo dài 60 giây).

### 4.9 Blocking command

- `BLPOP k1 k2 timeout`: nếu có key không rỗng thì trả ngay. Nếu không, client bị **chặn**: đăng ký vào hàng đợi FIFO của từng key và **không trả reply**.
- Khi một lệnh ghi đẩy dữ liệu vào key có client đang chờ, key được đưa vào danh sách "ready keys". **Sau khi lệnh hiện tại chạy xong**, executor phục vụ các client đang chờ theo thứ tự FIFO.
- Timeout lưu trong min-heap; executor xử lý khi đến hạn và trả null. `timeout 0` nghĩa là chờ mãi.
- Propagate: ghi vào AOF/replica **hiệu ứng thực tế** (ví dụ `LPOP k`), không ghi `BLPOP`.
- Client ngắt kết nối khi đang bị chặn → gỡ khỏi mọi hàng đợi.

### 4.10 Propagation (nền chung cho AOF và replication)

Nguyên tắc: **ghi lại hiệu ứng có tính tất định, không ghi lại lệnh gốc** khi lệnh gốc không tất định:

| Lệnh gốc | Được propagate thành |
|---|---|
| `EXPIRE k 10` | `PEXPIREAT k <ms tuyệt đối>` |
| `SET k v EX 10` | `SET k v PXAT <ms tuyệt đối>` |
| `INCRBYFLOAT k 1.5` | `SET k <giá trị kết quả> KEEPTTL` |
| `SPOP s` | `SREM s <phần tử đã lấy>` |
| `BLPOP` | `LPOP` |
| Key hết hạn | `DEL k` |
| Key bị eviction (maxmemory) | `DEL k` |
| Lệnh ghi không làm thay đổi dữ liệu | không propagate |

Nếu không làm vậy, việc replay AOF hoặc chạy trên replica sẽ cho **kết quả khác master**.

**Chèn `SELECT` khi đổi database.** Luồng propagate là **một luồng duy nhất** cho cả 16 DB, nên nó phải tự nhớ "DB cuối cùng đã ghi ra". Khi lệnh tiếp theo thuộc DB khác, chèn thêm `SELECT <n>` vào trước:

```
client A (DB 0): SET a 1      →  SELECT 0, SET a 1
client B (DB 3): SET b 2      →  SELECT 3, SET b 2
client A (DB 0): SET c 3      →  SELECT 0, SET c 3
```

- AOF và replication **theo dõi riêng** DB cuối cùng của mình. Khi mở file AOF incr mới, khi bắt đầu rewrite, khi replica mới kết nối hoặc sau full sync, đặt lại thành "chưa biết" để lệnh đầu tiên luôn có `SELECT`.
- Lệnh `SELECT` của client **không** được propagate; chỉ có `SELECT` do luồng propagate tự chèn.
- Key bị xoá do hết hạn hoặc eviction cũng phải có `SELECT` đúng DB của key đó.
- Thiếu bước này thì khi replay AOF hoặc trên replica, mọi lệnh đều rơi vào DB 0.

### 4.11 AOF (Append-Only File)

- Mỗi lệnh ghi (sau khi propagate) được encode RESP và nối vào buffer, flush xuống file trước khi trả reply hoặc trong cron.
- Chính sách `appendfsync`:
  - `always`: fsync trước khi trả lời client. An toàn nhất nhưng chậm. Dùng **group commit** như Redis (`beforeSleep`): executor xử lý xong cả batch lệnh, ghi AOF, fsync **một lần**, rồi mới giao reply của cả batch cho writer goroutine. Nếu fsync từng lệnh thì throughput bị giới hạn ở khoảng 1 lệnh / 1 lần fsync. Reply của lệnh ghi **tuyệt đối không** được gửi ra socket trước khi fsync xong, vì đó là điều crash test ở giai đoạn 3 kiểm tra.
  - `everysec` (mặc định): worker nền fsync mỗi giây; mất tối đa khoảng 1–2 giây dữ liệu.
  - `no`: để hệ điều hành tự flush.
- **Khởi động**: replay qua cùng đường `dispatch` với một "fake client". Nếu đuôi file bị cụt (do crash) và `aof-load-truncated yes` thì cắt phần hỏng, ghi log cảnh báo và tiếp tục chạy.
  - Trong lúc nạp (AOF hoặc RDB), server **vẫn nhận kết nối** nhưng trả `-LOADING` cho phần lớn lệnh (xem §4.2). `INFO persistence` báo `loading:1`. Executor nạp theo từng khối và xen kẽ phục vụ client, để kết nối mới không bị treo.
  - Lệnh replay **không** được propagate ngược lại vào AOF.
- **Rewrite (`BGREWRITEAOF`)**, cấu trúc multi-part như Redis 7:
  ```
  appendonlydir/
    appendonly.aof.1.base.rdb    # snapshot tại thời điểm rewrite
    appendonly.aof.1.incr.aof    # các lệnh sau thời điểm đó
    appendonly.aof.manifest      # danh sách file đang có hiệu lực
  ```
  Các bước: mở file incr **mới** cho lệnh tiếp theo → tạo snapshot dữ liệu → worker nền ghi file base → ghi manifest mới vào file tạm, fsync rồi **rename (atomic)** → xoá file cũ.
- **Khác biệt quan trọng với Redis**: Redis dùng `fork()` để có snapshot copy-on-write miễn phí; Go **không fork được**. Các lựa chọn:
  1. Executor sao chép toàn bộ dataset (dừng ngắn, tốn gấp đôi RAM tạm thời). Đơn giản, dùng cho MVP.
  2. Cấu trúc dữ liệu bất biến/persistent (copy-on-write ở mức node). Phức tạp, dùng cho bản nâng cao.
  → Chọn (1) trước, đo thời gian dừng và ghi vào `BENCHMARK.md`.

### 4.12 RDB snapshot

- `SAVE` (chặn), `BGSAVE` (nền), `LASTSAVE`, điều kiện tự động `save 3600 1 300 100 60 10000`.
- Định dạng file riêng: `magic "RGODB"` + version + từng DB (opcode select DB, kiểu, key, value, TTL) + **checksum CRC64** ở cuối.
- Luôn ghi ra file tạm → `fsync` → `rename` thay thế file cũ. Không bao giờ ghi đè trực tiếp lên file đang dùng.
- Khi khởi động: nếu bật AOF thì nạp từ AOF (dữ liệu mới hơn), ngược lại nạp RDB.
- Mở rộng: tương thích định dạng RDB thật (`REDIS0011`) để nạp được dump từ Redis.

### 4.13 Replication master → replica

**Handshake (replica chủ động):**
```
replica → PING                                  master → +PONG
replica → AUTH <masterauth>          (nếu cần)
replica → REPLCONF listening-port <port>        master → +OK
replica → REPLCONF capa psync2                  master → +OK
replica → PSYNC <replid> <offset>  (lần đầu: PSYNC ? -1)
```

**Full resync**: master trả `+FULLRESYNC <replid> <offset>` → tạo snapshot → gửi `$<len>\r\n<bytes RDB>` (**không có CRLF ở cuối**) → sau đó stream liên tục các lệnh ghi đã propagate. Replica xoá sạch dữ liệu cũ, nạp RDB, rồi áp dụng stream.

**Partial resync**: master giữ **replication backlog** (ring buffer, mặc định 1MB, có offset toàn cục). Khi replica kết nối lại với `PSYNC <replid> <offset>` và offset còn nằm trong backlog thì master trả `+CONTINUE` và chỉ gửi phần còn thiếu.

**Giữ đồng bộ:**
- Replica gửi `REPLCONF ACK <offset>` mỗi giây; master biết từng replica đang ở đâu.
- `WAIT numreplicas timeout`: chặn client cho đến khi đủ số replica ACK offset hiện tại. Khi có client đang chờ `WAIT`, master gửi `REPLCONF GETACK *` cho các replica (một lần mỗi vòng lặp executor), để không phải chờ đến lần ACK định kỳ tiếp theo. `WAIT` chỉ giảm khả năng mất dữ liệu, **không** biến Redis thành hệ nhất quán mạnh (strong consistency).
- Hết hạn và eviction **chỉ do master quyết định**: replica không tự xoá key (xem §4.5, §4.6), chỉ xoá khi nhận `DEL` trong luồng lệnh.
- Replica mặc định read-only; `ROLE` và `INFO replication` hiển thị trạng thái.
- `REPLICAOF NO ONE` để chuyển replica thành master.

### 4.14 Vận hành và quản trị

- **Config**: đọc file kiểu `redis.conf` (`port 6380`, `appendonly yes`...), flag dòng lệnh ghi đè file. `CONFIG GET pattern`, `CONFIG SET` cho các tham số được phép đổi lúc chạy.
- **Client**: `CLIENT LIST/ID/SETNAME/GETNAME/KILL`, `maxclients` (mặc định 10000; vượt thì trả `-ERR max number of clients reached`), `timeout` cho client idle.
- **Bảo mật**: `requirepass` + `AUTH`; mặc định chỉ bind `127.0.0.1` (giống protected mode).
- **INFO** các section: `server`, `clients`, `memory`, `persistence`, `stats`, `replication`, `keyspace`. Định dạng `key:value\r\n`, nhiều công cụ giám sát parse theo đúng định dạng này.
- **SLOWLOG GET/LEN/RESET** theo `slowlog-log-slower-than`.
- **SHUTDOWN [SAVE|NOSAVE]** và SIGTERM/SIGINT: ngừng nhận client → flush + fsync AOF → lưu RDB nếu cấu hình → đóng kết nối.

---

## 5. Lộ trình theo giai đoạn

Ước lượng cho một người làm bán thời gian (~17 giờ/tuần). Mỗi giai đoạn có **tiêu chí hoàn thành (DoD)** rõ ràng. Số tuần dưới đây khớp với ROADMAP.md.

> Bảng chi tiết theo từng feature, có ngày cụ thể và trạng thái: xem [ROADMAP.md](ROADMAP.md).

### Giai đoạn 0: Nền móng (1 tuần)
- Khởi tạo `go.mod`, Makefile, CI (`go vet`, `go test -race`).
- `resp` reader/writer RESP2 + inline, giới hạn kích thước, fuzz test.
- `network` + `core` executor tối giản, `PING`, `ECHO`, `QUIT`, `COMMAND DOCS` (rỗng), `HELLO` (trả lỗi để client dùng RESP2).
- **DoD**: `redis-cli -p 6380 ping` → `PONG`; `redis-benchmark -t ping -P 16` chạy ổn; fuzz 1 phút không panic.

### Giai đoạn 1: Keyspace + String + TTL (2 tuần)
- Bảng lệnh có arity/flags; thông báo lỗi chuẩn.
- `db` với 16 DB, `SELECT`, lazy expire + active expire cycle, thời gian logic cố định trong mỗi lệnh (§4.2).
- Keyspace đi qua **một interface nhỏ** (`Get/Set/Delete/Len/Scan/RandomKey`): giai đoạn này dùng `map` của Go, giai đoạn 2 thay bằng dict tự cài mà không phải sửa handler.
- Dựng **bản đầu của test so sánh chéo** với container `redis:7` (cùng chuỗi lệnh, so từng reply). Mỗi lệnh mới từ đây trở đi đều được thêm vào bộ so sánh.
- String: `SET` (EX/PX/EXAT/PXAT/NX/XX/KEEPTTL/GET), `GET`, `GETDEL`, `GETEX`, `MSET`, `MGET`, `SETNX`, `INCR/DECR/INCRBY/INCRBYFLOAT`, `APPEND`, `STRLEN`, `GETRANGE`, `SETRANGE`.
- Keys: `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `EXPIRE*`, `TTL/PTTL`, `PERSIST`, `RENAME/RENAMENX`, `KEYS`, `SCAN` (bản MVP), `DBSIZE`, `FLUSHDB/FLUSHALL`, `RANDOMKEY`.
- **DoD**: bộ integration test `go-redis` cho tất cả các lệnh trên đều pass; key hết hạn không bị lộ ra khi đọc; active expire xoá được 1 triệu key có TTL ngắn mà không gây giật.

### Giai đoạn 2: Các kiểu dữ liệu (3 tuần)
- List, Hash, Set, rồi **Sorted Set với skiplist tự cài** (có test xác suất và test so sánh rank với cách sắp xếp đơn giản).
- `HSCAN/SSCAN/ZSCAN`; container rỗng thì tự xoá key; `WRONGTYPE` đúng chỗ.
- Tự cài `dict` với cursor đảo bit cho `SCAN` (thay bản MVP).
- **DoD**: test bảo đảm SCAN không bỏ sót key trong lúc thêm/xoá đồng thời; benchmark `ZADD`/`ZRANGE` với 1 triệu phần tử.

### Giai đoạn 3: Persistence (2 tuần, chia đôi bởi tuần nghỉ Tết)
- Hạ tầng propagate (bảng mục 4.10), **kể cả tự chèn `SELECT` khi đổi DB**.
- AOF: ghi, 3 chế độ fsync (`always` dùng group commit), replay, xử lý đuôi bị cụt, trạng thái `-LOADING`, `BGREWRITEAOF` multi-part.
- RDB: `SAVE`, `BGSAVE`, điều kiện `save`, checksum, ghi file atomic.
- `SHUTDOWN` an toàn.
- **DoD**: `scripts/crash_test.sh` chạy `kill -9` (trong container Linux) giữa lúc ghi liên tục 100 lần; sau khi khởi động lại dữ liệu nhất quán (với `always` thì không mất lệnh nào đã được trả OK). Test ghi xen kẽ vào nhiều DB rồi replay AOF: từng DB khớp đúng.

### Giai đoạn 4: Transaction, Pub/Sub, Blocking (2 tuần)
- `MULTI/EXEC/DISCARD/WATCH/UNWATCH` theo đúng mục 4.7.
- Pub/Sub kèm giới hạn output buffer.
- `BLPOP/BRPOP/BLMOVE` với timeout heap.
- RESP3 qua `HELLO 3` (map, push, double, null), `HELLO` xử lý đủ `AUTH` và `SETNAME`.
- `RESET`.
- **DoD**: test đồng thời (nhiều goroutine `go-redis`) với `-race`: WATCH phát hiện xung đột; BLPOP phục vụ đúng FIFO; subscriber chậm bị ngắt mà server không bị ảnh hưởng.

### Giai đoạn 5: Bộ nhớ và vận hành (2 tuần)
- Ước lượng bộ nhớ, `MEMORY USAGE`, `maxmemory` + các policy eviction (LRU/LFU lấy mẫu); eviction propagate `DEL` và chạm WATCH; `OBJECT ENCODING/IDLETIME/FREQ`.
- `INFO`, `CONFIG GET/SET`, file config, `CLIENT *`, `SLOWLOG`, `requirepass/AUTH` (trước khi xác thực chỉ cho `AUTH/HELLO/QUIT/RESET`), `maxclients`, `timeout`.
- **DoD**: chạy ghi liên tục với `maxmemory 100mb` + `allkeys-lru`: bộ nhớ ổn định quanh giới hạn, key ít dùng bị loại trước; AOF sau khi replay khớp với dữ liệu thật (key bị loại không "sống lại").

### Giai đoạn 6: Replication (3 tuần)
- Handshake, full sync, stream lệnh, backlog + partial resync, `REPLCONF ACK/GETACK`, `WAIT`, `ROLE`, `REPLICAOF NO ONE`; replica không tự xoá key khi hết hạn hay eviction.
- **DoD**: chạy 1 master + 2 replica; ghi 1 triệu key trên master, replica khớp 100% (so sánh `DBSIZE` và checksum dữ liệu); ngắt mạng replica 5 giây rồi nối lại → `+CONTINUE` chứ không full sync lại.

### Giai đoạn 7: Hoàn thiện (1 tuần)
- `BENCHMARK.md` có bảng so sánh với Redis thật trên cùng máy.
- `ARCHITECTURE.md` có sơ đồ; README liệt kê **chính xác** các lệnh được hỗ trợ.
- Dọn code, xem lại coverage, kiểm tra goroutine leak.

**Tổng**: 16 tuần làm việc (khoảng 280 giờ), cộng 1 tuần nghỉ Tết và 1 tuần dự phòng, thành 18 tuần theo lịch: 14/12/2026 – 18/04/2027. Nếu thiếu thời gian, **dừng sau giai đoạn 5 vẫn là một dự án hoàn chỉnh**; replication là phần cộng thêm.

---

## 6. Chiến lược kiểm thử

| Tầng | Công cụ | Nội dung |
|---|---|---|
| Unit | `go test` | `resp`, `skiplist`, `dict`, `glob`, từng handler (gọi trực tiếp, không qua socket) |
| Fuzz | `go test -fuzz` | RESP parser: không panic, không cấp phát vô hạn với input ngẫu nhiên |
| Property | test ngẫu nhiên | skiplist so với slice đã sort; dict SCAN so với tập key thật |
| Integration | `go-redis` | Khởi động server trên port ngẫu nhiên trong `TestMain`, kiểm tra reply và lỗi **giống Redis** |
| So sánh chéo | Redis thật (Docker) | Chạy cùng một chuỗi lệnh ngẫu nhiên trên cả hai server, so sánh từng reply. **Đây là cách mạnh nhất để chứng minh tương thích** |
| Concurrency | `-race` | Nhiều client đồng thời, WATCH, BLPOP, pub/sub |
| Crash/recovery | script | `kill -9` khi đang ghi, khởi động lại, kiểm tra tính nhất quán |
| Mở rộng | test suite TCL chính thức của Redis | Chạy một tập con (`unit/type/string`, `unit/expire`...) |

CI chạy: vet → unit + race → fuzz ngắn (30 giây) → integration → so sánh chéo với container `redis:7`.
Bước so sánh chéo có mặt **từ giai đoạn 1** (không để dồn về cuối). Mỗi lệnh mới hoàn thành phải được thêm vào bộ so sánh.

Các phần phụ thuộc hệ điều hành (crash `kill -9`, `fsync`, `rename`, tín hiệu SIGTERM) phải được test **trên Linux**, trong CI hoặc container Docker. Kết quả chạy trên Windows không được tính là bằng chứng.

---

## 7. Hiệu năng và benchmark

- Công cụ: `redis-benchmark` (có sẵn khi cài Redis), `memtier_benchmark` (tuỳ chọn).
- Kịch bản chuẩn:
  ```bash
  redis-benchmark -p 6380 -t set,get,incr,lpush,lpop,zadd -n 1000000 -c 50
  redis-benchmark -p 6380 -t set,get -n 1000000 -c 50 -P 16   # có pipeline
  ```
- Chạy cùng kịch bản với Redis thật (port 6379) trên **cùng máy**, ghi lại CPU, phiên bản Go, hệ điều hành.
- Profiling: `net/http/pprof` bật bằng flag (chỉ khi debug), xem CPU profile và số lần cấp phát.
- Tối ưu điển hình theo thứ tự hiệu quả:
  1. Batch lệnh pipeline thành một lần gửi qua channel.
  2. `bufio` cho đọc/ghi, flush một lần mỗi batch.
  3. Giảm cấp phát khi parse (tái sử dụng buffer, `sync.Pool` cho batch).
  4. Tránh chuyển đổi `[]byte` ↔ `string` không cần thiết.
- Kỳ vọng thực tế: không có pipeline thì đạt khoảng 50–80% throughput của Redis; có pipeline thì thấp hơn rõ rệt vì Go có GC và chi phí chuyển channel. **Ghi đúng con số đo được, kể cả khi thua.**

---

## 8. Môi trường phát triển (Windows)

Máy phát triển hiện tại (kiểm tra ngày 13/12/2026): Go 1.27.3, Docker Desktop 28.4 (engine Linux), đã có image `redis:7-alpine`. WSL **chỉ có** distro `docker-desktop`, chưa có Ubuntu. Chưa cài `redis-cli`.

- `go.mod` khai báo `go 1.26` (yêu cầu của `go-redis` v9 mới nhất, chỉ dùng trong test; máy dev dùng 1.27.3; CI dùng phiên bản ổn định mới nhất).
- Redis không có bản chính thức cho Windows. **Docker là con đường chính** để có `redis-cli`, `redis-benchmark` và Redis thật để so sánh:
  ```bash
  # redis-cli / redis-benchmark nối vào server Go đang chạy trên Windows
  docker run --rm -it redis:7-alpine redis-cli -h host.docker.internal -p 6380
  # Redis thật để so sánh chéo
  docker run -d --name redis-ref -p 6379:6379 redis:7-alpine
  ```
- Tuỳ chọn: cài thêm Ubuntu cho WSL2 (`wsl --install -d Ubuntu`) nếu muốn có shell Linux đầy đủ.
- **Hành vi Windows khác Linux, cần lưu ý:**
  - Windows **khoá file đang mở**: không xoá hoặc đổi tên được file AOF/RDB khi còn handle trỏ tới. Luôn `Close()` trước khi `Remove`/`Rename`.
  - Không có SIGTERM thật; trên Windows chỉ bắt được `os.Interrupt` (Ctrl+C). Code xử lý cả hai, nhưng test shutdown chạy trên Linux.
  - Ngữ nghĩa `fsync`/`rename` khác POSIX. Mọi bằng chứng về độ bền dữ liệu chỉ lấy từ Linux (xem §6).
- **Crash test và benchmark chạy hoàn toàn trong container Linux**: build server Go cho `GOOS=linux`, chạy cùng mạng Docker với Redis thật. Không benchmark xuyên từ container sang Windows host vì lớp mạng của Docker Desktop làm sai số liệu.
- Port mặc định đề xuất là **6380** để không đụng Redis thật ở 6379.

---

## 9. Rủi ro và quyết định kỹ thuật

| Vấn đề | Quyết định | Đánh đổi |
|---|---|---|
| Mô hình đồng thời | Một executor duy nhất | Không tận dụng đa lõi cho phần thực thi; bù lại đúng ngữ nghĩa và không cần lock |
| Snapshot khi không có `fork()` | Sao chép dataset trong executor (MVP) | Dừng ngắn và tốn gấp đôi RAM tạm thời; phải đo và ghi lại |
| Đo bộ nhớ khi có GC | Ước lượng theo từng object | Không chính xác tuyệt đối; ghi rõ trong tài liệu |
| GC pause với dataset lớn | Hạn chế con trỏ (dùng `[]byte`, tránh `*node` lồng nhau ở mức có thể), chỉnh `GOGC` | Code phức tạp hơn ở các cấu trúc nóng |
| SCAN trên map Go | Tự cài dict | Thêm khối lượng code đáng kể; bù lại đúng đảm bảo của Redis |
| Định dạng RDB | Định dạng riêng có checksum | Không nạp được dump của Redis thật (để ở mục mở rộng) |
| fsync `always` trong executor đơn | Group commit: một lần fsync cho mỗi batch lệnh | Reply bị giữ lại đến khi fsync xong, nên latency tăng; bù lại throughput không bị giới hạn ở 1 lệnh / 1 lần fsync |
| Một luồng propagate cho 16 DB | Tự chèn `SELECT` khi đổi DB | Phải theo dõi riêng DB cuối cùng cho AOF và cho từng replica |
| Phát triển trên Windows | Code trên Windows, kiểm chứng độ bền và hiệu năng trên Linux (Docker, CI) | Thêm bước build `GOOS=linux`; bù lại số liệu đáng tin |
| Phạm vi phình to | Mỗi giai đoạn có DoD; dừng sau giai đoạn 5 vẫn là dự án hoàn chỉnh | Phải kỷ luật, không làm dở dang nhiều thứ cùng lúc |

---

## 10. Gợi ý trình bày trên CV

Chỉ viết những gì **đã có test hoặc benchmark chứng minh**. Ví dụ (điền số liệu thật sau khi đo):

- Xây dựng server tương thích giao thức Redis (RESP2/RESP3) bằng Go, không dùng thư viện ngoài, hoạt động với `redis-cli`, `go-redis` và `redis-benchmark`; được kiểm chứng bằng test so sánh reply với Redis 7.
- Thiết kế mô hình thực thi một goroutine với I/O không đồng bộ theo từng kết nối, hỗ trợ pipelining, đạt **X** ops/s (**Y**% so với Redis trên cùng máy).
- Cài đặt Sorted Set bằng skiplist có span (rank O(log N)) và hash table tự cài với rehash dần cùng SCAN cursor đảo bit.
- Persistence AOF multi-part (fsync `always`/`everysec`, rewrite atomic) và RDB snapshot có checksum; kiểm chứng bằng 100 lần crash test `kill -9`.
- Transaction `MULTI/EXEC/WATCH`, Pub/Sub, blocking `BLPOP`, eviction LRU/LFU xấp xỉ, replication master–replica có partial resync.
