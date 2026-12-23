# Roadmap thực thi: redis-golang

> Bảng kế hoạch chi tiết theo **feature** và **tuần**, dùng để theo dõi tiến độ hằng ngày.
> Nghiệp vụ đầy đủ của từng module nằm ở [PLAN.md](PLAN.md) (cột "Tham chiếu" trỏ tới mục tương ứng).

**Giả định**

- Một người, bán thời gian **~17 giờ/tuần**.
- Bắt đầu **Thứ Hai 14/12/2026**, phát hành v1.0 **18/04/2027** (18 tuần: 16 tuần làm việc, 1 tuần nghỉ Tết, 1 tuần dự phòng).
- Tết Đinh Mùi rơi vào 06/02/2027, nên tuần 01/02–07/02 để trống. Nếu lịch nghỉ khác, dời cả khối phía sau.
- Trạng thái: ☐ chưa làm · ◐ đang làm · ☑ xong (chỉ đánh ☑ khi **đã có test chứng minh**).
- Môi trường: code trên Windows (Go 1.27.3). Redis thật, `redis-cli`/`redis-benchmark`, crash test và benchmark chạy trong **Docker** (xem PLAN §8).
- Tổng khối lượng: **~280 giờ** (~17,5 giờ/tuần làm việc).

---

## 1. Tổng quan timeline

| Giai đoạn | Tuần | Thời gian | Mục tiêu | Mốc (milestone) |
|---|---|---|---|---|
| 0. Nền móng | W1 | 14/12 – 20/12/2026 | TCP + RESP + executor, `redis-cli ping` chạy được | |
| 1. Keyspace + String + TTL | W2–W3 | 21/12/2026 – 03/01/2027 | Key-value có hết hạn, test bằng `go-redis` | **M1** – KV server dùng được (03/01) |
| 2. Kiểu dữ liệu | W4–W6 | 04/01 – 24/01 | List, Hash, Set, ZSet (skiplist), dict + SCAN | |
| 3a. Persistence (AOF) | W7 | 25/01 – 31/01 | Propagation, ghi + nạp AOF | |
| — Nghỉ Tết | W8 | 01/02 – 07/02 | Không lên kế hoạch | |
| 3b. Persistence (RDB, rewrite) | W9 | 08/02 – 14/02 | RDB, AOF rewrite, shutdown, crash test | **M2** – Dữ liệu không mất khi crash (14/02) |
| 4. Transaction, Pub/Sub, Blocking | W10–W11 | 15/02 – 28/02 | MULTI/WATCH, Pub/Sub, BLPOP, RESP3 | |
| 5. Bộ nhớ + Vận hành | W12–W13 | 01/03 – 14/03 | Eviction, INFO, CONFIG, AUTH, CLIENT | **M3** – Bản hoàn chỉnh để đưa vào CV (14/03) |
| 6. Replication | W14–W16 | 15/03 – 04/04 | Master → replica, full + partial sync, WAIT | **M4** – Có replication (04/04) |
| 7. Hoàn thiện | W17 | 05/04 – 11/04 | Benchmark, tài liệu, so sánh chéo với Redis thật | |
| Dự phòng | W18 | 12/04 – 18/04 | Bù trễ, luyện trình bày phỏng vấn | **M5** – Tag `v1.0.0`, merge vào `main` (18/04) |

```
            Dec        Jan                 Feb              Mar                 Apr
W:          1  2  3  4  5  6  7  8  9  10 11 12 13 14 15 16 17 18
P0 Nền      ██
P1 KV+TTL      ██ ██                                               ◆M1
P2 Kiểu DL           ██ ██ ██
P3 Persist                    ██ ░░ ██                             ◆M2
P4 Txn/PS                             ██ ██
P5 Mem/Ops                                  ██ ██                  ◆M3 (điểm dừng an toàn)
P6 Repl                                           ██ ██ ██         ◆M4
P7 Polish                                                  ██ ▒▒   ◆M5
                                ░░ = Tết   ▒▒ = dự phòng
```

> **Điểm dừng an toàn = M3.** Nếu bị trễ hoặc cần đi phỏng vấn sớm, dừng ở M3 vẫn là một dự án hoàn chỉnh.
> Replication (P6) là phần cộng thêm.

---

## 2. Bảng feature chi tiết

Cột **Bài toán khó** là thứ cần hiểu sâu và là chất liệu để kể khi phỏng vấn.

### Giai đoạn 0: Nền móng (W1 · 14/12 – 20/12) · ~19h

| ID | Feature | Nghiệp vụ chính | Bài toán khó | Kiểm chứng (DoD) | Giờ | TT | Tham chiếu |
|---|---|---|---|---|---|---|---|
| F0.1 | Khởi tạo dự án | `go.mod`, `cmd/redis-server`, flag `--port 6380`, Makefile (`build test race fuzz bench`), CI GitHub Actions; `Dockerfile` (build `GOOS=linux`) + `docker-compose.yml` (server Go + `redis:7` tham chiếu) | Dựng sẵn môi trường Linux ngay từ đầu vì máy dev là Windows | CI xanh trên `development`; `docker compose up` chạy được cả hai server | 4 | ☑ | §3, §8 |
| F0.2 | RESP reader | 5 kiểu RESP2 (`+ - : $ *`), null bulk/array, inline command (`PING\r\n`) | Gói TCP **bị cắt đôi / dính nhau** → đọc kiểu streaming bằng `bufio`; **chống DoS**: giới hạn bulk 512MB, không `make` theo độ dài client gửi lên; lỗi giao thức thì đóng kết nối | Unit test + `go test -fuzz` 1 phút không panic | 6 | ☑ | §4.1 |
| F0.3 | RESP writer | Encode reply: OK, error, integer, bulk, array, null | Tránh cấp phát thừa khi encode | Unit test so khớp từng byte | 2 | ☑ | §4.1 |
| F0.4 | Network + executor | Accept TCP, mỗi kết nối 1 reader + 1 writer goroutine, **1 executor duy nhất** | Gom **batch** lệnh pipeline để qua channel một lần; reply phải **đúng thứ tự**; executor không bao giờ chờ client chậm | `redis-benchmark -t ping -P 16` chạy ổn, không goroutine leak | 5 | ☑ | §2.1 |
| F0.5 | Lệnh bắt tay | `PING [msg]`, `ECHO`, `QUIT`, `COMMAND DOCS` (mảng rỗng), `HELLO` (trả lỗi để client dùng RESP2) | Client thật gửi lệnh ẩn khi kết nối, không xử lý thì client lỗi | `redis-cli -p 6380 ping` → `PONG` | 2 | ☑ | §4.2 |

### Giai đoạn 1: Keyspace + String + TTL (W2–W3 · 21/12 – 03/01) · ~39h

| ID | Feature | Nghiệp vụ chính | Bài toán khó | Kiểm chứng (DoD) | Giờ | Tuần | TT | Tham chiếu |
|---|---|---|---|---|---|---|---|---|
| F1.1 | Bảng lệnh + dispatch | Mỗi lệnh có name, arity (âm = tối thiểu), flags, vị trí key; thứ tự kiểm tra trước khi gọi handler | Thông báo lỗi **giống Redis từng chữ** (`unknown command`, `wrong number of arguments`) | Unit test từng nhánh lỗi | 4 | W2 | ☑ | §4.2 |
| F1.2 | Keyspace 16 DB | `SELECT`, `Object{Type, Value, LRU}`, `dict` + `expires`, `lookupRead/Write`; keyspace qua **interface nhỏ** (tạm dùng `map`) | Mỗi key đúng 1 kiểu → `WRONGTYPE`; thống kê hits/misses; **thời gian logic** đọc 1 lần mỗi lệnh, truyền vào `db` (test được bằng đồng hồ giả) | Unit test với đồng hồ giả | 5 | W2 | ☑ | §4.2, §4.3 |
| F1.3 | Harness integration test | `TestMain` khởi động server ở port ngẫu nhiên, client `go-redis` | Dọn trạng thái giữa các test, chạy song song an toàn | Chạy được `go test ./test/integration` | 4 | W2 | ☑ | §6 |
| F1.4 | Lệnh String | `SET` (EX/PX/EXAT/PXAT/NX/XX/KEEPTTL/GET), `GET`, `GETDEL`, `GETEX`, `MSET`, `MGET`, `SETNX`, `INCR/DECR/INCRBY/DECRBY/INCRBYFLOAT`, `APPEND`, `STRLEN`, `GETRANGE`, `SETRANGE` | `INCR` tràn int64 / giá trị không phải số → lỗi; định dạng float của `INCRBYFLOAT`; `SET` thường **xoá TTL** | Integration test mọi lệnh | 8 | W2 | ☑ | §4.4 |
| F1.5 | Lệnh TTL | `EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT` (+ NX/XX/GT/LT), `TTL/PTTL`, `PERSIST`, `EXPIRETIME` | Quy hết về thời điểm tuyệt đối (ms); `TTL` trả −2/−1; TTL ≤ 0 thì **xoá ngay** | Integration test | 4 | W3 | ☑ | §4.5 |
| F1.6 | Hết hạn lazy + active | Kiểm tra hết hạn mỗi lần truy cập; cron `hz=10` lấy mẫu 20 key, nếu >25% hết hạn thì lặp | **Ngân sách thời gian** cho mỗi vòng để không làm nghẽn executor | 1 triệu key TTL ngắn được xoá hết, latency p99 không tăng vọt | 5 | W3 | ☑ | §2.3, §4.5 |
| F1.7 | Lệnh Key | `DEL`, `UNLINK`, `EXISTS` (đếm trùng), `TYPE`, `RENAME/RENAMENX` (giữ TTL), `KEYS`, `SCAN` (bản MVP: chụp danh sách key), `DBSIZE`, `FLUSHDB/FLUSHALL`, `RANDOMKEY` | Glob matcher: `* ? [abc] [^a] [a-z] \` | Unit test glob + integration test | 6 | W3 | ☑ | §4.3 |
| F1.8 | So sánh chéo (bản đầu) | Gửi cùng chuỗi lệnh tới server Go và `redis:7`, so từng reply | Bỏ qua lệnh không tất định (`RANDOMKEY`, thứ tự `KEYS`); so lỗi theo tiền tố | Chạy trong CI; từ đây **mỗi lệnh mới đều thêm vào bộ so sánh** | 3 | W3 | ☑ | §6 |

**M1 (03/01/2027):** `redis-cli` thao tác SET/GET/EXPIRE đầy đủ; toàn bộ integration test pass với `-race`; so sánh chéo với Redis 7 không có sai khác.

### Giai đoạn 2: Kiểu dữ liệu (W4–W6 · 04/01 – 24/01) · ~50h

| ID | Feature | Nghiệp vụ chính | Bài toán khó | Kiểm chứng (DoD) | Giờ | Tuần | TT | Tham chiếu |
|---|---|---|---|---|---|---|---|---|
| F2.1 | List | `LPUSH/RPUSH(X)`, `LPOP/RPOP [count]`, `LRANGE`, `LINDEX`, `LSET`, `LINSERT`, `LREM`, `LTRIM`, `LPOS`, `LLEN`, `LMOVE` | Deque theo khối (quicklist) để push/pop 2 đầu O(1); chỉ số âm; **xoá key khi list rỗng** | Integration test + benchmark push/pop | 8 | W4 | ☑ | §4.4 |
| F2.2 | Hash | `HSET` (trả số field **mới**), `HGET`, `HMGET`, `HDEL`, `HGETALL`, `HEXISTS`, `HLEN`, `HKEYS/HVALS`, `HSETNX`, `HINCRBY/HINCRBYFLOAT`, `HSTRLEN` | Xoá key khi hash rỗng | Integration test | 5 | W4 | ☑ | §4.4 |
| F2.3 | Set | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SMISMEMBER`, `SCARD`, `SINTER/SUNION/SDIFF` (+`STORE`), `SPOP`, `SRANDMEMBER` (count âm = cho phép trùng), `SMOVE` | `SINTER` duyệt **từ tập nhỏ nhất** | Integration test | 6 | W4 | ☑ | §4.4 |
| F2.4 | Skiplist | Tối đa 32 tầng, p = 0.25, **span** ở mỗi tầng; sắp theo score rồi member | Rank O(log N) nhờ span; cập nhật span khi insert/delete; update score tại chỗ | **Property test** so với slice đã sort (10⁵ thao tác ngẫu nhiên) | 10 | W5 | ☑ | §4.4 |
| F2.5 | Lệnh Sorted Set | `ZADD` (NX/XX/GT/LT/CH/INCR), `ZSCORE`, `ZMSCORE`, `ZINCRBY`, `ZRANK/ZREVRANK`, `ZRANGE` (BYSCORE/BYLEX/REV/LIMIT), `ZREM`, `ZCARD`, `ZCOUNT`, `ZREMRANGEBY*`, `ZPOPMIN/ZPOPMAX` | Khoảng loại trừ `(1.5`, `-inf/+inf`, `[a`/`(a` cho BYLEX; NaN → lỗi; **format số giống Redis** | Integration test | 8 | W5–W6 | ☑ | §4.4 |
| F2.6 | Dict tự cài | Bucket 2ⁿ, 2 bảng, **rehash dần** (mỗi thao tác + trong cron), mở rộng/thu nhỏ; thay `map` sau interface đã có từ F1.2 | Tìm/ghi đúng khi đang rehash dở; không dừng dài khi resize | Unit test + benchmark so với `map`; toàn bộ integration test cũ vẫn pass | 6 | W6 | ☑ | §4.3 |
| F2.7 | SCAN chuẩn | `SCAN/HSCAN/SSCAN/ZSCAN` + `MATCH`, `COUNT`, `TYPE`; cursor **đảo bit** | Đảm bảo **không bỏ sót** key tồn tại suốt quá trình duyệt kể cả khi rehash | Test SCAN trong lúc thêm/xoá đồng thời | 5 | W6 | ☑ | §4.3 |
| F2.8 | Benchmark kiểu dữ liệu | `ZADD`/`ZRANGE` 1 triệu phần tử, `LPUSH`/`LPOP` | — | Số liệu ghi vào [`BENCHMARK.md`](BENCHMARK.md) | 2 | W6 | ☑ | §7 |

### Giai đoạn 3: Persistence (W7 + W9 · 25/01 – 14/02, nghỉ Tết W8) · ~39h

| ID | Feature | Nghiệp vụ chính | Bài toán khó | Kiểm chứng (DoD) | Giờ | Tuần | TT | Tham chiếu |
|---|---|---|---|---|---|---|---|---|
| F3.1 | Propagation | Một luồng duy nhất ghi hiệu ứng cho AOF + replica; **tự chèn `SELECT n`** khi lệnh thuộc DB khác lệnh trước | **Biến lệnh không tất định thành tất định** (`EXPIRE`→`PEXPIREAT`, `SPOP`→`SREM`, `INCRBYFLOAT`→`SET`, key hết hạn→`DEL`); không propagate khi không đổi dữ liệu; mỗi đích (AOF, từng replica) nhớ DB cuối riêng | Unit test bảng chuyển đổi + test ghi xen kẽ nhiều DB | 6 | W7 | ☑ | §4.10 |
| F3.2 | AOF writer | Ghi RESP vào buffer; `appendfsync always / everysec / no` | `always`: **group commit** (fsync 1 lần mỗi batch, giữ reply đến khi fsync xong); `everysec`: worker nền, không chặn executor | Test từng chế độ; benchmark `always` | 6 | W7 | ☑ | §4.11 |
| F3.3 | AOF loader | Replay khi khởi động qua "fake client"; trạng thái `-LOADING` | Đuôi file bị cụt do crash → `aof-load-truncated`: cắt bỏ, cảnh báo, chạy tiếp; lệnh replay không propagate ngược lại | Test với file cố tình cắt cụt; client kết nối lúc đang nạp nhận `-LOADING` | 5 | W7 | ☑ | §4.2, §4.11 |
| F3.4 | RDB format | Header `RGODB` + version, opcode select DB / TTL / kiểu, **CRC64** cuối file | Encode từng kiểu dữ liệu; ghi file tạm → `fsync` → `rename` atomic | Round-trip test: dump → load → so sánh | 6 | W9 | ☑ | §4.12 |
| F3.5 | SAVE / BGSAVE | `SAVE`, `BGSAVE`, `LASTSAVE`, điều kiện `save 3600 1 300 100 60 10000` | **Go không có `fork()`**: sao chép dataset trong executor rồi giao worker ghi; đo thời gian dừng | Pause được ghi vào `BENCHMARK.md` | 4 | W9 | ☑ | §4.12, §9 |
| F3.6 | AOF rewrite | `BGREWRITEAOF` multi-part: `base.rdb` + `incr.aof` + `manifest`; tự rewrite theo % tăng | Mở file incr mới **trước** khi chụp; manifest đổi bằng `rename` atomic; không mất lệnh ghi trong lúc rewrite | Test ghi liên tục trong lúc rewrite | 6 | W9 | ☑ | §4.11 |
| F3.7 | Shutdown an toàn | `SHUTDOWN [SAVE\|NOSAVE]`, SIGTERM/SIGINT; khi khởi động ưu tiên AOF hơn RDB | Thứ tự: ngừng nhận → flush + fsync → save → đóng | Integration test | 2 | W9 | ☑ | §4.14 |
| F3.8 | Crash test | `scripts/crash_test.sh` chạy **trong container Linux** | `kill -9` giữa lúc ghi, kiểm tra tính nhất quán; Windows khoá file đang mở nên mọi kết quả độ bền chỉ lấy từ Linux | 100 lần, chế độ `always` không mất lệnh nào đã trả OK | 4 | W9 | ☑ | §6, §8 |

**M2 (14/02/2027):** khởi động lại sau `kill -9` không mất dữ liệu đã xác nhận.

### Giai đoạn 4: Transaction, Pub/Sub, Blocking (W10–W11 · 15/02 – 28/02) · ~36h

| ID | Feature | Nghiệp vụ chính | Bài toán khó | Kiểm chứng (DoD) | Giờ | Tuần | TT | Tham chiếu |
|---|---|---|---|---|---|---|---|---|
| F4.1 | MULTI / EXEC / DISCARD | Xếp hàng lệnh, trả `+QUEUED` | Lỗi lúc xếp hàng → `EXECABORT`; lỗi lúc chạy **không rollback**; propagate cả khối trong `MULTI…EXEC` | Integration test | 4 | W10 | ☑ | §4.7 |
| F4.2 | WATCH / UNWATCH | Khoá lạc quan (optimistic locking) | Mọi thao tác ghi chạm key (kể cả hết hạn, `FLUSHDB`) đánh dấu client dirty → `EXEC` trả null | Test nhiều client đồng thời với `-race` | 4 | W10 | ☑ | §4.7 |
| F4.3 | Pub/Sub | `SUBSCRIBE`, `PSUBSCRIBE`, `UNSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH`, `PUBSUB CHANNELS/NUMSUB/NUMPAT` | Chế độ subscribe ở RESP2 chỉ cho phép một số lệnh; pattern dùng glob | Integration test | 6 | W10 | ☑ | §4.8 |
| F4.4 | Giới hạn output buffer | Giới hạn cứng / giới hạn mềm theo thời gian | **Backpressure**: subscriber chậm bị ngắt, không kéo cả server chậm theo | Test client không đọc | 3 | W10 | ☑ | §4.8 |
| F4.5 | Blocking | `BLPOP`, `BRPOP`, `BLMOVE` | Hàng đợi FIFO theo key, danh sách "ready keys" xử lý **sau** lệnh hiện tại; timeout bằng min-heap; propagate `LPOP` chứ không propagate `BLPOP`; dọn khi client ngắt; trong `MULTI` thì không chặn | Test FIFO + timeout + ngắt kết nối | 8 | W11 | ☑ | §4.9 |
| F4.6 | RESP3 + HELLO + RESET | `HELLO [protover] [AUTH user pass] [SETNAME name]`: map, set, double, null, boolean, push; `RESET` đưa client về trạng thái ban đầu | Encode **theo phiên bản của từng client** (`HGETALL` là map ở RESP3); `HELLO` có `AUTH` để `go-redis` dùng được khi có mật khẩu; lỗi `NOPROTO`, `WRONGPASS` | Test `go-redis` dùng RESP3, có và không có mật khẩu | 8 | W11 | ☑ | §4.1, §4.2 |
| F4.7 | Test đồng thời | Nhiều goroutine `go-redis` chạy cùng lúc | — | Toàn bộ pass với `-race` | 3 | W11 | ☑ | §6 |

### Giai đoạn 5: Bộ nhớ + Vận hành (W12–W13 · 01/03 – 14/03) · ~36h

| ID | Feature | Nghiệp vụ chính | Bài toán khó | Kiểm chứng (DoD) | Giờ | Tuần | TT | Tham chiếu |
|---|---|---|---|---|---|---|---|---|
| F5.1 | Ước lượng bộ nhớ | Cộng/trừ theo từng object; `MEMORY USAGE key`; `INFO memory` dùng `runtime.ReadMemStats` | **Go có GC** nên không đo chính xác được: ước lượng để ra quyết định, số liệu runtime để hiển thị | So sánh ước lượng với RSS thực tế | 6 | W12 | ☑ | §4.6 |
| F5.2 | maxmemory + eviction | 8 policy: `noeviction`, `allkeys/volatile-lru`, `allkeys/volatile-lfu`, `allkeys/volatile-random`, `volatile-ttl`; lỗi `OOM`; key bị loại → **propagate `DEL`**, chạm WATCH, tăng `evicted_keys` | **Xấp xỉ bằng lấy mẫu** (`maxmemory-samples`) + eviction pool, không giữ danh sách LRU toàn cục | `maxmemory 100mb` + ghi liên tục → bộ nhớ ổn định; replay AOF không làm key đã bị loại "sống lại" | 7 | W12 | ☑ | §4.6, §4.10 |
| F5.3 | LRU clock + LFU + OBJECT | Đồng hồ LRU 24 bit; bộ đếm LFU logarit 8 bit + giảm dần; `OBJECT ENCODING/IDLETIME/FREQ` | `lfu-log-factor`, `lfu-decay-time` | Dùng `OBJECT FREQ/IDLETIME` kiểm chứng: key nóng sống sót, key nguội bị loại trước | 6 | W12 | ☑ | §4.6 |
| F5.4 | Config | Đọc file kiểu `redis.conf`, flag ghi đè; `CONFIG GET pattern` / `CONFIG SET` | Tham số nào đổi được lúc đang chạy | Integration test | 4 | W13 | ☑ | §4.14 |
| F5.5 | INFO + SLOWLOG | Các section `server, clients, memory, persistence, stats, replication, keyspace`; `SLOWLOG GET/LEN/RESET` | Đúng định dạng `key:value\r\n` để công cụ giám sát đọc được | Test parse INFO | 4 | W13 | ☑ | §4.14 |
| F5.6 | Quản lý client | `CLIENT LIST/ID/SETNAME/GETNAME/KILL`, `maxclients`, `timeout` client idle | Đóng kết nối an toàn từ executor | Integration test | 4 | W13 | ☑ | §4.14 |
| F5.7 | Bảo mật | `requirepass`, `AUTH`, mặc định bind `127.0.0.1` (đã có từ F4.6: `requirepass` trong config, `HELLO AUTH` và lệnh `AUTH`; còn lại: chặn `NOAUTH`, cờ dòng lệnh) | `NOAUTH` chặn mọi lệnh **trừ** `AUTH/HELLO/QUIT/RESET` | Integration test | 3 | W13 | ☑ | §4.2, §4.14 |
| F5.8 | Test eviction | Kịch bản ghi liên tục có giới hạn bộ nhớ | — | Kết quả ghi vào `BENCHMARK.md` | 2 | W13 | ☑ | §7 |

**M3 (14/03/2027): ĐIỂM DỪNG AN TOÀN.** Viết README và cập nhật CV ngay tại đây, dù có làm tiếp P6 hay không.

### Giai đoạn 6: Replication (W14–W16 · 15/03 – 04/04) · ~41h

| ID | Feature | Nghiệp vụ chính | Bài toán khó | Kiểm chứng (DoD) | Giờ | Tuần | TT | Tham chiếu |
|---|---|---|---|---|---|---|---|---|
| F6.1 | Vai trò master/replica | `REPLICAOF host port`, `REPLICAOF NO ONE`, `ROLE`, replica chỉ đọc (`READONLY`) | Chuyển vai trò lúc đang chạy | Integration test | 3 | W14 | ☑ | §4.13 |
| F6.2 | Handshake | `PING` → `AUTH` → `REPLCONF listening-port` → `REPLCONF capa psync2` → `PSYNC` | State machine phía replica, tự kết nối lại khi rớt | Test handshake | 6 | W14 | ☑ | §4.13 |
| F6.3 | Full resync | `+FULLRESYNC <replid> <offset>`, gửi RDB dạng `$len` (**không có CRLF cuối**) | Đệm các lệnh ghi phát sinh trong lúc gửi RDB; replica xoá dữ liệu cũ rồi nạp | 1 triệu key, replica khớp 100% | 8 | W14–W15 | ☑ | §4.13 |
| F6.4 | Stream lệnh | Master đẩy liên tục các lệnh đã propagate; theo dõi offset | Replica áp dụng lệnh mà không trả reply | Test checksum dataset | 4 | W15 | ☑ | §4.13 |
| F6.5 | Backlog + partial resync | Ring buffer có offset toàn cục (mặc định 1MB), `replid`; `+CONTINUE` | Xác định offset có còn nằm trong backlog | Ngắt mạng 5s → `+CONTINUE`, không full sync lại | 6 | W15 | ☑ | §4.13 |
| F6.6 | ACK + WAIT | `REPLCONF ACK` mỗi giây, `REPLCONF GETACK *` khi có client đang `WAIT`, `WAIT numreplicas timeout`, `INFO replication` | `WAIT` chặn client giống blocking command; không phải chờ ACK định kỳ | Integration test: `WAIT` trả về nhanh, không mất cả giây | 6 | W16 | ☑ | §4.13 |
| F6.7 | Hết hạn + eviction trên replica | Replica không tự xoá key khi hết hạn hay eviction (`replica-ignore-maxmemory`), chỉ xoá khi nhận `DEL` từ master; khi đọc key hết hạn vẫn trả nil | Nhất quán logic giữa hai phía | Test: replica có `maxmemory` nhỏ hơn vẫn khớp master | 3 | W16 | ☑ | §4.5, §4.6 |
| F6.8 | Test cụm | 1 master + 2 replica | — | DoD giai đoạn 6 trong PLAN.md | 5 | W16 | ☑ | §5 |

**M4 (04/04/2027):** replication chạy ổn định, có số liệu.

### Giai đoạn 7: Hoàn thiện (W17 · 05/04 – 11/04) + Dự phòng (W18 · 12/04 – 18/04)

| ID | Feature | Nghiệp vụ chính | Bài toán khó | Kiểm chứng (DoD) | Giờ | Tuần | TT | Tham chiếu |
|---|---|---|---|---|---|---|---|---|
| F7.1 | So sánh chéo (bản đầy đủ) | Mở rộng bộ đã có từ F1.8: sinh chuỗi lệnh ngẫu nhiên dài, phủ mọi nhóm lệnh | Sinh chuỗi lệnh có ý nghĩa; bỏ qua các trường hợp không tất định | Job CI với container `redis:7`, 0 sai khác | 3 | W17 | ☑ | §6 |
| F7.2 | Benchmark cuối | `redis-benchmark` có và không có pipeline, so với Redis thật; **cả hai server chạy trong container Linux** trên cùng mạng Docker | Profiling bằng `pprof`, tối ưu chỗ cấp phát nhiều | `BENCHMARK.md` hoàn chỉnh, ghi rõ cấu hình máy | 5 | W17 | ☑ | §7, §8 |
| F7.3 | Tài liệu | `README.md` (danh sách lệnh **chính xác**), `ARCHITECTURE.md` có sơ đồ | — | Người lạ clone về chạy được trong 5 phút | 5 | W17 | ◐ | §10 |
| F7.4 | Dọn dẹp | Coverage, goroutine leak, `go vet`, lint | — | CI xanh | 2 | W17 | ◐ | |
| F7.5 | Phát hành | Merge `development` → `main`, tag `v1.0.0` | — | Release trên GitHub | 1 | W18 | ☐ | |
| F7.6 | Luyện phỏng vấn | Tập trình bày 5 phút + trả lời bộ câu hỏi ở mục 4 | — | Tự quay video 1 lần | 4 | W18 | ☐ | §10 |

---

## 3. Phương án cắt giảm khi bị trễ

Theo dõi vào cuối mỗi tuần. Nếu trễ **quá 1 tuần** so với bảng, cắt theo thứ tự sau (cắt trước = ít ảnh hưởng nhất):

| Thứ tự | Cắt / hoãn | Tiết kiệm | Ảnh hưởng |
|---|---|---|---|
| 1 | RESP3 (phần encode trong F4.6), chỉ giữ RESP2; `HELLO` trả lỗi | ~6h | Thấp: client đều tự quay về RESP2 và gửi `AUTH` riêng |
| 2 | `BLMOVE`, `ZRANGE BYLEX`, các lệnh hiếm | ~4h | Thấp |
| 3 | LFU (giữ LRU + random + ttl) | ~3h | Thấp |
| 4 | AOF multi-part → chỉ rewrite thành 1 file | ~3h | Trung bình |
| 5 | Dict tự cài + SCAN đảo bit → giữ SCAN bản MVP | ~11h | **Cao**: mất một điểm kỹ thuật hay để kể; chỉ cắt khi bắt buộc |
| 6 | Toàn bộ Replication (P6) | ~41h | Dự án vẫn hoàn chỉnh ở M3 |

**Không bao giờ cắt:** test integration, so sánh chéo, crash test, skiplist tự cài, benchmark có số liệu thật, chèn `SELECT` khi propagate, propagate `DEL` khi eviction (hai mục cuối thiếu thì dữ liệu sai).

---

## 4. Câu hỏi phỏng vấn gắn với từng giai đoạn

Khi làm xong mỗi giai đoạn, phải tự trả lời được các câu dưới đây **dựa trên code của chính mình**:

| Giai đoạn | Câu hỏi |
|---|---|
| P0 | RESP là gì, vì sao Redis chọn giao thức text? Pipelining giúp nhanh hơn thế nào? Xử lý gói TCP bị cắt ra sao? |
| P1 | Vì sao Redis chạy một luồng mà vẫn nhanh? Key hết hạn được xoá khi nào? Vì sao không dùng một timer cho mỗi key? |
| P2 | Vì sao ZSet dùng skiplist mà không dùng cây cân bằng? Rehash dần là gì? SCAN đảm bảo được gì và vì sao cursor đảo bit? |
| P3 | RDB và AOF khác nhau thế nào? `everysec` có thể mất bao nhiêu dữ liệu? Redis dùng `fork` để làm gì, Go thì làm thế nào? Vì sao `EXPIRE` phải ghi thành `PEXPIREAT`, và vì sao AOF phải tự chèn `SELECT`? Group commit là gì? |
| P4 | Transaction của Redis có rollback không, vì sao? WATCH hoạt động ra sao? BLPOP triển khai thế nào mà không tốn thread? |
| P5 | Vì sao LRU của Redis là xấp xỉ? LFU khác LRU thế nào? Vì sao replica không tự eviction? Cache penetration / breakdown / avalanche là gì? |
| P6 | Full sync và partial sync khác nhau thế nào? Replication backlog dùng để làm gì? `WAIT` có đảm bảo strong consistency không? |
| P7 | Nút thắt hiệu năng nằm ở đâu, đã tối ưu gì, đo bằng cách nào? So với Redis thật nhanh/chậm bao nhiêu và vì sao? |

---

## 5. Quy trình làm việc

- Mỗi thay đổi một nhánh tách từ `development`: `feat/<tên-ngắn>` (ví dụ `feat/skiplist`, không kèm mã feature), `fix/…`, `docs/…`, `test/…`, `chore/…`.
- Nhánh vào `development` **chỉ qua pull request**, merge khi CI xanh (test, crash, e2e, compat) và đạt DoD. Không commit hay merge thẳng vào `development`/`main`, kể cả tài liệu. Chi tiết trong [CONTRIBUTING.md](../CONTRIBUTING.md).
- Commit theo Conventional Commits: `feat(resp): ...`, `fix(db): ...`, `test(zset): ...`, `docs: ...`.
- `main` là nhánh production: chỉ nhận pull request từ `development` (CI chặn nguồn khác), tại các mốc M1–M5, kèm tag (`v0.1.0` … `v1.0.0`).
- Cuối mỗi tuần: cập nhật cột **TT** trong file này, ghi số giờ thực tế nếu lệch nhiều so với ước lượng.

| Mốc | Ngày | Tag |
|---|---|---|
| M1 | 03/01/2027 | `v0.1.0` |
| M2 | 14/02/2027 | `v0.2.0` |
| M3 | 14/03/2027 | `v0.5.0` |
| M4 | 04/04/2027 | `v0.9.0` |
| M5 | 18/04/2027 | `v1.0.0` |
