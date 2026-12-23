# Benchmark

Số liệu đo thật, ghi cả khi thua Redis. Mỗi mục ghi rõ máy, lệnh chạy và cách đọc kết quả.

## Môi trường

| | |
|---|---|
| Máy | Laptop Intel Core Ultra 7 155U (14 luồng, nhân P + E), Windows 11 |
| Docker | Docker Desktop 28.4 (VM Linux, 14 CPU, 8 GB RAM cho VM) |
| Server Go | build bằng `golang:1.27-alpine` (mục v1.0.0: `golang:1.27.5-alpine3.25`), `CGO_ENABLED=0`, chạy trong container |
| Redis tham chiếu | `redis:7.4-alpine`, cấu hình mặc định (không AOF/RDB nào ảnh hưởng: dữ liệu nhỏ, không có điều kiện `save` nào kích hoạt trong lúc đo) |
| Client | `redis-benchmark` 7.4 trong container thứ ba, **cùng mạng Docker** với hai server |

Cả ba container dùng chung một máy, nên client và server tranh CPU với nhau. Con số tuyệt đối chỉ có ý nghĩa trên máy này; **tỉ lệ Go / Redis** mới là thứ đáng so sánh.

## F2.8: Kiểu dữ liệu (16/12/2026)

**Cách chạy** (script: [scripts/bench_datatypes.sh](../scripts/bench_datatypes.sh)):

```bash
docker compose up -d --build
docker compose run --rm cli sh /scripts/bench_datatypes.sh
```

- 50 client song song, 200 000 request mỗi test, **không pipeline** trừ hai dòng `_P16`.
- Sorted set lớn: `bigz` có đúng **1 000 000 member** (`m:0 … m:999999`, score = i), nạp bằng `redis-cli --pipe`; các test `zrank`/`zscore` chọn member ngẫu nhiên trong cả 1 triệu.
- Chạy **3 vòng**, hai server xen kẽ trong mỗi vòng, lấy **trung vị**. Lý do: trên laptop này, cùng một test chạy hai lần có thể lệch ±30% (CPU nhân P/E, tiết kiệm điện, VM của Docker Desktop). Một lần chạy đơn lẻ từng cho kết quả ZRANK chậm hơn Redis 3–4 lần, chạy lại thì không còn.

### Kết quả (trung vị 3 vòng, request/giây)

| Test | Go | Redis 7.4 | Go / Redis | Go p50 / p99 (ms) | Redis p50 / p99 (ms) |
|---|---:|---:|---:|---|---|
| LPUSH | 48 228 | 92 421 | 52% | 0.575 / 1.975 | 0.271 / 1.079 |
| RPUSH | 45 106 | 84 998 | 53% | 0.623 / 2.007 | 0.287 / 1.223 |
| LPOP | 46 860 | 82 102 | 57% | 0.607 / 2.023 | 0.279 / 1.495 |
| RPOP | 52 840 | 79 020 | 67% | 0.535 / 1.663 | 0.287 / 1.647 |
| SADD | 51 989 | 77 580 | 67% | 0.535 / 1.951 | 0.303 / 1.647 |
| HSET | 56 227 | 88 968 | 63% | 0.495 / 1.831 | 0.279 / 0.943 |
| SPOP | 49 444 | 85 397 | 58% | 0.543 / 2.039 | 0.295 / 1.111 |
| ZADD (set nhỏ) | 56 738 | 90 457 | 63% | 0.487 / 1.935 | 0.271 / 1.055 |
| ZRANGE bigz 500000 500009 | 47 393 | 75 729 | 63% | 0.583 / 1.871 | 0.319 / 1.279 |
| ZRANGEBYSCORE bigz 400000 +inf LIMIT 0 10 | 43 783 | 84 602 | 52% | 0.631 / 2.039 | 0.287 / 1.159 |
| ZRANK bigz (member ngẫu nhiên) | 46 937 | 87 298 | 54% | 0.591 / 2.191 | 0.271 / 1.207 |
| ZSCORE bigz (member ngẫu nhiên) | 50 264 | 84 317 | 60% | 0.567 / 1.911 | 0.271 / 1.343 |
| ZADD member mới vào bigz (1M) | 50 378 | 85 837 | 59% | 0.623 / 1.839 | 0.463 / 1.103 |
| LPUSH, pipeline 16 | 645 161 | 428 266 | 151% | 0.687 / 2.199 | 1.759 / 2.783 |
| LPOP, pipeline 16 | 692 042 | 740 741 | 93% | 0.639 / 3.071 | 0.975 / 1.655 |

### Micro-benchmark cấu trúc dữ liệu (`go test -bench`, chạy trên Windows, cùng máy)

| Thao tác | ns/op | Cấp phát |
|---|---:|---|
| ZSet 1M: ZADD member mới | 4 740 | 4 alloc (chuỗi member + node) |
| ZSet 1M: đổi score member có sẵn | 8 303 | 2 alloc |
| ZSet 1M: ZSCORE (tra dict) | 559 | 0 |
| ZSet 1M: ZRANK (dict + đi span của skiplist) | 3 840 | 0 |
| ZSet 1M: lấy 10 phần tử từ rank ngẫu nhiên | 2 988 | 0 |
| Quicklist: push + pop đuôi | 32 | 0 |
| Quicklist: push đầu | 21 | 0 |
| Dict tự cài: SET (1M key) | 338 | 1 |
| Go `map`: SET (1M key) | 349 | 0 |
| Dict tự cài: GET (1M key) | 196 | 0 |
| Go `map`: GET (1M key) | 95 | 0 |

### Đọc kết quả

1. **Không pipeline: 52–67% Redis, đúng mức kỳ vọng trong PLAN §7 (50–80%).** Mọi lệnh, kể cả ZRANK/ZRANGE trên 1 triệu member, đều nằm trong cùng một khoảng ~45–57k req/s. Như vậy **chi phí nằm ở đường đi của mỗi request** (đọc socket → parse → channel tới executor → ghi reply), không nằm ở cấu trúc dữ liệu: ZRANK trên 1M chỉ tốn ~4 µs trong khi ngân sách mỗi request ở ~50k req/s là ~20 µs.
2. **Có pipeline: ngang hoặc hơn Redis.** Batch lệnh pipeline đi qua channel một lần và reply được ghi một lần mỗi batch (F0.4), nên chi phí mỗi request được chia cho 16. Con số 151% của LPUSH P16 có độ nhiễu lớn (Redis LPOP P16 cùng vòng đạt 740k), nên chỉ kết luận "ngang Redis", không kết luận "nhanh hơn".
3. **Đã loại trừ GC.** Chạy server với `GODEBUG=gctrace=1` trong lúc nạp 1M member và chạy ZRANK: 15 chu kỳ GC trong ~18 giây, tổng thời gian GC ~0%, heap sống ~144 MB. GC không phải nút thắt ở tải này.
4. **Dict tự cài GET chậm hơn `map` ~2 lần** (chain bằng con trỏ → cache miss; `map` của Go 1.24+ là Swiss table). Đây là đánh đổi có chủ đích: đổi lại có **rehash dần** (không lệnh nào phải chờ copy cả bảng), **cursor SCAN không trạng thái** và **lấy mẫu ngẫu nhiên không lệch** cho active expire. Ở mức server, 100 ns chênh lệch không nhìn thấy được trong ~20 µs mỗi request.

**Việc tiếp theo:** profile CPU bằng `pprof` để biết 20 µs mỗi request đi đâu. Đã làm ở mục F7.2 bên dưới.

## Giai đoạn 3: Persistence (16/12/2026)

### AOF: thông lượng theo chế độ fsync

**Cách chạy** (script: [scripts/bench_aof.sh](../scripts/bench_aof.sh)): `sh scripts/bench_aof.sh`. Server Go và Redis 7.4 chạy trong container Linux, cùng mạng Docker, cùng ổ đĩa. 50 client, 100 000 request mỗi test, không pipeline, 3 vòng, lấy **trung vị**.

| Chế độ | Test | Go | Redis 7.4 | Go / Redis |
|---|---|---:|---:|---:|
| AOF tắt | SET | 21 645 | 29 420 | 74% |
| AOF tắt | INCR | 21 101 | 31 857 | 66% |
| `everysec` | SET | 29 568 | 34 364 | 86% |
| `everysec` | INCR | 19 619 | 40 257 | 49% |
| `always` | SET | 3 785 | 4 363 | 87% |
| `always` | INCR | 3 917 | 5 077 | 77% |

- **`everysec` gần như không tốn gì so với tắt AOF**: ghi vào page cache là rẻ, fsync chạy ở goroutine nền mỗi giây. Độ nhiễu giữa các vòng (±30%) lớn hơn chênh lệch giữa hai chế độ.
- **`always` chậm ~6 lần ở cả hai server**: mỗi vòng lặp phải chờ một lần fsync (~10 ms trên ổ ảo của Docker Desktop), p50 của Go là 10–12 ms, Redis 9–10 ms. Con số không rơi xuống ~100 req/s (một fsync mỗi lệnh) là nhờ **group commit**: lệnh của 50 client đến trong cùng một vòng được ghi rồi fsync **một lần**, sau đó mới trả reply.
- Test đơn vị `TestGroupCommit` (Windows): 4 000 lệnh ghi từ 50 client chỉ cần **29 lần fsync**, trung bình ~138 lệnh mỗi fsync.

### Thời gian dừng khi chụp snapshot (BGSAVE / BGREWRITEAOF)

Không có `fork()`, nên executor phải **sao chép keyspace thành các slice phẳng** trước khi goroutine nền ghi file. Trong lúc sao chép, server không xử lý lệnh nào. Đo bằng `go test -bench Snapshot ./internal/db/` trong container Linux:

| Dataset | Thời gian dừng | Bộ nhớ cấp phát | Số lần cấp phát |
|---|---:|---:|---:|
| 1 000 000 key string | 244 ms | 72 MB | 5 |
| 1 sorted set 1 000 000 member | 38 ms | 24 MB | 7 |

Bản đầu tiên mất 762 ms và 2 triệu lần cấp phát cho 1M key (tạo `string` cho mỗi key để tra TTL, copy giá trị). Sửa: chỉ tra TTL khi DB có key hết hạn, và **dùng chung byte của giá trị string** thay vì copy (an toàn vì SETRANGE/APPEND đã đổi sang copy-on-write). Redis dùng `fork()` nên chỉ dừng vài ms để sao chép page table; đây là đánh đổi lớn nhất của bản Go, ghi rõ trong báo cáo.

### Crash test (kill -9)

**Cách chạy:** `make crash` hoặc `sh scripts/crash_test.sh [rounds] [fsync]` (Linux chạy trực tiếp, máy khác chạy trong Docker). Mỗi vòng: nhiều client ghi liên tục (RPUSH, INCR, INCRBYFLOAT trên 16 DB), giữa chừng **kill -9** server, có vòng xen BGREWRITEAOF, rồi khởi động lại và kiểm tra: mọi lệnh **đã được trả OK đều còn**, và giá trị không vượt quá số lệnh đã gửi.

| Chế độ | Số vòng | Lệnh đã ack | Mất | Lệnh in-flight vẫn được lưu |
|---|---:|---:|---:|---:|
| `always` (+ 1 vòng SIGTERM) | 100 | 17 045 | **0** | 396 |
| `everysec` | 30 | 77 655 | **0** | 8 |

`everysec` không mất gì vì kill -9 chỉ giết tiến trình, **page cache của kernel vẫn còn**. Muốn thấy khác biệt giữa `always` và `everysec` phải mô phỏng mất điện (tắt VM), việc này crash test không làm. CI chạy job `crash` với `always` 100 vòng và `everysec` 20 vòng.

## F5.8: Ghi liên tục dưới giới hạn bộ nhớ (18/12/2026)

**Cách chạy** (script: [scripts/bench_eviction.sh](../scripts/bench_eviction.sh)): `sh scripts/bench_eviction.sh`. Server Go và Redis 7.4 chạy trong container Linux, cùng mạng Docker, không bật AOF/RDB.

### Ghi liên tục: `maxmemory 100mb`, `allkeys-lru`

`redis-benchmark`: 50 client, 1 000 000 lệnh `SET` giá trị 100 byte trên **5 000 000 key ngẫu nhiên** (`-r`), không pipeline. Không giới hạn thì dữ liệu lên ~160–210 MB, nên với 100 MB server phải đuổi key liên tục. 3 vòng, lấy **trung vị**. "RAM container" là số `docker stats` báo sau khi chạy xong. Hàng "đã sửa" chỉ đo lại thông lượng và RAM (3 vòng, trung vị).

| Server | Giới hạn | SET/s | p99 (ms) | `used_memory` | Key còn lại | Key bị đuổi | RAM container |
|---|---|---:|---:|---:|---:|---:|---:|
| Go | không | 39 502 | 2.79 | 208.5 MB | 906 518 | 0 | 256 MiB |
| Redis 7.4 | không | 76 417 | 1.59 | 161.1 MB | 906 397 | 0 | 170 MiB |
| Go (bản đầu) | 100 MB | 33 551 | 3.28 | **100.0 MB** | 433 893 | 498 667 | **212 MiB** |
| Go (đã sửa) | 100 MB | 36 789 | 3.06 | — | — | — | **130 MiB** |
| Redis 7.4 | 100 MB | 73 768 | 1.52 | 98.9 MB | 559 792 | 360 784 | 103 MiB |

- **Giới hạn được giữ đúng**: `used_memory` của bản Go dừng đúng ở 100 MB suốt quá trình ghi, không lệnh nào bị lỗi (`allkeys-lru` luôn có key để đuổi). Test tự động cùng kịch bản (nhỏ hơn) chạy trong CI: `TestContinuousWritesUnderMaxMemory`.
- **Chi phí của việc đuổi key nhỏ**: bật giới hạn chỉ làm Go chậm đi ~7% (39.5k → 36.8k SET/s), Redis ~3%. Lấy mẫu 5 key + pool 16 phần tử là O(1) cho mỗi key bị đuổi.
- **Mỗi key tốn nhiều byte hơn Redis**: cùng 100 MB, Go giữ 433 893 key (~242 byte/key) còn Redis giữ 559 792 key (~187 byte/key). Ước lượng của Go phản ánh **heap Go thật** (đã kiểm chứng sai số < 3% trong `TestMemoryEstimateMatchesHeap`), mà object Go (header string, entry của map, con trỏ) to hơn `robj`/`sds` của Redis.
- **Phát hiện và sửa: RAM thật gấp đôi `maxmemory`.** Bản đầu giữ dữ liệu ở 100 MB nhưng tiến trình chiếm **212 MiB**. Lý do: GC của Go mặc định (`GOGC=100`) để heap phình tới ~2 lần dữ liệu sống rồi mới dọn, nên key đã bị đuổi vẫn nằm trong heap chờ GC. Sửa: khi có `maxmemory`, server đặt **giới hạn bộ nhớ mềm của Go runtime** (`debug.SetMemoryLimit`) = `maxmemory × 1.25 + 16 MB`, cập nhật khi `CONFIG SET maxmemory`; người dùng tự đặt `GOMEMLIMIT` thì giữ nguyên của họ. GC chạy sớm hơn khi heap gần giới hạn: RAM còn **130 MiB**, thông lượng không đổi (chênh lệch nằm trong nhiễu). Chỉ binary `redis-server` bật cơ chế này, vì giới hạn là của cả tiến trình còn test chạy nhiều server trong một tiến trình.
- Thông lượng ghi chỉ bằng ~50% Redis ở kịch bản này (thấp hơn mức 74% ở test SET của giai đoạn 3) vì dữ liệu lớn: map tăng kích thước và GC phải quét heap cả trăm MB.

### Chất lượng đuổi key: `redis-cli --lru-test`

`redis-cli --lru-test 1000000` (công cụ có sẵn của Redis) vừa ghi vừa đọc key chọn theo **phân phối lũy thừa** (một ít key rất nóng, phần lớn hiếm khi dùng), in tỉ lệ hit mỗi giây. Chạy 40 giây, lấy trung bình **10 giây cuối** (đã ổn định). Giới hạn 20 MB để bộ nhớ đầy nhanh.

| Chính sách | Go, 20 MB (148k key) | Redis, 20 MB (248k key) | Go, 34 MB (246k key) |
|---|---:|---:|---:|
| `allkeys-lru` | 52.6% | 77.5% | **77.4%** |
| `allkeys-lfu` | 58.3% | 79.9% | — |
| `allkeys-random` | 47.8% | 69.8% | **69.7%** |

- Cùng 20 MB, Go hit ít hơn vì **chứa được ít key hơn** (148k so với 248k: giá trị chỉ 5 byte nên chi phí cố định của mỗi key chiếm phần lớn).
- Cho Go 34 MB để chứa **cùng số key** như Redis thì tỉ lệ hit **bằng Redis** (77.4% so với 77.5%; random 69.7% so với 69.8%): thuật toán lấy mẫu + eviction pool cho kết quả như của Redis. Khoảng cách còn lại hoàn toàn do kích thước mỗi key.
- LRU/LFU hơn random 8–10 điểm phần trăm: giữ lại key nóng đúng là điều chúng được thiết kế để làm.

## Giai đoạn 6: Replication (22/12/2026)

**Cách chạy:** `go test ./internal/core -run 'Million|TestWait' -v`. Master, replica và client nằm trong **cùng một tiến trình trên Windows** (loopback), đo một lần. Vì vậy đây là mức độ lớn để tham khảo, không phải số so sánh với Redis.

| Kịch bản | Thời gian |
|---|---:|
| Ghi 1 000 000 key vào master, replica nhận qua stream và khớp 100% | 7.9 s |
| Full resync 1 000 000 key cho replica mới, tới khi khớp 100% | 5.1 s |
| `SET` + `WAIT 2` (hai replica xác nhận), trung bình | 0.34 ms |

- "Khớp 100%" là so toàn bộ dữ liệu (`Digest`: mọi database, key, TTL, giá trị), không chỉ `DBSIZE`.
- `WAIT` nhanh vì master gửi `REPLCONF GETACK *` ngay khi có client chờ. Nếu chỉ dựa vào ACK định kỳ thì phải chờ tới 1 giây.
- Ngắt mạng 5 giây trong lúc ghi liên tục (`TestClusterSurvivesAFiveSecondCut`): replica nối lại bằng `+CONTINUE`, không full sync lại.

## F7.2: Profiling, tối ưu và benchmark cuối (22/12/2026)

### Tìm nút thắt bằng `pprof`

Đặt biến môi trường `REDIS_GO_PPROF=<địa chỉ>` thì server mở thêm `net/http/pprof` (mặc định tắt). Profile CPU 9 giây, 50 client, `SET` không pipeline, trong container Linux trên máy 14 luồng:

| CPU dùng ở đâu | Trước | Sau |
|---|---:|---:|
| `futex` (ru ngủ / đánh thức thread) | 34% | 18% |
| Tìm goroutine để chạy (`runtime.findRunnable`, gồm một phần `futex`) | 45% | 20% |
| Executor (`core.(*Server).run`: chạy lệnh, AOF, trao reply) | 8% | 16% |
| Tổng CPU đang dùng | 290% | 213% |

**Lệnh chỉ chiếm 8% CPU.** Tối ưu parser hay bảng băm lúc này gần như vô ích: tiền nằm ở bộ lập lịch của Go. Mỗi request ngắn đi qua ba goroutine (đọc → executor → ghi), và với 14 thread sẵn sàng, runtime liên tục đánh thức một thread rảnh rồi lại cho nó ngủ.

### Hai tối ưu được giữ lại

1. **Giới hạn 4 thread Go** ([procs.go](../cmd/redis-server/procs.go)). Chỉ có một goroutine chạy lệnh, nên thêm thread không làm lệnh nhanh hơn. Đã thử 1, 2, 3, 4, 6 và 14: mức 3–4 tốt nhất, mức 1–2 làm p99 khi pipeline tăng vọt vì I/O và GC giành CPU với executor. Máy ít CPU hơn giữ nguyên số CPU; đặt `GOMAXPROCS` để tự chọn. Đo riêng tác động của thay đổi này:

   | Kịch bản (trung vị) | 14 thread | 4 thread | Số vòng |
   |---|---:|---:|---:|
   | SET, 1 triệu key, 50 client | 38 910 | 59 523 | 5 |
   | GET, 1 triệu key, 50 client | 43 196 | 49 423 | 5 |
   | SET, 200 client | 42 034 | 50 414 | 8 |
   | SET, 500 client | 36 286 | 41 958 | 8 |

2. **Node skiplist nằm trong một lần cấp phát** ([skiplist.go](../internal/datastruct/skiplist/skiplist.go)). Benchmark cho thấy ZADD chỉ đạt ~40% Redis cả khi pipeline; profile chỉ ra 68% CPU nằm trong skiplist. Trước đây node và mảng `levels` là hai object, nên mỗi bước đi tốn hai lần cache miss. Giờ chúng nằm liền nhau như trong Redis. Bộ nhớ mỗi node không tăng (tổng hai size class cũ bằng một size class mới).

   | Sorted set 1 triệu member (trung vị 3 lần) | Trước | Sau | |
   |---|---:|---:|---:|
   | ZADD đổi score | 8 309 ns | 5 020 ns | −40% |
   | ZRANK | 3 984 ns | 2 661 ns | −33% |
   | ZADD member mới | 4 884 ns | 3 914 ns | −20% |

### Một tối ưu đã thử và bỏ

**Executor ghi thẳng ra socket** (non-blocking, chỉ nhờ goroutine ghi khi socket đầy), để bớt một lần chuyển goroutine. Không pipeline: không nhanh hơn (4 thread: 57 152 → 55 582; 3 thread: 58 944 → 59 086 req/s). Pipeline 16: +8% đến +19%. Bỏ, vì nó không giúp đúng chỗ yếu nhất, lại đưa syscall vào executor và cần mã riêng cho từng hệ điều hành.

### Kết quả cuối

**Cách chạy** (script: [scripts/bench_final.sh](../scripts/bench_final.sh)): `make bench-final`. 50 client, 100 000 key ngẫu nhiên; 60 000 request mỗi test không pipeline, 300 000 với pipeline 16 (`_P16`). Mỗi server được làm nóng trước, thứ tự xoay mỗi vòng, 5 vòng lấy **trung vị**. Ba server ("Trước" là bản trước F7.2) được đo trong cùng một lượt; máy và phiên bản như mục Môi trường.

| Test | Trước | Sau | Thay đổi | Redis 7.4 | Sau / Redis | p99 (ms): trước / sau / Redis |
|---|---:|---:|---:|---:|---:|---|
| SET | 45 214 | 58 823 | +30% | 84 269 | 70% | 2.487 / 1.231 / 1.095 |
| GET | 49 423 | 48 270 | −2% | 82 417 | 59% | 1.991 / 1.487 / 1.343 |
| INCR | 49 099 | 56 022 | +14% | 90 909 | 62% | 2.151 / 1.263 / 0.911 |
| LPUSH | 53 811 | 66 889 | +24% | 89 153 | 75% | 1.999 / 1.167 / 0.959 |
| HSET | 57 034 | 54 995 | −4% | 90 771 | 61% | 1.631 / 1.927 / 1.127 |
| ZADD | 34 324 | 47 318 | +38% | 92 165 | 51% | 2.527 / 1.431 / 1.143 |
| SET_P16 | 395 778 | 488 599 | +23% | 597 609 | 82% | 3.247 / 2.615 / 2.815 |
| GET_P16 | 399 467 | 422 535 | +6% | 621 118 | 68% | 2.943 / 2.479 / 2.471 |
| INCR_P16 | 351 288 | 430 416 | +23% | 696 055 | 62% | 4.503 / 3.327 / 2.399 |
| LPUSH_P16 | 567 107 | 717 703 | +27% | 409 276 | 175% | 2.535 / 1.839 / 3.127 |
| HSET_P16 | 453 172 | 472 440 | +4% | 562 851 | 84% | 2.583 / 2.679 / 2.831 |
| ZADD_P16 | 130 434 | 170 261 | +31% | 258 620 | 66% | 9.759 / 7.335 / 5.511 |

- **Độ tin cậy:** cùng một test vẫn lệch 10–30% giữa các lượt trên laptop này. Thay đổi vài phần trăm (GET, HSET, HSET_P16) coi như không đổi: một lượt đo trước đó, chưa có tối ưu skiplist, cho GET +35% và HSET +12%.
- **Vẫn thua Redis khi không pipeline (51–75%).** Phần còn lại chủ yếu là syscall và việc chuyển goroutine: Redis đọc nhiều socket trong một lượt `epoll` trên một thread, còn Go cho mỗi kết nối hai goroutine. Muốn rút ngắn nữa phải tự viết event loop trên `epoll`, tức bỏ `net` của thư viện chuẩn.
- **LPUSH_P16 cao hơn Redis** ở mọi lượt đo; Redis mã hoá list trong listpack nén còn bản Go chỉ thêm vào mảng, nên tốn ít CPU hơn nhưng nhiều bộ nhớ hơn. Đây là suy luận từ thiết kế, chưa profile Redis.
- Các mục benchmark ở trên được đo trước tối ưu này và không đo lại.

## v1.0.0: kiểm tra trước khi phát hành (23/12/2026)

Chạy trên Linux (Docker), bằng Go 1.27.5 và mã của bản phát hành.

### Thông lượng

**Cách chạy:** `make bench-final`, tham số như mục F7.2, 5 vòng lấy **trung vị**. Bảng trong README lấy từ đây.

| Test | Server Go | Redis 7.4 | Go / Redis | p99 (ms): Go / Redis |
|---|---:|---:|---:|---|
| SET | 58 083 | 78 226 | 74% | 1.391 / 1.127 |
| GET | 48 979 | 69 124 | 71% | 1.759 / 1.343 |
| INCR | 61 538 | 72 904 | 84% | 1.431 / 1.359 |
| LPUSH | 66 152 | 72 376 | 91% | 1.167 / 1.303 |
| HSET | 65 573 | 78 328 | 84% | 1.151 / 1.231 |
| ZADD | 53 380 | 75 853 | 70% | 1.391 / 1.455 |
| SET_P16 | 410 396 | 554 528 | 74% | 3.287 / 2.879 |
| GET_P16 | 377 358 | 531 914 | 71% | 2.951 / 2.975 |
| INCR_P16 | 376 884 | 601 202 | 63% | 3.415 / 2.711 |
| LPUSH_P16 | 642 398 | 331 125 | 194% | 2.295 / 5.183 |
| HSET_P16 | 436 046 | 473 933 | 92% | 3.255 / 3.479 |
| ZADD_P16 | 144 648 | 257 953 | 56% | 9.863 / 6.359 |

So với F7.2, đa số test có số tuyệt đối thấp hơn ở **cả hai** server, nên hai lượt chỉ so được bằng tỉ lệ. Tỉ lệ thay đổi theo cả hai chiều (GET 59% → 71%, ZADD_P16 66% → 56%), trong khoảng nhiễu 10–30% của máy này. Vì vậy không kết luận bản này nhanh hay chậm hơn bản trước.

### Độ đúng và độ bền

| Kiểm tra | Khối lượng | Kết quả |
|---|---|---|
| So sánh với Redis 7.4 | 200 chuỗi ngẫu nhiên × 3 000 lệnh (`COMPAT_SEED` 1000–1199) | 0 sai khác |
| Crash test `always` | 100 lần kill -9, 7 681 lệnh đã ack | mất **0** |
| Crash test `everysec` | 20 lần kill -9, 35 019 lệnh đã ack | mất **0** |
| Unit + integration với `-race` | toàn bộ | qua |
| Fuzz | 3 mục tiêu, mỗi mục tiêu 150 giây, tổng 9,0 triệu lần chạy | không lỗi |
