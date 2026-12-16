# Benchmark

Số liệu đo thật, ghi cả khi thua Redis. Mỗi mục ghi rõ máy, lệnh chạy và cách đọc kết quả.

## Môi trường

| | |
|---|---|
| Máy | Laptop Intel Core Ultra 7 155U (14 luồng, nhân P + E), Windows 11 |
| Docker | Docker Desktop 28.4 (VM Linux, 14 CPU, 8 GB RAM cho VM) |
| Server Go | build bằng `golang:1.27-alpine`, `CGO_ENABLED=0`, chạy trong container |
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

**Việc tiếp theo (F7.2):** profile CPU bằng `pprof` để biết chính xác 20 µs mỗi request đi đâu (syscall, chuyển goroutine qua channel, cấp phát khi parse), rồi tối ưu và đo lại.
