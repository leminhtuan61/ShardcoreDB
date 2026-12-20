# In-memory DB (RESP-compatible) — Plan

> Side project: KV in-memory, shared-nothing thread-per-core, viết bằng Rust, tương thích tập con giao thức Redis (RESP).
> Mục tiêu: một con số benchmark đáng khoe + chuỗi bài Substack + GitHub stars.
> Giả định: làm ngoài giờ ~10–12h/tuần, ~13 tuần tới launch.

---

## 1. Định vị & trục để flex

Không cố thắng throughput thô so với Dragonfly/Garnet. Flex ở 3 trục đo được, tái lập được:

| Trục | Mục tiêu | So với |
|---|---|---|
| Memory / key (key 16B, value 32B, có TTL) | ~65–75B/key | Redis ~120–160B (ước lượng, phải đo lại) |
| Snapshot | throughput giảm < 10%, RSS tăng < 5% | Redis BGSAVE (fork), Dragonfly (Aiven đo thấy ~30% dip) |
| Throughput / core | ±20% Dragonfly; p99.9 tốt hơn ở `SET NX PX` | Dragonfly ~60K ops/s/core non-pipelined (3.8M QPS / 64 core) |

Câu chuyện workload: **idempotency key + rate limit cho payment**.

### Mốc tham chiếu công khai
- Dragonfly: ~3.8M QPS trên c6gn.16xlarge (25× Redis single process); pipeline 30 → 10M SET / 15M GET.
- Dragonfly trên c7gn: 6.43M ops/s (blog 2024).
- Garnet (VLDB): throughput/node chuẩn hoá theo Redis — Dragonfly 10×, Garnet 108×.

---

## 2. Thiết kế (tóm tắt)

Giống Dragonfly ~70%; mượn Seastar (runtime), Memcached (slab), Swiss table (index). Khác Garnet (shared-memory/Tsavorite).

```
client ──TCP──► [core i: io_uring loop]
                   │ RESP parse (zero-copy, batch)
                   │ shard = xxh3(key) % N
                   ├─ local  → execute trên shard i
                   └─ remote → SPSC ring [i→j] (batched) → core j execute → ring [j→i] → reply slot
                 reply slots theo seq/connection → flush in-order → batched send
```

### 2.1 I/O
- [ ] Mỗi core 1 thread pinned, 1 io_uring, 1 listener `SO_REUSEPORT`.
- [ ] Multishot accept/recv, provided buffer ring, send batched (1 submit/vòng lặp).
- [ ] Kernel ≥ 6.0.

### 2.2 Dispatcher
- [ ] `shard = xxh3(key) % N`.
- [ ] SPSC ring cho mỗi cặp core, chuyển theo lô; core đích poll ring xen kẽ completion io_uring.
- [ ] **Reply ordering**: mỗi connection có mảng reply slot đánh seq; flush prefix liên tục đã xong.

### 2.3 Storage (per shard)
- [ ] Directory → segment; mỗi segment là Swiss table nhỏ (1–4K slot); đầy thì split segment (không rehash toàn bảng).
- [ ] Slot: 1B control (7-bit hash) + 8B offset vào slab.
- [ ] Item layout trong slab:
  ```
  flags u8 | klen u8 | vlen u16 | expire_at u32 | version u32 | key | value
  ```
  - `expire_at`: giây, tương đối theo epoch base của shard.
  - `version`: phục vụ snapshot.
- [ ] Slab size class kiểu memcached, arena riêng mỗi shard, không lock; value > ~4KB cấp phát riêng.
- [ ] Ước lượng: 16B key + 32B value → item 60B → class 64B; slot ~10B ở load 0.875 → **~74B/key**.

### 2.4 TTL
- [ ] Lazy expire khi đọc.
- [ ] Sweeper quét dần segment theo ngân sách mỗi tick (vd 1 segment/ms).
- [ ] Không có expire dict / timing wheel → 0 byte thêm mỗi key.
- [ ] Coarse clock cập nhật mỗi tick của vòng lặp.

### 2.5 Snapshot không fork
- [ ] Bắt đầu ở epoch E, duyệt segment tuần tự.
- [ ] Ghi vào segment chưa serialize → serialize segment đó trước (COW theo segment).
- [ ] Ghi file qua io_uring; load lại lúc khởi động.
- [ ] RAM thêm chỉ cỡ vài segment.

### 2.6 Ngoài scope v1 (ghi rõ trong README)
- MULTI/EXEC, Lua, replication, cluster, eviction.
- MGET/DEL nhiều key: fan-out theo shard, **không atomic cross-shard**.

---

## 3. Lộ trình

### Tuần 0 — Bench harness trước code
- [ ] Repo + CI (fmt, clippy, test).
- [ ] Docker: Redis, Valkey (bật io-threads), Dragonfly.
- [ ] Script memtier pin core server/client, xuất CSV: QPS, p50/p99/p99.9, RSS.
- [ ] Chạy baseline trên máy local.
- **Exit:** 1 lệnh ra bảng baseline, chạy lại cho kết quả ổn định.

### Tuần 1–2 — Single-core server
- [ ] Event loop trên crate `io-uring` (không runtime).
- [ ] RESP parser zero-copy + `cargo-fuzz`.
- [ ] `PING`, `GET`, `SET`, `DEL` (tạm dùng `HashMap`).
- **Exit:** redis-cli & go-redis chạy được; memtier 1 core ≥ Redis single-thread.
- 📝 Bài 1: *Vì sao build thêm một DB nữa* + số baseline.

### Tuần 3–4 — Storage engine
- [ ] Slab allocator + size class.
- [ ] Segment Swiss table + split.
- [ ] Gom `unsafe` vào 1 module; Miri; proptest so với model `HashMap`.
- [ ] Microbench `criterion`: lookup/insert ns ở 10M key.
- **Exit:** ≤ 80B/key ở 10M key (16B/32B); lookup < 100ns.
- 📝 Bài 2: *74 byte mỗi key: slab + segment*.

### Tuần 5–7 — Multi-core shared-nothing (phase khó nhất, có 1 tuần buffer)
- [ ] N thread pinned + `SO_REUSEPORT`.
- [ ] SPSC ring giữa các core, batching hop.
- [ ] Reply slot theo seq, flush in-order.
- [ ] MGET / multi-key DEL fan-out + gather.
- [ ] Test ordering: pipeline ngẫu nhiên có lệnh cross-shard, so với model.
- **Exit:** scale ≥ 80% tuyến tính tới N core; ≥ 80K ops/s/core non-pipelined.
- 📝 Bài 3: *Giữ thứ tự reply khi request nhảy giữa các core*.

### Tuần 8–9 — TTL + lệnh payment
- [ ] `SETEX`, `SET NX PX`, `EXPIRE`, `TTL`, `INCR`, `INCRBY`.
- [ ] Coarse clock, lazy expire, sweeper.
- [ ] **Differential testing**: cùng chuỗi lệnh ngẫu nhiên chạy trên Redis và DB này, so từng reply.
- **Exit:** 0 lệch sau 10M lệnh; RSS giảm lại sau mass expire.

### Tuần 10–11 — Snapshot không fork
- [ ] Versioned segment, COW theo segment.
- [ ] Ghi/đọc snapshot qua io_uring.
- [ ] Đo song song Redis BGSAVE (fork spike) và Dragonfly.
- **Exit:** snapshot 10M key: throughput giảm < 10%, RSS tăng < 5%.
- 📝 Bài 4: *Snapshot không fork*.

### Tuần 12–13 — Benchmark & launch
- [ ] AWS c7gn vài giờ, client và server tách máy.
- [ ] Target của benchmark cuối: Redis, Valkey, Dragonfly, kevy (kevy chỉ có ở benchmark cuối; baseline Tuần 0 vẫn là Redis/Valkey/Dragonfly).
- [ ] Nhờ người review độ công bằng: Redis Cluster N shard, Valkey io-threads, Dragonfly và kevy tune đúng (kevy cũng phải được tune kỹ như các đối thủ khác).
- [ ] Công bố harness + raw CSV + p50/p99/p99.9, không chỉ QPS.
- [ ] README: giới hạn + trường hợp thua.
- [ ] Đăng HN, r/rust, X, cộng đồng dev Việt.
- 📝 Bài 5: *Kết quả benchmark*.

---

## 4. Stack

| Việc | Lựa chọn |
|---|---|
| I/O | `io-uring` crate |
| Pin core | `core_affinity` |
| Hash | `xxhash-rust` (xxh3) |
| Index | tự viết segment Swiss table (tham khảo `hashbrown` raw table) |
| Allocator (phần ngoài slab) | `mimalloc` |
| Test | `proptest`, Miri, `cargo-fuzz` |
| Bench | `criterion` (micro), `memtier_benchmark` (macro) |

---

## 5. Nguyên tắc benchmark

- Client memtier luôn chạy trên core/máy riêng; kiểm tra CPU client không bão hoà.
- Cùng phần cứng, cùng payload, cùng số connection.
- Tune incumbent đúng cách (bài học Redis phản pháo Dragonfly bằng Redis Cluster nhiều shard).
- Công bố cả p50/p99/p99.9 và RSS, kèm lệnh để người khác chạy lại.

---

## 6. Rủi ro

| Rủi ro | Giảm thiểu |
|---|---|
| Bug thứ tự reply ở multi-core | 1 tuần buffer; test pipeline ngẫu nhiên với model |
| Bug ngữ nghĩa so với Redis | Differential testing |
| memtier thành nút thắt | Tách máy, theo dõi CPU client |
| `unsafe` gây lỗi bộ nhớ | Cô lập module, Miri + fuzz |
| Phình scope (cluster, Lua) | Chỉ làm sau launch |

---

## 7. Nguồn

- Dragonfly README & benchmark: https://github.com/dragonflydb/dragonfly
- Dragonfly trên c7gn (6.43M ops/s): https://www.dragonflydb.io/blog/2024-new-year-new-number
- Garnet paper (VLDB): https://www.vldb.org/pvldb/vol19/p224-chandramouli.pdf
- Aiven: Dragonfly vs Redis (snapshot dip): https://aiven.io/blog/aiven-for-dragonfly-vs-aiven-for-caching-benchmarking
- Redis phản hồi Dragonfly: https://redis.io/blog/redis-architecture-13-years-later/
- kevy (mới đọc README trên docs.rs; chưa đọc code, chưa đo): https://docs.rs/crate/kevy/6.0.0

---

## 8. Thay đổi so với bản gốc

- 2026-12-20: thêm kevy vào danh sách đối thủ của benchmark cuối (Tuần 12–13) và mục 7. Không đổi baseline Tuần 0 và các mục tiêu số ở mục 1.
