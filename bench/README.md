# Bench harness

Một lệnh chạy hết các target và in bảng baseline:

```sh
make baseline          # = ./bench/run.sh, mặc định RUNS=2
```

Cần: `docker` (compose v2) và `python3`. Không cần cài memtier hay server nào trên máy —
tất cả chạy trong container với version đã pin. Kết quả nằm ở `bench/results/<run-id>/`:

| File | Nội dung |
|---|---|
| `results.csv` | 1 dòng cho mỗi (run, target, test): QPS, p50/p99/p99.9, RSS, CPU server, CPU client |
| `summary.md` | bảng đã in ra màn hình (trung bình các run + độ lệch giữa các run) |
| `env.txt` | kernel, Docker, số CPU, THP, digest của image, tham số workload |
| `run<N>/<target>/<test>/` | raw: `memtier.json`, `memtier.log`, snapshot `/proc` của server, CPU time của client |

`bench/results/` không commit (gitignore). Baseline được công bố thì chép vào
`bench/baselines/<tên>/` (chỉ `results.csv`, `summary.md`, `env.txt`).

## Harness đo gì

Với mỗi run, mỗi target (chỉ **một** server chạy tại một thời điểm, container mới hoàn toàn):

1. Khởi động server, pin vào `SERVER_CPUS` bằng cgroup cpuset.
2. **load**: `SET` toàn bộ `KEYS` key (mỗi key đúng 1 lần), có TTL. Kiểm tra `DBSIZE == KEYS`.
3. Warmup 5s (không ghi số).
4. Các test, mỗi test `DURATION` giây: `get` (0:1), `set` (1:0, có TTL), `mixed` (SET:GET 1:10), key ngẫu nhiên đều.
5. Trước/sau mỗi bước đọc `/proc/<pid>/status` + `stat` của server: RSS, RSS đỉnh, CPU đã dùng.

Giống nhau cho mọi target: key **16B** (`key:` + 12 chữ số), value **32B**, cùng số connection,
cùng pipeline, cùng cpuset, cùng client. memtier chạy trong container riêng pin vào
`CLIENT_CPUS` (không giao với `SERVER_CPUS`).

Cột `client CPU` = CPU memtier đã dùng / số core cấp cho nó. ≥ 85% thì `summary.md` in cảnh báo:
khi đó client là nút thắt và con số đang đo memtier chứ không phải server.

### Tham số (biến môi trường)

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `TARGETS` | `redis valkey dragonfly` | target cần chạy |
| `RUNS` | `2` | số lần lặp toàn bộ; ≥ 2 mới có độ lệch |
| `TESTS` | `get set mixed` | |
| `DURATION` / `WARMUP` | `30` / `5` | giây |
| `KEYS` | `1000000` | |
| `CLIENTS` / `THREADS` | `25` / số core client | connection mỗi thread / số thread memtier |
| `PIPELINE` | `1` | |
| `SERVER_CPUS` / `CLIENT_CPUS` | 1/4 đầu / phần còn lại | cpuset, vd `0-1` và `2-7` |
| `REDIS_IO_THREADS` / `VALKEY_IO_THREADS` / `DRAGONFLY_THREADS` | core+1 / core / core | xem "Tune incumbent" |

Thêm target mới (vd OverkillDB ở tuần 1–2): thêm service vào `docker-compose.yml` và một dòng
vào `port_of` / `threads_of` trong `run.sh`.

## Tune incumbent

Nguyên tắc (PLAN mục 5): tune đối thủ cho công bằng. Lý do từng flag ghi ngay trong
[`docker-compose.yml`](docker-compose.yml). Hai quyết định dựa trên số đo trên máy này
(server 2 core, test `mixed`, mỗi cấu hình **một** lần 10s — đủ để thấy chênh 2×, không đủ để
phân biệt vài %):

**Chia core server/client.** memtier tốn CPU cho mỗi request nhiều hơn server. Chia đôi 4+4 trên
8 vCPU thì client dùng 70–80% CPU và cả ba target dồn về cùng ~240–270K ops/s — tức đang đo
client. Chia 2+6 thì client còn 30–55% và các target tách hẳn nhau. Mặc định vì vậy là 1/4 số
core cho server.

**Số thread I/O.**

| io-threads | Redis 8.12.2 (ops/s, core bận) | Valkey 9.2.2 (ops/s, core bận) |
|---|---|---|
| 1 | 137K, 0.88 | 143K, 0.98 |
| 2 | 125K, 1.11 | 151K, 1.97 |
| 3 | **248K, 1.95** | 75K, 2.00 |
| 4 | 230K, 1.92 | – |

Redis với `io-threads` = số core gần như không dùng thêm core nào; phải core+1 mới lấp đầy.
Valkey thì ngược lại: thread I/O busy-poll nên nhiều hơn số core là tụt một nửa. Dragonfly:
`proactor_threads` = số core. Đây là kết quả trên 2 core trong VM — **phải sweep lại trên máy
benchmark thật** (`REDIS_IO_THREADS=… TARGETS=redis RUNS=1 ./bench/run.sh`).

Chưa làm, để dành tuần 12–13: Redis Cluster N shard (cách Redis dùng nhiều core cho việc thực
thi lệnh — với một instance, phần execute vẫn đơn luồng nên bảng dưới bất lợi cho Redis khi số
core tăng), và client/server tách máy.

Ghi chú khác: image `redis:8.12.2` tự nạp các module (bloom, search, timeseries, JSON), làm RSS
lúc rỗng cao hơn (~24MB so với ~13–15MB); cột bytes/key đã trừ RSS rỗng nên không bị ảnh hưởng.
