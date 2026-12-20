# OverkillDB

KV in-memory, shared-nothing thread-per-core, viết bằng Rust, tương thích một tập con
giao thức Redis (RESP). Side project; plan 13 tuần đầy đủ ở [PLAN.md](PLAN.md).

## Mục tiêu

Không cố thắng throughput thô. Ba trục đo được và tái lập được (chi tiết: PLAN mục 1):

| Trục | Mục tiêu |
|---|---|
| Memory / key (key 16B, value 32B, có TTL) | ~65–75 B/key |
| Snapshot không fork | throughput giảm < 10%, RSS tăng < 5% |
| Throughput / core | ±20% so với Dragonfly; p99.9 tốt hơn ở `SET NX PX` |

Workload kể chuyện: idempotency key + rate limit cho payment.

## Trạng thái

**Tuần 0 — bench harness trước code.** Chưa có server: crate `overkilldb` mới chỉ là
khung rỗng để workspace và CI có sẵn. Server bắt đầu ở tuần 1–2.

## Ngoài scope v1

- `MULTI`/`EXEC`, Lua, replication, cluster, eviction.
- `MGET` / `DEL` nhiều key: fan-out theo shard, **không atomic cross-shard**.

## Phát triển

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Server sẽ dùng io_uring nên chỉ chạy trên Linux (kernel ≥ 6.0).
