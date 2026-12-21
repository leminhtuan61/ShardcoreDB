# Building and testing

Requires a recent stable Rust toolchain.

```sh
cargo build --workspace
make check         # cargo fmt --check, cargo clippy -D warnings, cargo test
```

The workspace builds everywhere, but the server and its integration tests need Linux. On
other hosts `make check` covers only the portable parts; run the full set in the development
container (see [`docker/dev/`](../docker/dev/README.md)):

```sh
make check-linux   # make check, plus redis-cli and go-redis against the server, in the container
```

## Differential test against Redis

`docker/dev/redis-diff.sh` runs one seeded random command stream on Redis (a pinned version,
in a container of its own) and on OverkillDB with 4 threads, and compares every reply:
values, integers and error messages, byte for byte. It needs Docker.

```sh
docker/dev/redis-diff.sh                             # 100000 commands, random seed
COMMANDS=10000000 SEED=1 docker/dev/redis-diff.sh    # a long run with a chosen seed
```

The stream covers every supported data command, well-formed and malformed, on a small set of
keys, and follows from the seed alone; the seed is printed, so a failure can be replayed.
Time limits are tracked as intervals: `TTL`/`PTTL` replies are checked against the bounds
the key's deadline allows, short time limits are left to run out during the test, and a
reply for a key that could expire in the middle of a pipeline is counted as a race instead
of compared. CI runs it with a fresh seed on every run. Details are in
[`docker/dev/`](../docker/dev/README.md).

## What is tested

Each layer of the server has its own kind of test. Status labels are defined in
[Status and roadmap](roadmap.md#status-labels).

| Layer | Technique | Status |
|---|---|---|
| Protocol | Unit tests at every split point, round-trip property tests, `cargo-fuzz` targets built and run in CI | Implemented |
| Server I/O | Integration tests against the real binary: pipelining, partial reads, tiny receive buffers, large values with a slow reader, disconnects; clients that never read or read late, with the server's memory checked against a bound; the hard limit; Miri on the buffer ring; `redis-cli` and go-redis client checks | Implemented |
| Storage interface | Behavioural conformance tests written against the trait and instantiated per implementation | Implemented |
| Storage engine | The same conformance tests; property tests of random set/get/del/expiry/time-advance sequences, with sweep and cleaner steps, against `HashMapStore`; the test suite under Miri; a bytes-per-key test with an upper bound | Implemented |
| Log and cleaner | Model tests: random sets, overwrites of the same and of another size, deletes, deadline changes, sweep steps, cleaner steps and snapshot steps interleaved over many seeds; after every step every key reads back as the model says, every index entry points at a well-formed log entry, and the live bytes counted per log segment equal a recount. Overwrites of the same size must leave the log byte for byte as it was. A log limited to a few segments refuses writes with an error and recovers. Memory, by the engine's accounting: after a random 90% of the keys are deleted or expire the log shrinks to the live data plus a stated slack; a hot-counter workload does not grow the log; an overwrite-heavy workload with changing sizes reaches a steady state. A step of the cleaner is bounded by its budget, moving an entry during a snapshot serializes its index segment first, and a step serializes at most one. The model test also runs under two thousand seeds in release mode in CI. A server test deletes most keys and checks through `INFO` that the idle server gives the segments back | Implemented |
| Multi-core | A deterministic simulation of several dispatchers with a seeded scheduler, and tests against the real server: random pipelines mixing local, cross-shard and multi-key commands from concurrent connections, compared reply by reply with a model, over many seeds and thread counts (including more threads than cores); clients disconnecting with results pending; signals; the SPSC ring under Miri with several schedules | Implemented |
| Semantics | Differential test: the same seeded random command stream on a pinned Redis and on OverkillDB with 4 threads, every reply compared; run in CI with a fresh seed each time | Implemented |
| Snapshot | Engine: random writes, deletes, expiry changes, sweeps, cleaner steps and snapshot steps interleaved over many seeds, the loaded snapshot compared with the model as it was when the snapshot began; a bound on the engine's extra memory during a snapshot. Server: connections writing during `BGSAVE` on several thread counts, restart (also with a different thread count), comparison with a model per connection; the server killed in the middle of a snapshot; heavy writes during a snapshot. Files: truncation at every length and a flipped bit at every position are detected; wrong version and missing files are startup errors | Implemented |
| Mass expiry | An engine test expires a large number of keys that nobody reads and checks that the engine's accounted memory comes back down; another checks that log segments in which everything has expired are dropped by the cleaner without a sweep; a server test checks that expired keys are swept while the server is idle | Implemented |
| Soak | Long mixed workload with mass expiry on a running server; process memory must come back down | Planned |
