# Server options

The server is configured from the command line only; there is no configuration file yet.

The server needs Linux with kernel 6.0 or later.

```sh
cargo run --release -p overkilldb -- --port 6379
```

The server listens on `127.0.0.1` unless `--bind` says otherwise; there is no
authentication, so do not expose it to an untrusted network.

By default the server starts one thread per available core and pins each to a core.
`--threads N` sets the number of threads, which is also the number of shards; `--no-pin`
leaves the threads unpinned. `SIGINT` or `SIGTERM` stops the server.

| Option | Meaning |
|---|---|
| `--bind ADDR`, `--port PORT` | Address and port to listen on (default `127.0.0.1`, `6379`; port `0` picks a free port) |
| `--threads N` | Number of threads, each owning one shard (default: one per available core) |
| `--no-pin` | Do not pin threads to cores |
| `--snapshot-dir DIR` | Directory for [snapshots](snapshots.md): `BGSAVE` and `SAVE` write there, and the server loads from there when it starts (default: none, no snapshots) |
| `--recv-buffers N`, `--recv-buffer-size BYTES` | Receive buffers per thread (default 1024 × 16 KiB) |
| `--ring-capacity N` | Capacity, in batches, of the ring between each pair of threads (default 64) |
| `--spin-us MICROS` | How long a thread waiting for results from other threads polls before it sleeps (default 0). The poll ends early when the thread has I/O to handle |
| `--output-buffer-limit BYTES` | Replies a connection may have waiting to be read by its client before the server stops taking requests from it; it resumes at half of this (default 1048576; 0 disables) |
| `--output-buffer-hard-limit BYTES` | Replies waiting to be read above which a connection is closed (default 67108864; 0 disables; must not be below `--output-buffer-limit`). A single reply larger than this cannot be delivered |
| `--exact-queue-size` | Fail to start instead of running with smaller io_uring queues when the kernel cannot allocate the preferred size; use it when measuring |

`overkilldb --help` prints the same list.

## Running on macOS or an older kernel

On macOS, or any host without a recent Linux kernel, run it in the development container
(Docker required; see [`docker/dev/`](../docker/dev/README.md)):

```sh
PUBLISH=6379 docker/dev/run.sh cargo run --release -p overkilldb -- --bind 0.0.0.0
redis-cli -p 6379 ping        # from the host
```
