# shardcoredb-resp

Zero-copy, incremental RESP2 request parser and a small reply encoder. The API and its
contract are documented in the crate docs (`cargo doc -p shardcoredb-resp --open`).

## Testing

```sh
cargo test -p shardcoredb-resp
```

Unit tests cover every request form, pipelines, every split point of the input and malformed
input. `tests/roundtrip.rs` holds the property tests: random commands are encoded, split at
random points and parsed back, and arbitrary bytes must give the same outcome however they
are split. In all of these a request that is not complete is gone on with where the last read
ended (`Parser::missing`) as well as parsed from its first byte, and both must agree.

## Fuzzing

The fuzz targets live in `fuzz/`, a separate workspace because `cargo-fuzz` needs a nightly
toolchain:

- `parse`: arbitrary bytes; checks for panics, out-of-range results and outcomes that depend
  on how the input was split into reads, or on going on with an incomplete request instead
  of starting again. `fuzz/seeds/parse/` holds a few starting inputs.
- `roundtrip`: arbitrary commands, encoded, fragmented and parsed back.

```sh
cargo install cargo-fuzz
cd crates/resp/fuzz
cargo +nightly fuzz run parse corpus/parse seeds/parse -- -max_total_time=600 -max_len=512
cargo +nightly fuzz run roundtrip -- -max_total_time=600 -max_len=1024
```

Without a local nightly toolchain, the same commands run in the `rustlang/rust:nightly`
Docker image with the repository mounted.
