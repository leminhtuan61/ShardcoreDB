# The load client of the test `hotkey` of run.sh (crates/loadgen): a release
# build of this checkout. Build context is the repository root.
FROM rust:1-bookworm AS build
WORKDIR /src
# The machine that builds is often shared with other work.
ENV CARGO_BUILD_JOBS=4
COPY Cargo.toml Cargo.lock ./
COPY crates crates
# A target directory of its own: the build of the server never sees it.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,id=shardcoredb-loadgen-target,target=/src/target \
    find Cargo.toml Cargo.lock crates -type f -exec touch {} + \
    && cargo build --release --locked -p shardcoredb-loadgen \
    && cp target/release/hotkey-load /usr/local/bin/hotkey-load

FROM debian:bookworm-slim
COPY --from=build /usr/local/bin/hotkey-load /usr/local/bin/hotkey-load
ENTRYPOINT []
CMD ["sleep", "infinity"]
