# ShardcoreDB as a benchmark target: a release build of this checkout.
# Build context is the repository root (see docker-compose.yml).
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p shardcoredb \
    && cp target/release/shardcoredb /usr/local/bin/shardcoredb

# Same base as the kevy target; it has the shell tools run.sh uses to read /proc.
FROM debian:bookworm-slim
COPY --from=build /usr/local/bin/shardcoredb /usr/local/bin/shardcoredb
ENTRYPOINT []
CMD ["shardcoredb"]
