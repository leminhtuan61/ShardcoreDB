# ShardcoreDB as a benchmark target: a release build of this checkout.
# Build context is the repository root (see docker-compose.yml).
FROM rust:1-bookworm AS build
WORKDIR /src
# The machine that builds is often shared with other work.
ENV CARGO_BUILD_JOBS=4
COPY Cargo.toml Cargo.lock ./
COPY crates crates
# Cargo features of the server to build with, comma separated; none by default.
ARG FEATURES=""
# A directory of its own inside the cache below for this build, so that two
# builds of one source with different features, which compose may run at the
# same time, never copy each other's binary; none by default.
ARG TARGET_SUBDIR=""
# The target directory is a cache shared by every build of this Dockerfile on
# the machine, whichever checkout or commit it comes from. Cargo decides that
# a crate is fresh by comparing file times, so sources older than the last
# build there (a commit extracted with git archive, a checkout not edited
# lately) could be taken for already built, and the binary of another source
# copied out. Touching them makes cargo rebuild the workspace crates every
# time; the dependencies stay cached.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    find Cargo.toml Cargo.lock crates -type f -exec touch {} + \
    && cargo build --release --locked -p shardcoredb ${FEATURES:+--features "$FEATURES"} \
         ${TARGET_SUBDIR:+--target-dir "target/$TARGET_SUBDIR"} \
    && cp "target/${TARGET_SUBDIR:+$TARGET_SUBDIR/}release/shardcoredb" /usr/local/bin/shardcoredb

# Same base as the kevy target; it has the shell tools run.sh uses to read /proc.
FROM debian:bookworm-slim
COPY --from=build /usr/local/bin/shardcoredb /usr/local/bin/shardcoredb
ENTRYPOINT []
CMD ["shardcoredb"]
