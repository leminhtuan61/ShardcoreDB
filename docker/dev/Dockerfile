# Linux development image for the io_uring server (see README.md in this directory).
#
# The server only runs on Linux, so on macOS it is built and tested inside this
# container. The image carries the Rust toolchain plus the clients used to check
# the server by hand: redis-cli and Go (for the go-redis check).
FROM golang:1.27 AS go

FROM rust:1-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends redis-tools netcat-openbsd \
    && rm -rf /var/lib/apt/lists/*

RUN rustup component add rustfmt clippy \
    && rustup toolchain install nightly --profile minimal --component miri,rust-src

COPY --from=go /usr/local/go /usr/local/go
ENV PATH="/usr/local/go/bin:${PATH}"

# Build output lives outside the bind-mounted repository (run.sh mounts a named
# volume here), so Linux artifacts never mix with the host's macOS `target/`.
ENV CARGO_TARGET_DIR=/target \
    GOPATH=/go-cache/path \
    GOCACHE=/go-cache/build \
    GOFLAGS=-buildvcs=false

WORKDIR /work
