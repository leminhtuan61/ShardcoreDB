# kevy (https://crates.io/crates/kevy) as a benchmark target, built from
# crates.io at a pinned version with its default features and its own lock file.
FROM rust:1-bookworm AS build
ARG KEVY_VERSION=6.0.0
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo install kevy --version "${KEVY_VERSION}" --locked --bin kevy --root /opt/kevy

FROM debian:bookworm-slim
COPY --from=build /opt/kevy/bin/kevy /usr/local/bin/kevy
ENTRYPOINT []
CMD ["kevy"]
