# Tools the harness runs on a benchmark host: `ip` for the host inspection of
# preflight.sh and `perf` for the counters of run.sh. perf is the Debian build;
# it does not have to match the kernel of the host to count events.
FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends iproute2 linux-perf \
    && rm -rf /var/lib/apt/lists/*
ENTRYPOINT []
CMD ["sleep", "infinity"]
