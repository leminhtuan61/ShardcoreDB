# The valkey-cluster target: the stock Valkey image with a start script that
# runs one valkey-server per core and joins them into a cluster.
ARG VALKEY_VERSION=9.2.2
FROM valkey/valkey:${VALKEY_VERSION}
COPY valkey-cluster.sh /usr/local/bin/scbench-valkey-cluster
USER valkey
WORKDIR /tmp
ENTRYPOINT []
CMD ["sh", "/usr/local/bin/scbench-valkey-cluster"]
