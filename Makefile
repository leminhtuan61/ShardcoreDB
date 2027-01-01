.PHONY: baseline bench-smoke bench-test check check-split check-feature check-node check-clients check-linux

# Full baseline: every target, RUNS=2, prints the table and writes raw CSV to
# bench/results/<run-id>/. Override knobs via env, e.g. `make baseline RUNS=3`.
baseline:
	./bench/run.sh

# ~2 minute sanity check of the harness itself; the numbers are meaningless.
bench-smoke:
	RUNS=1 DURATION=5 WARMUP=2 KEYS=200000 RUN_ID=smoke ./bench/run.sh

# Unit tests of the harness's own parsing and table code. Needs no docker.
bench-test:
	python3 -m unittest discover -s bench/tests

# The server is checked twice: as it is built by default, and with the
# `replication` feature, which brings in the replication crate. As built by
# default, the suites that start the server run once more against a server
# that splits commands on keys of several shards (`--multi-key split`). With the
# feature, the suites that start the server run once more against a single
# replicated node (on Linux; elsewhere they hold no tests).
check:
	cargo fmt --all --check
	cargo clippy --workspace --all-targets -- -D warnings
	cargo test --workspace
	$(MAKE) check-split
	$(MAKE) check-feature
	$(MAKE) check-node

# Parts of `check` and `check-linux`, each a target of its own, which the
# workflows run as separate jobs: Server the first, Replication the others,
# which are about the `replication` feature. TEST_FLAGS adds options of
# `cargo test`, e.g. `make check-node TEST_FLAGS=--no-fail-fast`.
check-split:
	SHARDCOREDB_TEST_MULTI_KEY=split cargo test -p shardcoredb $(TEST_FLAGS) \
		--test server --test multicore --test backpressure --test hotkeys --test turns

check-feature:
	cargo clippy -p shardcoredb --all-targets --features replication -- -D warnings
	cargo test -p shardcoredb --features replication $(TEST_FLAGS)

check-node:
	SHARDCOREDB_TEST_REPLICATED=1 cargo test -p shardcoredb --features replication $(TEST_FLAGS) \
		--test server --test multicore --test backpressure --test hotkeys --test turns

# Needs redis-cli and Go, and Linux.
check-clients:
	crates/shardcoredb/tests/clients/run.sh
	crates/shardcoredb/tests/clients/run.sh --replicated
	crates/shardcoredb/tests/clients/run.sh --cluster

# The same checks inside the Linux development container, where the server and
# its integration tests can run, followed by redis-cli and go-redis against the
# server, against the server as a single replicated node, and go-redis against
# a cluster of three nodes whose leader is killed, and by the short campaign
# of the linearizability test against three nodes under every fault it has
# (about 75 seconds; see linearizability/README.md). Needs Docker; see
# docker/dev/README.md.
check-linux:
	docker/dev/run.sh sh -c 'make check && make check-clients \
		&& SERVER_PROFILE=dev linearizability/campaign.sh -short'
