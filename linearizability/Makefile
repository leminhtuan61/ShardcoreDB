.PHONY: test run run-kill run-linux run-kill-linux campaign campaign-linux soak soak-linux

# Static checks and the test program's own tests: the checker, the network
# between the nodes of a cluster, and cluster runs against a stand-in for a
# replicated server whose members can change. Needs Go only, runs on any
# host, and takes about four minutes.
test:
	test -z "$$(gofmt -l .)"
	go vet ./...
	go test ./...

# The default run: clients against one server that is paused and continued.
# It must pass. Linux only, like the server; RUN_ARGS adds test options, e.g.
# `make run RUN_ARGS="-duration 5m -seed 42"`.
run:
	./run.sh $(RUN_ARGS)

# The run with the server killed and restarted as well. A server that keeps
# its data in memory only loses acknowledged writes on a kill, so this run is
# expected to report a violation.
run-kill:
	./run.sh -nemesis kill,pause $(RUN_ARGS)

# The same two inside the Linux development container, from any host. Needs
# Docker; see docker/dev/README.md.
run-linux:
	../docker/dev/run.sh linearizability/run.sh $(RUN_ARGS)

run-kill-linux:
	../docker/dev/run.sh linearizability/run.sh -nemesis kill,pause $(RUN_ARGS)

# Many runs against a cluster of three nodes under one mix of faults; see
# campaign.sh. `make campaign CAMPAIGN_ARGS="-mix kill-leader -runs 10"`, or
# `CAMPAIGN_ARGS=-short` for the short one that `make check-linux` runs.
campaign:
	./campaign.sh $(CAMPAIGN_ARGS)

campaign-linux:
	../docker/dev/run.sh linearizability/campaign.sh $(CAMPAIGN_ARGS)

# One cluster of three nodes for hours under a moderate load and faults,
# checked the whole time; see soak.sh. `make soak SOAK_ARGS="30m"`.
soak:
	./soak.sh $(SOAK_ARGS)

soak-linux:
	../docker/dev/run.sh linearizability/soak.sh $(SOAK_ARGS)
