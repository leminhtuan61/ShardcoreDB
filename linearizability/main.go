// A black-box linearizability test of the server.
//
// It starts the server binary, lets concurrent clients run commands on a few
// keys (GET, SET, SET NX, INCR and DEL, or one of the other workloads) while
// a nemesis disturbs the server, records when every operation was sent and
// answered, and checks that the history of every key is one that a single
// register could have produced.
//
//	go run . -bin path/to/shardcoredb [options] [-- server options]
//	go run . -bin path/to/shardcoredb -nodes 3 [options] [-- server options]
//	go run . -check results/history.jsonl
//
// With -nodes above 1 it starts a cluster of servers that reach each other
// through the harness, which can then cut the links between them.
//
// Exit status: 0 if the history is linearizable, 1 if it is not or if the
// server did not come back after a fault, 2 if the test itself failed or the
// checker ran out of time.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/anishathalye/porcupine"
)

const (
	exitOK        = 0
	exitViolation = 1
	exitError     = 2
)

type options struct {
	bin          string
	serverArgs   []string
	out          string
	nodes        int
	nodeThreads  int
	nodeArgs     string
	clusterID    int
	workload     string
	election     time.Duration
	clockSkew    time.Duration
	clockBound   time.Duration
	refusedApply bool
	check        string
	duration     time.Duration
	clients      int
	readers      int
	keys         int
	rate         float64
	nemeses      string
	faultEvery   time.Duration
	faultFor     time.Duration
	opTimeout    time.Duration
	recovery     time.Duration
	checkTimeout time.Duration
	seed         int64
}

func main() {
	var o options
	flag.StringVar(&o.bin, "bin", "", "the server binary to test")
	flag.StringVar(&o.out, "out", "results", "directory for the history, the server's log and the view of a violation")
	flag.IntVar(&o.nodes, "nodes", 1, "number of servers; above 1 they are started as one cluster")
	flag.IntVar(&o.nodeThreads, "node-threads", 2, "threads of every node of a cluster, which is also the number of its peer ports")
	flag.StringVar(&o.nodeArgs, "node-args", defaultNodeArgs, "arguments of every node of a cluster, with placeholders filled in per node")
	flag.IntVar(&o.clusterID, "cluster-id", 1, "the number that the nodes of the cluster share")
	flag.StringVar(&o.check, "check", "", "check the history in this file instead of running a test")
	flag.DurationVar(&o.duration, "duration", 20*time.Second, "how long the clients and the nemesis run")
	flag.IntVar(&o.clients, "clients", 8, "number of concurrent clients")
	flag.IntVar(&o.readers, "readers", -1, "number of further clients that only read; -1 means 2 for a cluster and none for a single server")
	flag.StringVar(&o.workload, "workload", workloadRegister, "what the clients do: "+strings.Join(workloadNames, ", "))
	flag.IntVar(&o.keys, "keys", 4, "number of keys the clients work on")
	flag.Float64Var(&o.rate, "rate", 500, "operations per second of one client; 0 for no limit")
	flag.StringVar(&o.nemeses, "nemesis", "pause", "comma-separated faults to inject: none, "+nemesisNames())
	flag.DurationVar(&o.faultEvery, "fault-every", 2*time.Second, "mean time between the end of one fault and the start of the next")
	flag.DurationVar(&o.faultFor, "fault-for", time.Second, "mean length of a fault")
	flag.DurationVar(&o.election, "election-timeout", 2*time.Second, "the longest the nodes wait for word from a leader before they elect another; pause-leader and delay go beyond it")
	flag.DurationVar(&o.clockSkew, "clock-skew", 3*time.Second, "the farthest the clock-skew nemesis moves a node's clock from the real time")
	flag.DurationVar(&o.clockBound, "clock-bound", 0, "how far the end of a time to live may be from where the test expects it; 0 means 500ms, plus twice -clock-skew if that nemesis runs")
	flag.BoolVar(&o.refusedApply, "refused-may-apply", false, "accept that a command on several keys that was answered with an error was applied to some of its keys")
	flag.DurationVar(&o.opTimeout, "op-timeout", time.Second, "how long a client waits for a reply")
	flag.DurationVar(&o.recovery, "recovery", 5*time.Second, "how long the servers may take to answer after a start or after a fault is healed")
	flag.DurationVar(&o.checkTimeout, "check-timeout", 2*time.Minute, "how long the checker may search")
	flag.Int64Var(&o.seed, "seed", 0, "seed of the random choices; 0 picks one")
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "usage: %s -bin path/to/server [options] [-- server options]\n       %s -check history.jsonl\n\n", os.Args[0], os.Args[0])
		flag.PrintDefaults()
	}
	flag.Parse()
	o.serverArgs = flag.Args()

	if o.check != "" {
		os.Exit(checkFile(o))
	}
	os.Exit(run(o))
}

// checkFile checks a history that an earlier run wrote.
func checkFile(o options) int {
	info, ops, _, err := readHistory(o.check)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	check := checkOptions{
		timeout: o.checkTimeout, clockBound: time.Duration(info.ClockBoundMs) * time.Millisecond,
		refusedMayApply: o.refusedApply,
	}
	if o.clockBound > 0 {
		check.clockBound = o.clockBound
	}
	return report(ops, check, filepath.Join(filepath.Dir(o.check), "violation.html"))
}

func run(o options) int {
	if o.bin == "" {
		flag.Usage()
		return exitError
	}
	if o.clients < 1 || o.keys < 1 || o.rate < 0 || o.nodes < 1 || o.nodeThreads < 1 {
		fmt.Fprintln(os.Stderr, "error: -clients, -keys, -nodes and -node-threads must be at least 1 and -rate at least 0")
		return exitError
	}
	if !slices.Contains(workloadNames, o.workload) {
		fmt.Fprintf(os.Stderr, "error: unknown -workload %q; the choices are: %s\n", o.workload, strings.Join(workloadNames, ", "))
		return exitError
	}
	if o.readers < 0 {
		o.readers = 0
		if o.nodes > 1 {
			o.readers = 2
		}
	}
	if o.seed == 0 {
		o.seed = time.Now().UnixNano()
	}
	if err := os.MkdirAll(o.out, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	historyPath := filepath.Join(o.out, "history.jsonl")

	newServers := newStandalone
	if o.nodes > 1 {
		newServers = newCluster
	}
	servers, err := newServers(o)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	defer servers.Close()
	// The faults draw from a source of their own, so that the choice of
	// node or links does not depend on how many faults there were before.
	history := newHistory()
	targets := faultTargets{
		nodes:           servers.Nodes(),
		network:         servers.network,
		rng:             rand.New(rand.NewSource(o.seed ^ 0x6e656d65)),
		note:            func(nemesis, detail string) { history.AddFault(nemesis, "step", detail, nil) },
		electionTimeout: o.election,
		clockSkew:       o.clockSkew,
	}
	nemeses, err := parseNemeses(o.nemeses, targets)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	if err := servers.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "error: starting the server:", err)
		return exitError
	}

	info := RunInfo{
		Seed: o.seed, Workload: o.workload, Clients: o.clients, Readers: o.readers, Keys: o.keys,
		Nodes: o.nodes, Server: o.bin, ServerArgs: o.serverArgs,
	}
	if o.nodes > 1 {
		info.NodeThreads = o.nodeThreads
	}
	if o.clockBound == 0 {
		o.clockBound = 500 * time.Millisecond
	}
	for _, nemesis := range nemeses {
		info.Nemeses = append(info.Nemeses, nemesis.Name())
		if nemesis.Name() == "clock-skew" && o.clockBound == 500*time.Millisecond {
			o.clockBound += 2 * o.clockSkew
		}
	}
	info.ClockBoundMs = o.clockBound.Milliseconds()
	// The seed fixes which operations each client issues and which faults
	// are injected for how long. How they interleave depends on timing, so
	// a run cannot be replayed exactly; the history file is the record.
	if o.nodes == 1 {
		fmt.Printf("seed %d, workload %s, %d clients, %d keys, nemesis %v, %v, server at %s\n",
			o.seed, o.workload, o.clients, o.keys, info.Nemeses, o.duration, servers.Addrs()[0])
	} else {
		fmt.Printf("seed %d, workload %s, %d clients and %d readers, %d keys, nemesis %v, %v, %d nodes of %d threads at %v\n",
			o.seed, o.workload, o.clients, o.readers, o.keys, info.Nemeses, o.duration, o.nodes, o.nodeThreads, servers.Addrs())
	}

	// An interrupt ends the run early; what was recorded is still checked.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	think := time.Duration(0)
	if o.rate > 0 {
		think = time.Duration(float64(time.Second) / o.rate)
	}
	load := newWorkload(o.workload, servers.Addrs(), o.keys, history, o.opTimeout, think)
	// A cluster needs a moment to agree on who serves clients. In a single
	// server a reply to PING, which the start waited for, says it all.
	serving := func() error {
		if o.nodes == 1 {
			return ping(servers.Addrs()[0], o.recovery)
		}
		return load.waitServing(time.Now().Add(o.recovery))
	}
	if o.nodes > 1 {
		if err := serving(); err != nil {
			fmt.Fprintln(os.Stderr, "error: starting the cluster:", err)
			return exitError
		}
	}

	var counters *counterWatch
	if o.nodes > 1 {
		counters = watchCounters(servers.Addrs())
	}

	clientsCtx, stopClients := context.WithCancel(context.Background())
	var clients sync.WaitGroup
	for i := 0; i < o.clients+o.readers; i++ {
		clients.Add(1)
		go func(seed int64) {
			defer clients.Done()
			load.runClient(clientsCtx, seed, i >= o.clients)
		}(o.seed + int64(i) + 1)
	}

	// The faults run for the given time and end healed. The clients go on
	// for a moment after that, and then every key is read once more.
	faultsCtx, stopFaults := context.WithTimeout(ctx, o.duration)
	faultErr := runFaults(faultsCtx, nemeses, history, rand.New(rand.NewSource(o.seed)), o.faultEvery, o.faultFor)
	stopFaults()
	if faultErr == nil {
		if err := serving(); err != nil {
			faultErr = fmt.Errorf("%w: not serving within %v of the last fault being healed: %v", errNoProgress, o.recovery, err)
		}
	}
	if faultErr == nil {
		sleep(ctx, 500*time.Millisecond)
	}
	stopClients()
	clients.Wait()
	if faultErr == nil && !load.finalReads(time.Now().Add(o.recovery)) {
		faultErr = fmt.Errorf("%w: the keys could not be read within %v of the clients stopping", errNoProgress, o.recovery)
	}
	// A server that ended by itself has failed, whatever the history says.
	if gone := servers.Gone(); gone != nil && !errors.Is(faultErr, errNodeGone) {
		faultErr = gone
	}

	ops, faults := history.Ops(), history.Faults()
	if err := writeHistory(historyPath, info, ops, faults); err != nil {
		fmt.Fprintln(os.Stderr, "error: writing the history:", err)
		return exitError
	}
	counts := map[string]int{}
	for _, op := range ops {
		counts[op.Outcome]++
	}
	injected := 0
	for _, fault := range faults {
		if fault.Action == "inject" {
			injected++
		}
	}
	fmt.Printf("%d operations (%d ok, %d refused, %d unknown), %d faults injected, %d failed connection attempts\n",
		len(ops), counts[outcomeOK], counts[outcomeFail], counts[outcomeUnknown], injected, load.dialFailures.Load())
	if counters != nil {
		total := counters.Stop()
		fmt.Printf("%d snapshots written and logs cut, %d snapshots sent to nodes behind the logs, %d taken in, %d not\n",
			total["compactions"], total["snapshots_sent"], total["loads_done"], total["loads_failed"])
	}
	fmt.Println("history:", historyPath)

	if faultErr != nil {
		if errors.Is(faultErr, errNoProgress) || errors.Is(faultErr, errNodeGone) {
			fmt.Fprintln(os.Stderr, "FAIL:", faultErr)
			return exitViolation
		}
		fmt.Fprintln(os.Stderr, "error:", faultErr)
		return exitError
	}
	if counts[outcomeOK] == 0 {
		fmt.Fprintln(os.Stderr, "error: no operation was answered, so nothing was tested")
		return exitError
	}
	check := checkOptions{timeout: o.checkTimeout, clockBound: o.clockBound, refusedMayApply: o.refusedApply}
	return report(ops, check, filepath.Join(o.out, "violation.html"))
}

// runFaults injects one fault after the other until the context ends, and
// returns with the last one healed. Gaps and lengths are spread evenly
// between half and one and a half times their means.
func runFaults(ctx context.Context, nemeses []Nemesis, history *History, rng *rand.Rand, every, length time.Duration) error {
	if len(nemeses) == 0 {
		<-ctx.Done()
		return nil
	}
	around := func(mean time.Duration) time.Duration {
		return mean/2 + time.Duration(rng.Int63n(int64(mean)+1))
	}
	for {
		sleep(ctx, around(every))
		if ctx.Err() != nil {
			return nil
		}
		nemesis := nemeses[rng.Intn(len(nemeses))]
		length := around(length)
		if chooser, ok := nemesis.(lengthChooser); ok {
			length = chooser.Length(length)
		}
		detail, err := nemesis.Inject()
		history.AddFault(nemesis.Name(), "inject", detail, err)
		if err != nil {
			return fmt.Errorf("nemesis %s: inject: %w", nemesis.Name(), err)
		}
		sleep(ctx, length)
		err = nemesis.Heal()
		history.AddFault(nemesis.Name(), "heal", detail, err)
		if err != nil {
			return fmt.Errorf("nemesis %s: heal: %w", nemesis.Name(), err)
		}
	}
}

// report checks the operations, prints the verdict and returns the exit
// status. For a violation it writes Porcupine's view of the history.
func report(ops []Op, options checkOptions, visualization string) int {
	started := time.Now()
	verdict := checkHistory(ops, options)
	elapsed := time.Since(started).Round(time.Millisecond)
	switch verdict.Result {
	case porcupine.Ok:
		fmt.Printf("PASS: the history of every key is linearizable (checked in %v)\n", elapsed)
		return exitOK
	case porcupine.Illegal:
		for _, problem := range verdict.Problems {
			fmt.Fprintln(os.Stderr, "FAIL:", problem)
		}
		if len(verdict.IllegalKeys) == 0 {
			return exitViolation
		}
		fmt.Fprintf(os.Stderr, "FAIL: the history is not linearizable for %v (checked in %v)\n", verdict.IllegalKeys, elapsed)
		for _, found := range verdict.Stuck {
			fmt.Fprintln(os.Stderr, "FAIL:", found)
		}
		if err := verdict.writeVisualization(visualization); err != nil {
			fmt.Fprintln(os.Stderr, "note:", err)
		} else {
			fmt.Fprintln(os.Stderr, "view of the violation:", visualization)
		}
		explain(ops, options, verdict)
		return exitViolation
	default:
		fmt.Fprintf(os.Stderr, "error: the checker did not finish within %v; the result is unknown\n", options.timeout)
		return exitError
	}
}

// explain says more about a history that is not linearizable where a second
// check under a weaker rule can: whether commands on several keys that were
// refused and applied in part account for it, and whether keys with a time to
// live that went away at another time than expected do.
func explain(ops []Op, options checkOptions, verdict Verdict) {
	weaker := func(change func(*checkOptions)) bool {
		changed := options
		change(&changed)
		again := checkHistory(ops, changed)
		return again.Result == porcupine.Ok
	}
	refused, volatile := false, false
	for _, op := range ops {
		refused = refused || (op.Outcome == outcomeFail && (op.Kind == opMSet || op.Kind == opMDel))
		volatile = volatile || op.Kind == opSetPX
	}
	if refused && weaker(func(o *checkOptions) { o.refusedMayApply = true }) {
		fmt.Fprintln(os.Stderr, "the history is linearizable if the commands on several keys that were refused with an error are taken to have been applied to some of their keys")
	}
	if volatile && weaker(func(o *checkOptions) { o.clockBound = 1000 * time.Hour }) {
		fmt.Fprintf(os.Stderr, "the history is linearizable if a key with a time to live may go away at any time: a key went away, or stayed, more than %v from the end of its time to live\n", options.clockBound)
	}
}
