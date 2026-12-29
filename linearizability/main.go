// A black-box linearizability test of the server.
//
// It starts the server binary, lets concurrent clients run GET, SET, SET NX,
// INCR and DEL on a few keys while a nemesis disturbs the server, records
// when every operation was sent and answered, and checks with Porcupine that
// the history of every key is one that a single register could have produced.
//
//	go run . -bin path/to/shardcoredb [options] [-- server options]
//	go run . -check results/history.jsonl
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
	check        string
	duration     time.Duration
	clients      int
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
	flag.StringVar(&o.check, "check", "", "check the history in this file instead of running a test")
	flag.DurationVar(&o.duration, "duration", 20*time.Second, "how long the clients and the nemesis run")
	flag.IntVar(&o.clients, "clients", 8, "number of concurrent clients")
	flag.IntVar(&o.keys, "keys", 4, "number of keys the clients work on")
	flag.Float64Var(&o.rate, "rate", 500, "operations per second of one client; 0 for no limit")
	flag.StringVar(&o.nemeses, "nemesis", "pause", "comma-separated faults to inject: none, "+nemesisNames())
	flag.DurationVar(&o.faultEvery, "fault-every", 2*time.Second, "mean time between the end of one fault and the start of the next")
	flag.DurationVar(&o.faultFor, "fault-for", time.Second, "mean length of a fault")
	flag.DurationVar(&o.opTimeout, "op-timeout", time.Second, "how long a client waits for a reply")
	flag.DurationVar(&o.recovery, "recovery", 5*time.Second, "how long the server may take to answer after a start or after a fault is healed")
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
	_, ops, _, err := readHistory(o.check)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	return report(ops, o.checkTimeout, filepath.Join(filepath.Dir(o.check), "violation.html"))
}

func run(o options) int {
	if o.bin == "" {
		flag.Usage()
		return exitError
	}
	if o.clients < 1 || o.keys < 1 || o.rate < 0 {
		fmt.Fprintln(os.Stderr, "error: -clients and -keys must be at least 1 and -rate at least 0")
		return exitError
	}
	if o.seed == 0 {
		o.seed = time.Now().UnixNano()
	}
	if err := os.MkdirAll(o.out, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	historyPath := filepath.Join(o.out, "history.jsonl")
	logPath := filepath.Join(o.out, "server.log")

	node, err := newProcessNode(o.bin, o.serverArgs, logPath, o.recovery)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	defer node.Close()
	nemeses, err := parseNemeses(o.nemeses, node)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	if err := node.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "error: starting the server:", err)
		return exitError
	}

	info := RunInfo{Seed: o.seed, Clients: o.clients, Keys: o.keys, Server: o.bin, ServerArgs: o.serverArgs}
	for _, nemesis := range nemeses {
		info.Nemeses = append(info.Nemeses, nemesis.Name())
	}
	// The seed fixes which operations each client issues and which faults
	// are injected for how long. How they interleave depends on timing, so
	// a run cannot be replayed exactly; the history file is the record.
	fmt.Printf("seed %d, %d clients, %d keys, nemesis %v, %v, server at %s\n",
		o.seed, o.clients, o.keys, info.Nemeses, o.duration, node.Addr())

	// An interrupt ends the run early; what was recorded is still checked.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	history := newHistory()
	think := time.Duration(0)
	if o.rate > 0 {
		think = time.Duration(float64(time.Second) / o.rate)
	}
	load := newWorkload(node.Addr(), o.keys, history, o.opTimeout, think)

	clientsCtx, stopClients := context.WithCancel(context.Background())
	var clients sync.WaitGroup
	for i := 0; i < o.clients; i++ {
		clients.Add(1)
		go func(seed int64) {
			defer clients.Done()
			load.runClient(clientsCtx, seed)
		}(o.seed + int64(i) + 1)
	}

	// The faults run for the given time and end healed. The clients go on
	// for a moment after that, and then every key is read once more.
	faultsCtx, stopFaults := context.WithTimeout(ctx, o.duration)
	faultErr := runFaults(faultsCtx, nemeses, history, rand.New(rand.NewSource(o.seed)), o.faultEvery, o.faultFor)
	stopFaults()
	if faultErr == nil {
		if err := ping(node.Addr(), o.recovery); err != nil {
			faultErr = fmt.Errorf("%w: no reply to PING within %v of the last fault being healed: %v", errNoProgress, o.recovery, err)
		}
	}
	if faultErr == nil {
		sleep(ctx, 500*time.Millisecond)
	}
	stopClients()
	clients.Wait()
	if faultErr == nil {
		load.finalReads()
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
	fmt.Printf("%d operations (%d ok, %d refused, %d unknown), %d faults injected, %d failed connection attempts\n",
		len(ops), counts[outcomeOK], counts[outcomeFail], counts[outcomeUnknown], len(faults)/2, load.dialFailures.Load())
	fmt.Println("history:", historyPath)

	if faultErr != nil {
		if errors.Is(faultErr, errNoProgress) {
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
	return report(ops, o.checkTimeout, filepath.Join(o.out, "violation.html"))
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
		err := nemesis.Inject()
		history.AddFault(nemesis.Name(), "inject", err)
		if err != nil {
			return fmt.Errorf("nemesis %s: inject: %w", nemesis.Name(), err)
		}
		sleep(ctx, around(length))
		err = nemesis.Heal()
		history.AddFault(nemesis.Name(), "heal", err)
		if err != nil {
			return fmt.Errorf("nemesis %s: heal: %w", nemesis.Name(), err)
		}
	}
}

// report checks the operations, prints the verdict and returns the exit
// status. For a violation it writes Porcupine's view of the history.
func report(ops []Op, timeout time.Duration, visualization string) int {
	started := time.Now()
	verdict := checkHistory(ops, timeout)
	elapsed := time.Since(started).Round(time.Millisecond)
	switch verdict.Result {
	case porcupine.Ok:
		fmt.Printf("PASS: the history of every key is linearizable (checked in %v)\n", elapsed)
		return exitOK
	case porcupine.Illegal:
		fmt.Fprintf(os.Stderr, "FAIL: the history is not linearizable for %v (checked in %v)\n", verdict.IllegalKeys, elapsed)
		if err := verdict.writeVisualization(visualization); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
		} else {
			fmt.Fprintln(os.Stderr, "view of the violation:", visualization)
		}
		return exitViolation
	default:
		fmt.Fprintf(os.Stderr, "error: the checker did not finish within %v; the result is unknown\n", timeout)
		return exitError
	}
}
