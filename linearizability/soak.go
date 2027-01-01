package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// The long run: one cluster kept alive for hours under a moderate load,
// with faults now and then, checked the whole time and at the end.
//
//	go run . -soak -bin path/to/shardcoredb -nodes 3 -duration 6h [-- server options]
//
// What it does, and what makes it fail:
//
//   - Writers with keys of their own (soak_load.go, soak_model.go) write,
//     read, count and remove, on a set of keys that grows and shrinks. A read
//     that does not give what the last acknowledged write left is a failure,
//     at once.
//   - Beside them, short windows of the linearizability test run one after
//     the other, each checked and dropped.
//   - Now and then a fault (soak_faults.go): a node is killed and started
//     again, stopped and continued, kept away until the others have cut
//     their logs, or replaced under a new number; half of the kills and
//     stops hit the leader. After each the cluster must serve again in time.
//   - Every few minutes the load stands still: every key is read, the number
//     of keys is compared with the server's, and every node must have
//     executed the same log entries and hold the same number of keys in
//     every shard. Then another node is made the leader and every key is
//     read from it too; at the end, from every node in turn.
//   - Every 30 seconds a sample of every node goes to samples.tsv (memory,
//     open files, threads, the files of the logs and snapshots) and one of
//     the load to load.tsv (throughput and latency). At the end each series
//     is judged by its trend after a warm-up (soak_sample.go). A load that
//     became slower is not a failure by itself, as the machine may have
//     become slower: the cluster is then compared with a new one
//     (soak_fresh.go).
//   - Every line a server writes to its log must be one that is expected.
//
// A machine that is stopped as a whole stops the test program with the
// servers. Every such stall is noted, and no time limit counts the time of
// a stall: the limits and the length of the run are in time the test
// program ran.
type soakOptions struct {
	// The number of writers, each with one connection.
	writers int
	// The part of what the cluster can do that the load asks for, and the
	// commands per second of all writers together if that is given instead.
	share     float64
	rate      float64
	calibrate time.Duration
	// The most keys in use at a time, over all writers, and the time in
	// which their number rises from a quarter of that to all and falls back.
	keys   int
	period time.Duration
	// One value in `largeEvery` is large: 1024 to `largeBytes` bytes.
	largeEvery, largeBytes int
	// How far the end of a time to live may be from where the test expects it.
	bound time.Duration
	// The mean time between two faults; 0 for none.
	faultEvery time.Duration
	// The time between two pauses of the load with a check of everything.
	verifyEvery time.Duration
	sampleEvery time.Duration
	// The part of the run at its start that the verdicts on the trends
	// leave out.
	warmup time.Duration
	// The length of one window of the linearizability test, and how long
	// its check may take; no windows with 0.
	window, windowCheck time.Duration
	// How long a node is kept away at most while the others cut their logs.
	snapshotWait time.Duration
	// Compare with a new cluster at the end even if nothing became slower.
	compare bool
	// How long a key with a write without a reply is left alone.
	grace time.Duration
	// What stands in for the look at a node's process and files, and for
	// stopping the leader until another node leads, in the tests of the
	// checker.
	inspect  func(id int) (soakSample, bool)
	handOver func(leader int) int
}

// defaults fills in what was not given.
func (so *soakOptions) defaults(duration time.Duration) {
	set := func(value *time.Duration, to time.Duration) {
		if *value == 0 {
			*value = to
		}
	}
	if so.writers == 0 {
		so.writers = 8
	}
	if so.share == 0 {
		so.share = 0.25
	}
	if so.keys == 0 {
		so.keys = 16000
	}
	if so.largeBytes == 0 {
		so.largeBytes = 16384
	}
	set(&so.calibrate, 15*time.Second)
	// A short run still sees the keys rise and fall a dozen times, so that
	// the thirds that the verdicts compare each hold several periods.
	set(&so.period, min(max(duration/12, time.Minute), 5*time.Minute))
	set(&so.bound, 500*time.Millisecond)
	set(&so.verifyEvery, 5*time.Minute)
	set(&so.sampleEvery, 30*time.Second)
	set(&so.warmup, min(max(duration/6, 5*time.Minute), 30*time.Minute))
	set(&so.windowCheck, time.Minute)
	set(&so.snapshotWait, 4*time.Minute)
	set(&so.grace, 12*time.Second)
}

// soak is one long run.
type soak struct {
	o  options
	so soakOptions
	// The members of the moment as the clients see them, and the cluster
	// they are nodes of; no cluster in the tests of the checker.
	nodes func() []endpoint
	c     *cluster
	rng   *rand.Rand

	started soakMark
	stalls  *soakStalls
	gate    *soakGate
	load    soakLoad
	gaps    soakGaps
	disk    soakDisk
	writers []*soakWriter
	// Commands per second of all writers; 0 for as many as there are.
	rate atomic.Int64
	// The time since which no fault is under way, in nanoseconds; 0 while
	// one is.
	quiet atomic.Int64
	// How often the wall clock was seen to jump.
	steps atomic.Int64
	// When the test program last went on after a stall, in nanoseconds.
	resumed atomic.Int64
	// A fault, a stall or a check touched the interval of the load that is
	// being measured.
	dirty atomic.Bool
	// The new cluster this one is being compared with, and what came of it;
	// the samples stop when it begins.
	beside    atomic.Pointer[soak]
	comparing atomic.Bool
	compared  *soakComparison
	// The cluster lost or made up data, or did not come back: the run ends.
	violated atomic.Bool
	// The probe has written its key.
	probed atomic.Bool
	// The keys of the windows that may still be there, and what became of
	// the windows.
	windowKeys              atomic.Int64
	windowsRun, windowsOpen atomic.Int64

	mu       sync.Mutex
	failures []string
	events   *os.File
	stop     context.CancelFunc
	// What the checks, the faults and the samples add up to.
	checks                int
	leftovers             []soakLeftover
	faults                []soakFault
	samples               []soakSample
	intervals             []soakInterval
	logs                  map[int]*soakLog
	cutLines, loggedLines int
	// How often a leader gave up because it did not hear from a majority.
	steppedDown          int
	sampleFile, loadFile *os.File
}

func newSoak(o options, so soakOptions, nodes func() []endpoint, c *cluster) (*soak, error) {
	so.defaults(o.duration)
	s := &soak{o: o, so: so, nodes: nodes, c: c, rng: rand.New(rand.NewSource(o.seed ^ 0x736f616b)), gate: newSoakGate(), stalls: &soakStalls{}, logs: map[int]*soakLog{}}
	s.stop = func() {}
	var err error
	if s.events, err = os.Create(filepath.Join(o.out, "events.log")); err != nil {
		return nil, err
	}
	if s.sampleFile, err = os.Create(filepath.Join(o.out, "samples.tsv")); err != nil {
		return nil, err
	}
	if s.loadFile, err = os.Create(filepath.Join(o.out, "load.tsv")); err != nil {
		return nil, err
	}
	fmt.Fprintln(s.sampleFile, soakSampleHeader)
	fmt.Fprintln(s.loadFile, soakIntervalHeader)
	s.started = s.mark()
	s.quiet.Store(time.Now().UnixNano())
	for id := 1; id <= so.writers; id++ {
		s.writers = append(s.writers, newSoakWriter(s, id))
	}
	return s, nil
}

func (s *soak) close() {
	s.events.Close()
	s.sampleFile.Close()
	s.loadFile.Close()
}

// soakMark is a moment, with how long the test program had stood still in
// all by then.
type soakMark struct {
	t       time.Time
	stalled time.Duration
}

func (s *soak) mark() soakMark {
	return soakMark{time.Now(), s.stalls.total()}
}

// since is the time the test program ran since the mark.
func (s *soak) since(m soakMark) time.Duration {
	return time.Since(m.t) - (s.stalls.total() - m.stalled)
}

// elapsed is the time the test program ran since the start of the run.
func (s *soak) elapsed() time.Duration { return s.since(s.started) }

// expired reports whether more than `limit` has passed since the mark, in
// time the test program ran. A stall is noted a moment after it ends, so a
// limit that seems to have passed is looked at once more.
func (s *soak) expired(m soakMark, limit time.Duration) bool {
	if s.since(m) <= limit {
		return false
	}
	time.Sleep(3 * stallStep)
	return s.since(m) > limit
}

// soakStalls is the time the test program stood still.
type soakStalls struct {
	mu    sync.Mutex
	sum   time.Duration
	count int
}

func (l *soakStalls) total() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sum
}

// stalled notes one stall.
func (s *soak) stalled(away time.Duration) {
	s.stalls.mu.Lock()
	s.stalls.sum += away
	s.stalls.count++
	s.stalls.mu.Unlock()
	stoodStill.Add(int64(away))
	for _, of := range []*soak{s, s.beside.Load()} {
		if of != nil {
			of.resumed.Store(time.Now().UnixNano())
			of.dirty.Store(true)
		}
	}
	s.event("stall: the test program stood still for %v; no limit counts that time", away.Round(time.Millisecond))
}

// The smallest jump of the wall clock that is noted.
const clockStep = 250 * time.Millisecond

// stepOf is how far the wall clock went ahead of, or fell behind, the time
// that passed between two readings of both clocks.
func stepOf(before, after time.Time) time.Duration {
	return after.Round(0).Sub(before.Round(0)) - after.Sub(before)
}

// watchClock notes every jump of the wall clock until the context ends. The
// clock of a machine that slept jumps ahead when it wakes, while neither the
// test program nor the servers were running, and keys run out with it.
func (s *soak) watchClock(ctx context.Context) {
	last := time.Now()
	for ctx.Err() == nil {
		sleep(ctx, stallStep)
		now := time.Now()
		if step := stepOf(last, now); step >= clockStep || step <= -clockStep {
			s.stepped(step)
		}
		last = now
	}
}

func (s *soak) stepped(step time.Duration) {
	s.steps.Add(1)
	s.dirty.Store(true)
	s.event("clock: the wall clock jumped by %v, as after a sleep of the machine; keys run out by it", step.Round(time.Millisecond))
}

// event writes a line about the run to events.log and to the output.
func (s *soak) event(format string, args ...any) {
	line := fmt.Sprintf("%8.1fs  ", s.elapsed().Seconds()) + fmt.Sprintf(format, args...)
	s.mu.Lock()
	fmt.Fprintln(s.events, line)
	s.mu.Unlock()
	fmt.Println(line)
}

// finding notes something that makes the run fail, and says so at once.
// The run goes on.
func (s *soak) finding(format string, args ...any) {
	text := fmt.Sprintf(format, args...)
	s.mu.Lock()
	s.failures = append(s.failures, text)
	count := len(s.failures)
	fmt.Fprintf(s.events, "%8.1fs  FAIL: %s\n", s.elapsed().Seconds(), text)
	s.mu.Unlock()
	if count <= 40 {
		fmt.Fprintf(os.Stderr, "FAIL (%.1fs): %s\n", s.elapsed().Seconds(), text)
	}
}

// violation notes that the cluster lost or made up data, or did not come
// back, and ends the run, so that the servers stay as they are for a look.
func (s *soak) violation(format string, args ...any) {
	s.finding(format, args...)
	s.violated.Store(true)
	s.mu.Lock()
	stop := s.stop
	s.mu.Unlock()
	stop()
}

func (s *soak) failed() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.failures...)
}

// settled reports whether a write without a reply, sent at `since`, has
// been decided: it is old enough, and neither a fault nor a stall, which
// stops the servers as well, has been under way for a while.
func (s *soak) settled(since time.Time) bool {
	quiet, awake, now := s.quiet.Load(), lastAwake.Load(), time.Now()
	if quiet == 0 || (awake != 0 && s.c != nil && now.Sub(time.Unix(0, awake)) > time.Second) {
		// A fault is under way, or a stall has just ended and is not
		// noted yet.
		return false
	}
	return now.Sub(since) >= s.so.grace && now.Sub(time.Unix(0, quiet)) >= s.so.grace/2 && now.Sub(time.Unix(0, s.resumed.Load())) >= s.so.grace
}

// target is the number of keys every writer is to have in use now: it rises
// from a quarter of the most to all of it and falls back, once per period.
func (s *soak) target() int {
	most := max(s.so.keys/s.so.writers, 4)
	least := most / 4
	phase := math.Mod(s.elapsed().Seconds(), s.so.period.Seconds()) / s.so.period.Seconds()
	return least + int(float64(most-least)*(1-math.Abs(2*phase-1)))
}

// soakGate makes the load stand still: every client of the long run passes
// it between two commands, and waits there while it is closed.
type soakGate struct {
	mu      sync.Mutex
	cond    *sync.Cond
	closed  bool
	clients int
	waiting int
}

func newSoakGate() *soakGate {
	g := &soakGate{}
	g.cond = sync.NewCond(&g.mu)
	return g
}

func (g *soakGate) enter() {
	g.mu.Lock()
	g.clients++
	g.mu.Unlock()
}

func (g *soakGate) leave() {
	g.mu.Lock()
	g.clients--
	g.cond.Broadcast()
	g.mu.Unlock()
}

func (g *soakGate) held() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

// pass waits while the gate is closed, or until the context ends.
func (g *soakGate) pass(ctx context.Context) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.closed {
		return
	}
	g.waiting++
	g.cond.Broadcast()
	for g.closed && ctx.Err() == nil {
		g.cond.Wait()
	}
	g.waiting--
}

// shut closes the gate and returns when every client waits at it.
func (g *soakGate) shut() {
	g.mu.Lock()
	g.closed = true
	for g.waiting < g.clients {
		g.cond.Wait()
	}
	g.mu.Unlock()
}

func (g *soakGate) open() {
	g.mu.Lock()
	g.closed = false
	g.cond.Broadcast()
	g.mu.Unlock()
}

// startAll starts the clients and returns what waits for their end.
func (s *soak) startAll(ctx context.Context) *sync.WaitGroup {
	clients := &sync.WaitGroup{}
	s.start(ctx, clients)
	return clients
}

// start starts the clients of the long run; they end with the context.
func (s *soak) start(ctx context.Context, clients *sync.WaitGroup) {
	run := func(client func(context.Context)) {
		s.gate.enter()
		clients.Add(1)
		go func() {
			defer clients.Done()
			defer s.gate.leave()
			client(ctx)
		}()
	}
	for _, w := range s.writers {
		run(w.run)
	}
	run(s.probe)
	go s.watchClock(ctx)
	go s.probeDisk(ctx)
	if s.so.window > 0 {
		run(s.windows)
	}
	// A context that ends wakes the clients that wait at the gate.
	go func() {
		<-ctx.Done()
		s.gate.mu.Lock()
		s.gate.cond.Broadcast()
		s.gate.mu.Unlock()
	}()
}

// serving waits until the cluster serves clients: every member answers and
// says that it is ready, and one of them serves every shard and answers a
// read. It returns what was still missing when the time ran out.
func (s *soak) serving(limit time.Duration) error {
	begin := s.mark()
	last := ""
	for ; ; time.Sleep(50 * time.Millisecond) {
		if s.expired(begin, limit) {
			return fmt.Errorf("%w: the cluster did not serve within %v: %s", errNoProgress, limit, last)
		}
		var leader *endpoint
		last = ""
		for _, node := range s.nodes() {
			info, err := askInfo(node.addr, time.Second)
			switch {
			case err != nil:
				last = fmt.Sprintf("node %d does not answer INFO: %v", node.id, err)
			case info.saysReady && !info.ready:
				last = fmt.Sprintf("node %d is not ready", node.id)
			case info.servesAll():
				leader = &node
			}
			if last != "" {
				break
			}
		}
		if last != "" {
			continue
		}
		if leader == nil {
			last = "every node is ready and none serves every shard"
			continue
		}
		c, err := dial(leader.addr, time.Second)
		if err != nil {
			last = err.Error()
			continue
		}
		reply, err := c.do(time.Second, "GET", "soak:probe")
		c.close()
		if err == nil && !strings.HasPrefix(reply, "-") {
			return nil
		}
		last = fmt.Sprintf("node %d answered a read with %s %v", leader.id, reply, err)
	}
}

// limited returns a context that ends when `limit` has passed in time the
// test program ran.
func (s *soak) limited(ctx context.Context, limit time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	begin := s.mark()
	go func() {
		for ctx.Err() == nil {
			if s.expired(begin, limit) {
				cancel()
			}
			sleep(ctx, 100*time.Millisecond)
		}
	}()
	return ctx, cancel
}

// verify makes the load stand still and checks everything the cluster
// holds: every key of every writer is read, the number of keys the server
// counts must fit, and all nodes must hold the same in every shard. With
// `final` it first waits until every write without a reply is decided.
// It reports whether the check could be done.
func (s *soak) verify(final bool) bool {
	s.dirty.Store(true)
	begin := s.mark()
	s.gate.shut()
	defer s.gate.open()
	defer s.dirty.Store(true)
	if err := s.serving(s.o.recovery); err != nil {
		s.violation("before a check of the keys: %v", err)
		return false
	}
	if final {
		// From here on nothing is written, so every write without a reply
		// is decided after the time such a write is left alone.
		wait := s.mark()
		for !s.expired(wait, s.so.grace) {
			time.Sleep(100 * time.Millisecond)
		}
	}
	keys, low, high, ok := s.audit(final)
	if !ok {
		return false
	}
	s.sweepWindows()
	// The keys the server counts: those of the writers, the one of the
	// probe, and what the windows may have left.
	extra := int(s.windowKeys.Load()) + 1
	count, err := s.dbsize()
	switch {
	case err != nil:
		s.violation("the check of the keys: %v", err)
		return false
	case count < low || count > high+extra:
		s.violation("the server counts %d keys, and what was acknowledged leaves at least %d and at most %d (%d of them of the probe and the windows)", count, low, high+extra, extra)
		return false
	}
	equal, err := s.compare(15 * time.Second)
	if err != nil {
		s.violation("%v", err)
		return false
	}
	// The nodes that do not lead answer no reads, so what they hold is
	// read when they lead: another node is made the leader and every key
	// is read from it, once in a check during the run and until every node
	// has led at the end.
	leaders, ok := s.turn(final)
	if !ok {
		return false
	}
	s.mu.Lock()
	s.checks++
	number := s.checks
	s.mu.Unlock()
	s.event("check %d: the load stood still, %d keys read and as acknowledged, the server counts %d keys (%d to %d expected), %s; every key read from %s as the leader; %v",
		number, keys, count, low, high+extra, equal, leaders, s.since(begin).Round(time.Millisecond))
	return true
}

// audit lets every writer read all its keys from the node that serves.
func (s *soak) audit(settle bool) (keys, low, high int, ok bool) {
	ctx, cancel := s.limited(context.Background(), 4*s.o.recovery)
	defer cancel()
	type result struct {
		keys, low, high int
		read            bool
	}
	results := make([]result, len(s.writers))
	var done sync.WaitGroup
	for i, w := range s.writers {
		done.Add(1)
		go func() {
			defer done.Done()
			low, high, read := w.audit(ctx, settle)
			results[i] = result{len(w.keys), low, high, read}
		}()
	}
	done.Wait()
	ok = true
	for _, r := range results {
		keys, low, high = keys+r.keys, low+r.low, high+r.high
		ok = ok && r.read
	}
	if !ok {
		s.violation("%v: the keys could not be read within %v of the load standing still", errNoProgress, 4*s.o.recovery)
	}
	return keys, low, high, ok && !s.violated.Load()
}

// soakLeftover is the keys of a window of the linearizability test that
// may still be there, or come back: a write without a reply can land after
// its window has removed its keys.
type soakLeftover struct {
	keys  []string
	since time.Time
}

// sweepWindows removes what the windows of the linearizability test may
// have left behind, once their writes without a reply are decided.
func (s *soak) sweepWindows() {
	s.mu.Lock()
	leftovers := s.leftovers
	s.leftovers = nil
	s.mu.Unlock()
	sess := &soakSession{nodes: s.nodes, timeout: s.o.opTimeout}
	defer sess.drop()
	var kept []soakLeftover
	for _, left := range leftovers {
		removed := false
		if s.settled(left.since) {
			for try := 0; try < 20 && !removed; try++ {
				reply, outcome, _, _ := sess.do(context.Background(), append([]string{"DEL"}, left.keys...)...)
				removed = outcome == soakAnswered && strings.HasPrefix(reply, ":")
			}
		}
		if removed {
			s.windowKeys.Add(-int64(len(left.keys)))
		} else {
			kept = append(kept, left)
		}
	}
	s.mu.Lock()
	s.leftovers = append(kept, s.leftovers...)
	s.mu.Unlock()
}

// dbsize asks the node that serves how many keys it holds.
func (s *soak) dbsize() (int, error) {
	sess := &soakSession{nodes: s.nodes, timeout: s.o.opTimeout}
	defer sess.drop()
	last := ""
	for try := 0; try < 100; try++ {
		reply, outcome, _, _ := sess.do(context.Background(), "DBSIZE")
		if outcome == soakAnswered && strings.HasPrefix(reply, ":") {
			return strconv.Atoi(reply[1:])
		}
		last = reply
	}
	return 0, fmt.Errorf("%w: DBSIZE was not answered (last: %s)", errNoProgress, shorten(last))
}

// soakView is what one node holds: how far every shard has executed its
// log, and how many keys every shard holds.
type soakView struct {
	applied []int64
	keys    []int64
}

func (v soakView) String() string {
	parts := make([]string, len(v.applied))
	for i := range v.applied {
		parts[i] = fmt.Sprintf("shard %d: %d keys at log entry %d", i, v.keys[i], v.applied[i])
	}
	return strings.Join(parts, ", ")
}

// shardKeys asks a node how many keys each of its shards holds. A
// connection is served by one of the node's threads, which answers for its
// shard and says which it is, so connections are made until every thread
// has answered.
func shardKeys(addr string, shards int, timeout time.Duration) ([]int64, error) {
	keys := make([]int64, shards)
	seen := 0
	have := make([]bool, shards)
	for try := 0; try < 64*shards && seen < shards; try++ {
		c, err := dial(addr, timeout)
		if err != nil {
			return nil, err
		}
		core, err := c.do(timeout, "DEBUG", "CORE")
		if err == nil && strings.HasPrefix(core, ":") {
			if i, convErr := strconv.Atoi(core[1:]); convErr == nil && i >= 0 && i < shards && !have[i] {
				var count string
				if count, err = c.do(timeout, "DEBUG", "KEYS"); err == nil && strings.HasPrefix(count, ":") {
					keys[i], _ = strconv.ParseInt(count[1:], 10, 64)
					have[i] = true
					seen++
				}
			}
		}
		c.close()
		if err != nil {
			return nil, err
		}
	}
	if seen < shards {
		return nil, fmt.Errorf("only %d of the %d threads answered DEBUG KEYS", seen, shards)
	}
	return keys, nil
}

// view asks a node what it holds. The log positions are asked for before
// and after the keys; a node whose shards moved in between is asked again.
func (s *soak) view(node endpoint) (soakView, error) {
	var view soakView
	before, err := askInfo(node.addr, time.Second)
	if err != nil {
		return view, err
	}
	if view.keys, err = shardKeys(node.addr, len(before.shards), time.Second); err != nil {
		return view, err
	}
	after, err := askInfo(node.addr, time.Second)
	if err != nil {
		return view, err
	}
	for i, shard := range before.shards {
		if i >= len(after.shards) || after.shards[i].applied != shard.applied {
			return view, errors.New("its shards are still executing their logs")
		}
		view.applied = append(view.applied, shard.applied)
	}
	return view, nil
}

// compare holds the nodes against each other while the load stands still:
// every shard must have executed the same log entries on every node, and
// hold the same number of keys. Neither is so at once. A shard with keys
// that run out goes on writing to its log about once a second, and the
// number of keys a node gives includes the keys that have run out and that
// it has not removed yet, which every node does in its own time. So the
// nodes are asked until they are found equal: for `limit` if a node is
// behind in its log, and for as long as a key of the load can take to run
// out and be removed if only the numbers of keys differ.
func (s *soak) compare(limit time.Duration) (string, error) {
	begin := s.mark()
	for round := 1; ; round++ {
		nodes := s.nodes()
		views := make([]soakView, len(nodes))
		errs := make([]error, len(nodes))
		var asked sync.WaitGroup
		for i, node := range nodes {
			asked.Add(1)
			go func() {
				defer asked.Done()
				views[i], errs[i] = s.view(node)
			}()
		}
		asked.Wait()
		problem := ""
		behind := false
		for i, node := range nodes {
			switch {
			case errs[i] != nil:
				problem = fmt.Sprintf("node %d: %v", node.id, errs[i])
				behind = true
			case len(views[i].applied) == 0 || len(views[i].applied) != len(views[0].applied):
				problem = fmt.Sprintf("node %d has %d shards and node %d has %d", node.id, len(views[i].applied), nodes[0].id, len(views[0].applied))
			default:
				for shard := range views[i].applied {
					if views[i].applied[shard] != views[0].applied[shard] {
						behind = true
						problem = fmt.Sprintf("shard %d has executed its log up to entry %d on node %d and up to entry %d on node %d",
							shard, views[i].applied[shard], node.id, views[0].applied[shard], nodes[0].id)
					} else if views[i].keys[shard] != views[0].keys[shard] && !behind {
						problem = fmt.Sprintf("shard %d holds %d keys on node %d and %d keys on node %d, both at log entry %d",
							shard, views[i].keys[shard], node.id, views[0].keys[shard], nodes[0].id, views[i].applied[shard])
					}
				}
			}
			if problem != "" {
				break
			}
		}
		if problem == "" && len(nodes) > 0 {
			text := fmt.Sprintf("%d nodes equal (%s)", len(nodes), views[0])
			if round > 1 {
				text += fmt.Sprintf(" after %v", s.since(begin).Round(time.Millisecond))
			}
			return text, nil
		}
		if (behind && s.expired(begin, limit)) || s.expired(begin, limit+soakLongestLife) {
			return "", fmt.Errorf("the nodes differ %v after the load stood still: %s", s.since(begin).Round(time.Second), problem)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// The longest time to live the writers give a key, and with it the longest
// a key of the load takes to run out.
const soakLongestLife = 20 * time.Second

// runSoak starts the cluster and runs the long run on it.
func runSoak(o options, so soakOptions) int {
	if o.bin == "" || o.nodes < 2 {
		fmt.Fprintln(os.Stderr, "error: -soak needs -bin and a cluster (-nodes 3)")
		return exitError
	}
	if o.seed == 0 {
		o.seed = time.Now().UnixNano()
	}
	if err := os.MkdirAll(o.out, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	servers, err := newCluster(o)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	defer servers.Close()
	s, err := newSoak(o, so, servers.Endpoints, servers)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	defer s.close()
	stalls := watchStallsWith(s.stalled)
	defer stalls.Stop()
	if err := servers.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "error: starting the cluster:", err)
		return exitError
	}
	if err := s.serving(o.recovery); err != nil {
		fmt.Fprintln(os.Stderr, "error: starting the cluster:", err)
		return exitError
	}
	s.event("seed %d: %d nodes of %d threads at %v, %v, server options %v", o.seed, o.nodes, o.nodeThreads, servers.Addrs(), o.duration, o.serverArgs)

	// An interrupt ends the run early; everything is still checked.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	status := s.run(ctx)
	if err := servers.network.Unusable(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return exitError
	}
	return status
}

// run is the run itself, on a cluster that serves: the load, the faults
// and the checks for the length of the run, the last check, and the
// verdicts. It returns the exit status.
func (s *soak) run(ctx context.Context) int {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.mu.Lock()
	s.stop = cancel
	s.mu.Unlock()

	loadCtx, stopLoad := context.WithCancel(context.Background())
	var clients sync.WaitGroup
	s.start(loadCtx, &clients)
	sampler := make(chan struct{})
	go func() {
		defer close(sampler)
		s.sampling(loadCtx)
	}()
	finish := func() {
		stopLoad()
		clients.Wait()
		<-sampler
	}

	// What the cluster can do is measured first, with nothing in its way.
	if s.so.rate > 0 {
		s.rate.Store(int64(s.so.rate))
		s.event("load: %d commands per second from %d writers, as given", s.rate.Load(), s.so.writers)
	} else {
		begin := s.mark()
		before := s.load.answered.Load()
		for !s.expired(begin, s.so.calibrate) && ctx.Err() == nil {
			time.Sleep(100 * time.Millisecond)
		}
		capacity := float64(s.load.answered.Load()-before) / s.since(begin).Seconds()
		s.rate.Store(max(int64(capacity*s.so.share), 20))
		s.event("load: %d writers got %.0f commands per second answered with nothing in their way; the run asks for %d (%.0f%%)",
			s.so.writers, capacity, s.rate.Load(), 100*s.so.share)
	}

	s.direct(ctx)

	// A cluster that seems to have become slower is held against a new one
	// while the load is still there.
	if s.c != nil && ctx.Err() == nil && !s.violated.Load() && (s.so.compare || s.suspect()) {
		s.comparing.Store(true)
		s.event("compare: a new cluster is started, and the two take the load in turns")
		compared := s.compareFresh(ctx)
		s.compared = &compared
		text, _, _, _ := compared.verdict()
		s.event("compare: %s", text)
	}

	// The end: the load stops, every key is read once more, and every node
	// is read as the leader.
	interrupted := ctx.Err() != nil && !s.violated.Load()
	if !s.violated.Load() {
		s.verify(true)
	}
	finish()
	if s.c != nil && !s.violated.Load() {
		if err := checkMembers(s.c, runNow().Add(s.o.recovery)); err != nil {
			s.finding("%v", err)
		}
		if err := s.c.Gone(); err != nil {
			s.finding("%v", err)
		}
	}
	s.scanLogs(true)
	return s.report(interrupted)
}

// turn makes another node the leader, with the load standing still, and
// reads every key from it: a node that leads has to hold what was
// acknowledged, value by value, not only as many keys as the others. With
// `all` this goes on until every node has led; which node takes over is the
// cluster's choice, so that can take a few turns. It returns the nodes that
// were read as the leader, the one that led at first among them, and false
// if something went wrong.
func (s *soak) turn(all bool) (string, bool) {
	leader := findLeader(s.nodes(), time.Second)
	read := map[int]bool{leader: true}
	members := len(s.nodes())
	turns := 1
	if all {
		turns = 6 * members
	}
	for try := 0; try < turns && (!all || len(read) < members) && (s.c != nil || s.so.handOver != nil); try++ {
		next, resume, err := s.handOver(leader)
		if err != nil {
			s.violation("a check of the keys: %v", err)
			return "", false
		}
		_, _, _, ok := s.audit(true)
		if err := resume(); err != nil {
			s.violation("a check of the keys: node %d could not be continued: %v", leader, err)
			return "", false
		}
		if !ok {
			return "", false
		}
		if err := s.serving(s.o.recovery); err != nil {
			s.violation("a check of the keys: after node %d was continued: %v", leader, err)
			return "", false
		}
		read[next] = true
		if leader = findLeader(s.nodes(), time.Second); leader == 0 {
			leader = next
		}
	}
	var ids []string
	for _, node := range s.nodes() {
		if read[node.id] {
			ids = append(ids, strconv.Itoa(node.id))
		}
	}
	if all {
		if _, err := s.compare(15 * time.Second); err != nil {
			s.violation("the last check: %v", err)
			return "", false
		}
		if len(ids) < members {
			s.finding("the last check: only the nodes %s of %d came to lead in %d turns, so the keys of the others were not read", strings.Join(ids, ", "), members, turns)
		}
	}
	return "nodes " + strings.Join(ids, ", "), true
}

// handOver stops the node that leads until another node serves every
// shard. It returns that node, and what continues the node that was
// stopped.
func (s *soak) handOver(leader int) (int, func() error, error) {
	if s.so.handOver != nil {
		return s.so.handOver(leader), func() error { return nil }, nil
	}
	node := s.c.node(leader)
	if node == nil {
		return 0, nil, fmt.Errorf("%w: no node leads", errNoProgress)
	}
	if err := node.Pause(); err != nil {
		return 0, nil, fmt.Errorf("node %d could not be stopped: %v", leader, err)
	}
	begin := s.mark()
	for {
		for _, other := range s.nodes() {
			if other.id == leader {
				continue
			}
			if info, err := askInfo(other.addr, 300*time.Millisecond); err == nil && info.servesAll() {
				return other.id, node.Resume, nil
			}
		}
		if s.expired(begin, s.o.recovery) {
			_ = node.Resume()
			return 0, nil, fmt.Errorf("%w: no other node led within %v of node %d being stopped", errNoProgress, s.o.recovery, leader)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
