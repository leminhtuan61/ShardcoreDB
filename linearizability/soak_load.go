package main

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
)

// How a command of the long run ended.
const (
	// Answered; the reply says what became of it.
	soakAnswered = iota
	// Not executed: no connection, or a node that does not serve.
	soakRefused
	// No reply: executed, not executed, or executed a moment from now.
	soakOpen
)

// soakSession is one client of the long run: it follows the node that
// serves, with one connection at a time, and sends a command once.
type soakSession struct {
	nodes   func() []endpoint
	timeout time.Duration
	at      endpoint
	c       *conn
	// Refusals in a row, which lengthen the wait before the next command.
	refused int
}

func (s *soakSession) drop() {
	if s.c != nil {
		s.c.close()
		s.c = nil
	}
}

// move takes the session to the node that the nodes name as the leader, or
// to the node after its own.
func (s *soakSession) move() {
	s.drop()
	nodes := s.nodes()
	if len(nodes) == 0 {
		return
	}
	if leader := findLeader(nodes, 300*time.Millisecond); leader != 0 && leader != s.at.id {
		for _, node := range nodes {
			if node.id == leader {
				s.at = node
				return
			}
		}
	}
	for _, node := range nodes {
		if node.id > s.at.id {
			s.at = node
			return
		}
	}
	s.at = nodes[0]
}

// do sends one command and says how it ended, and when it was sent and
// answered. After a refusal it has waited a little.
func (s *soakSession) do(ctx context.Context, args ...string) (reply string, outcome int, call, ret time.Time) {
	refuse := func() (string, int, time.Time, time.Time) {
		s.refused = min(s.refused+1, 25)
		sleep(ctx, time.Duration(s.refused)*20*time.Millisecond)
		return reply, soakRefused, call, time.Now()
	}
	call = time.Now()
	member := false
	for _, node := range s.nodes() {
		member = member || node.id == s.at.id
	}
	if !member {
		s.move()
	}
	if s.c == nil {
		c, err := dial(s.at.addr, s.timeout)
		if err != nil {
			s.move()
			return refuse()
		}
		s.c = c
	}
	// On the wall clock, by which the servers let keys run out: a machine
	// that slept has a clock that went on while the test program did not.
	call = time.Now().Round(0)
	reply, err := s.c.do(s.timeout, args...)
	ret = time.Now().Round(0)
	switch {
	case err != nil:
		s.move()
		return err.Error(), soakOpen, call, ret
	case strings.HasPrefix(reply, "-READONLY"):
		s.move()
		return refuse()
	case strings.HasPrefix(reply, "-TRYAGAIN") && !multiKeyWrite(args):
		return refuse()
	}
	s.refused = 0
	return reply, soakAnswered, call, ret
}

// multiKeyWrite reports whether the command writes keys of several shards,
// each of which takes or refuses its part on its own: a refusal of such a
// command says nothing about the keys of the other shards.
func multiKeyWrite(args []string) bool {
	switch strings.ToUpper(args[0]) {
	case "MSET":
		return len(args) > 3
	case "DEL":
		return len(args) > 2
	}
	return false
}

// soakWriter owns a set of keys that no other client writes or reads. The
// slots 0 to top-1 are in use; their number follows the target of the run,
// which rises and falls.
type soakWriter struct {
	s    *soak
	id   int
	rng  *rand.Rand
	sess *soakSession
	keys map[int]*soakKey
	top  int
	// The keys with a write without a reply, the oldest first.
	limbo []*soakKey
}

func newSoakWriter(s *soak, id int) *soakWriter {
	return &soakWriter{
		s: s, id: id, rng: rand.New(rand.NewSource(s.o.seed + int64(id)*7919)),
		sess: &soakSession{nodes: s.nodes, timeout: s.o.opTimeout},
		keys: map[int]*soakKey{},
	}
}

// key returns the key of a slot. Of eight slots one is a counter, one a
// value with a time to live and six are plain values.
func (w *soakWriter) key(slot int) *soakKey {
	if k := w.keys[slot]; k != nil {
		return k
	}
	kind := byte(soakString)
	switch slot % 8 {
	case 3:
		kind = soakCounter
	case 5:
		kind = soakVolatile
	}
	k := &soakKey{name: fmt.Sprintf("w%d:%c%d", w.id, kind, slot), kind: kind}
	w.keys[slot] = k
	return k
}

func (w *soakWriter) run(ctx context.Context) {
	defer w.sess.drop()
	next := time.Now()
	for ctx.Err() == nil {
		w.s.gate.pass(ctx)
		if rate := w.s.rate.Load(); rate > 0 {
			// The gaps vary between half and one and a half times their
			// mean, so that the writers do not move in step.
			gap := float64(time.Second) * float64(w.s.so.writers) / float64(rate)
			next = next.Add(time.Duration(gap * (0.5 + w.rng.Float64())))
			if wait := time.Until(next); wait > 0 {
				sleep(ctx, wait)
			} else if wait < -time.Second {
				next = time.Now()
			}
		}
		if ctx.Err() == nil {
			w.step(ctx)
		}
	}
}

// step does one thing: it reads a key whose last write got no reply, lets
// the set of keys grow or shrink towards the target, or runs one command on
// a key that is in use.
func (w *soakWriter) step(ctx context.Context) {
	if len(w.limbo) > 0 && w.s.settled(w.limbo[0].since) {
		k := w.limbo[0]
		w.read(ctx, k, true)
		if len(k.open) == 0 {
			w.limbo = w.limbo[1:]
		}
		return
	}
	target := w.s.target()
	if w.top < target && w.rng.Intn(2) == 0 {
		w.top++
		w.change(ctx, w.key(w.top-1), true)
		return
	}
	// The slots at the top whose keys are gone are not in use.
	for w.top > target && len(w.key(w.top-1).open) == 0 && !w.key(w.top-1).cur.present {
		w.top--
	}
	if w.top > target && w.rng.Intn(2) == 0 {
		if k := w.key(w.top - 1); len(k.open) > 0 {
			w.read(ctx, k, false)
		} else {
			w.del(ctx, k)
		}
		return
	}
	if w.top == 0 {
		return
	}
	k := w.key(w.rng.Intn(w.top))
	if len(k.open) > 0 {
		w.read(ctx, k, false)
		return
	}
	w.change(ctx, k, false)
}

// change runs one command on a key, picked by the kind of the key; with
// `create` it is one that writes.
func (w *soakWriter) change(ctx context.Context, k *soakKey, create bool) {
	n := w.rng.Intn(100)
	if create {
		n = 0
	}
	switch k.kind {
	case soakCounter:
		switch {
		case n < 55:
			w.count(ctx, k)
		case n < 92:
			w.read(ctx, k, false)
		default:
			w.del(ctx, k)
		}
	case soakVolatile:
		if n < 50 {
			ttl := time.Second + time.Duration(w.rng.Int63n(int64(soakLongestLife-time.Second)))/time.Millisecond*time.Millisecond
			next := soakValue{present: true, seq: k.writes + 1, size: w.size(), ttl: ttl}
			w.write(ctx, k, next, "+OK", "SET", k.name, soakText(k.name, next.seq, next.size), "PX", strconv.FormatInt(ttl.Milliseconds(), 10))
		} else {
			w.read(ctx, k, false)
		}
	default:
		next := soakValue{present: true, seq: k.writes + 1, size: w.size()}
		text := soakText(k.name, next.seq, next.size)
		switch {
		case n < 32:
			w.write(ctx, k, next, "+OK", "SET", k.name, text)
		case n < 38:
			// Written only if the key is missing.
			if k.cur.present {
				w.write(ctx, k, k.cur, replyNil, "SET", k.name, text, "NX")
			} else {
				w.write(ctx, k, next, "+OK", "SET", k.name, text, "NX")
			}
		case n < 44:
			// Written only if the key is there.
			if k.cur.present {
				w.write(ctx, k, next, "+OK", "SET", k.name, text, "XX")
			} else {
				w.write(ctx, k, k.cur, replyNil, "SET", k.name, text, "XX")
			}
		case n < 78:
			w.read(ctx, k, false)
		case n < 84:
			w.del(ctx, k)
		case n < 92:
			w.writeMany(ctx)
		default:
			w.readMany(ctx)
		}
	}
}

// size picks the length of a value: most are small, and one in
// `largeEvery` is large.
func (w *soakWriter) size() int {
	if w.s.so.largeEvery > 0 && w.rng.Intn(w.s.so.largeEvery) == 0 {
		return 1024 + w.rng.Intn(max(w.s.so.largeBytes-1024, 1))
	}
	return 12 + w.rng.Intn(240)
}

// send runs a command and counts it.
func (w *soakWriter) send(ctx context.Context, args ...string) (string, int, time.Time, time.Time) {
	reply, outcome, call, ret := w.sess.do(ctx, args...)
	w.s.load.count(outcome, max(ret.Sub(call), 0), strings.HasPrefix(reply, "-OOM"))
	if outcome == soakOpen && connectionClosed(reply) {
		w.s.load.closed.Add(1)
	}
	return reply, outcome, call, ret
}

// write sends a command that changes one key, and brings what the writer
// knows of the key up to date: `next` is what the key holds after the
// command, and `want` the reply that a server that holds what the writer
// knows gives; "" for a reply that says how many keys were removed, where
// the writer cannot know it.
func (w *soakWriter) write(ctx context.Context, k *soakKey, next soakValue, want string, args ...string) {
	reply, outcome, call, ret := w.send(ctx, args...)
	switch {
	case outcome == soakRefused:
	case outcome == soakOpen:
		k.writes++
		w.leaveOpen(k, next, call)
	case strings.HasPrefix(reply, "-OOM") && args[0] != "DEL":
		// The shard is full, and the write never reached its log.
	case reply == want || (want == "" && (reply == ":0" || reply == ":1")):
		k.writes++
		w.take(k, next, call, ret)
	default:
		w.s.violation("writer %d: %s of the key %s was answered %s, and a server that holds what was acknowledged answers %s (%s)",
			w.id, args[0], k.name, shorten(reply), want, k.expected([]soakValue{k.cur}))
	}
}

// take notes that the key holds the value after an acknowledged write.
func (w *soakWriter) take(k *soakKey, next soakValue, call, ret time.Time) {
	if !next.present {
		k.gone()
		return
	}
	if next.ttl > 0 {
		next.sent, next.acked = call, ret
	}
	k.cur = next
}

// leaveOpen notes that a write of the key got no reply.
func (w *soakWriter) leaveOpen(k *soakKey, next soakValue, call time.Time) {
	if next.ttl > 0 {
		next.sent = call
	}
	if len(k.open) == 0 {
		w.limbo = append(w.limbo, k)
	}
	k.open = append(k.open, next)
	k.since = time.Now()
	w.s.load.opened.Add(1)
}

func (w *soakWriter) del(ctx context.Context, k *soakKey) {
	want := ":0"
	if k.cur.present {
		want = ":1"
	}
	if k.cur.ttl > 0 {
		want = ""
	}
	w.write(ctx, k, soakValue{}, want, "DEL", k.name)
}

// count moves a counter up or down.
func (w *soakWriter) count(ctx context.Context, k *soakKey) {
	before := int64(0)
	if k.cur.present {
		before = k.cur.seq
	}
	delta := int64(1)
	args := []string{"INCR", k.name}
	switch w.rng.Intn(4) {
	case 1:
		delta = -1
		args[0] = "DECR"
	case 2:
		delta = int64(1 + w.rng.Intn(1000))
		args = []string{"INCRBY", k.name, strconv.FormatInt(delta, 10)}
	case 3:
		delta = -int64(1 + w.rng.Intn(1000))
		args = []string{"DECRBY", k.name, strconv.FormatInt(-delta, 10)}
	}
	next := soakValue{present: true, seq: before + delta}
	w.write(ctx, k, next, ":"+strconv.FormatInt(next.seq, 10), args...)
}

// read reads one key and holds the reply against what the key may hold.
func (w *soakWriter) read(ctx context.Context, k *soakKey, settle bool) {
	reply, outcome, call, ret := w.send(ctx, "GET", k.name)
	if outcome != soakAnswered {
		return
	}
	if err := k.observe(reply, call, ret, w.s.so.bound, settle); err != nil {
		w.s.violation("writer %d: %v", w.id, err)
	}
}

// some picks up to `count` keys in use, each once; with `plain` only plain
// values with no write open.
func (w *soakWriter) some(count int, plain bool) []*soakKey {
	var keys []*soakKey
	seen := map[int]bool{}
	for tries := 0; tries < 4*count && len(keys) < count; tries++ {
		slot := w.rng.Intn(w.top)
		k := w.key(slot)
		if seen[slot] || (plain && (k.kind != soakString || len(k.open) > 0)) {
			continue
		}
		seen[slot] = true
		keys = append(keys, k)
	}
	return keys
}

// writeMany writes or removes a few keys with one command. The keys are in
// several shards, and each shard does its part on its own.
func (w *soakWriter) writeMany(ctx context.Context) {
	keys := w.some(2+w.rng.Intn(3), true)
	if len(keys) < 2 {
		return
	}
	remove := w.rng.Intn(3) == 0
	args := []string{"MSET"}
	next := make([]soakValue, len(keys))
	present := 0
	for i, k := range keys {
		if k.cur.present {
			present++
		}
		if remove {
			args = append(args, k.name)
			continue
		}
		next[i] = soakValue{present: true, seq: k.writes + 1, size: w.size()}
		args = append(args, k.name, soakText(k.name, next[i].seq, next[i].size))
	}
	want := "+OK"
	if remove {
		args[0] = "DEL"
		want = ":" + strconv.Itoa(present)
	}
	reply, outcome, call, ret := w.send(ctx, args...)
	switch {
	case outcome == soakRefused:
	case outcome == soakAnswered && reply == want:
		for i, k := range keys {
			k.writes++
			w.take(k, next[i], call, ret)
		}
	case outcome == soakOpen || strings.HasPrefix(reply, "-OOM") || strings.HasPrefix(reply, "-TRYAGAIN"):
		// No reply, or a refusal by one of the shards: every key may have
		// been written or not.
		for i, k := range keys {
			k.writes++
			w.leaveOpen(k, next[i], call)
		}
	default:
		w.s.violation("writer %d: %s of %d keys from %s was answered %s, and a server that holds what was acknowledged answers %s",
			w.id, args[0], len(keys), keys[0].name, shorten(reply), want)
	}
}

// readMany reads a few keys with one command.
func (w *soakWriter) readMany(ctx context.Context) {
	w.readAll(ctx, w.some(2+w.rng.Intn(5), false), false)
}

// readAll reads the keys with one MGET and holds every value against what
// its key may hold. It reports whether the command was answered.
func (w *soakWriter) readAll(ctx context.Context, keys []*soakKey, settle bool) bool {
	if len(keys) == 0 {
		return true
	}
	args := []string{"MGET"}
	for _, k := range keys {
		args = append(args, k.name)
	}
	reply, outcome, call, ret := w.send(ctx, args...)
	if outcome != soakAnswered {
		return false
	}
	// The values hold no blanks, so the reply splits at them.
	values := strings.Split(strings.TrimPrefix(reply, "*"), " ")
	if !strings.HasPrefix(reply, "*") || len(values) != len(keys) {
		w.s.violation("writer %d: MGET of %d keys from %s was answered %s", w.id, len(keys), keys[0].name, shorten(reply))
		return true
	}
	for i, k := range keys {
		if err := k.observe(values[i], call, ret, w.s.so.bound, settle); err != nil {
			w.s.violation("writer %d: %v", w.id, err)
		}
	}
	return true
}

// audit reads every key the writer ever used, while the load stands still,
// and returns how many keys the server may count for them. It reports false
// if the keys could not be read in time. With `settle`, a key with a write
// without a reply is taken to hold what is read.
func (w *soakWriter) audit(ctx context.Context, settle bool) (low, high int, read bool) {
	slots := make([]int, 0, len(w.keys))
	for slot := range w.keys {
		slots = append(slots, slot)
	}
	sort.Ints(slots)
	for len(slots) > 0 {
		batch := slots[:min(len(slots), 200)]
		keys := make([]*soakKey, len(batch))
		for i, slot := range batch {
			keys[i] = w.keys[slot]
		}
		if ctx.Err() != nil {
			return 0, 0, false
		}
		if w.readAll(ctx, keys, settle) {
			slots = slots[len(batch):]
		}
	}
	now := time.Now()
	limbo := w.limbo[:0]
	for _, k := range w.keys {
		l, h := k.span(now, w.s.so.bound)
		low, high = low+l, high+h
	}
	for _, k := range w.limbo {
		if len(k.open) > 0 {
			limbo = append(limbo, k)
		}
	}
	w.limbo = limbo
	return low, high, true
}

// probe writes one key again and again, a few times a second, and notes
// every stretch of time in which no write was answered: the time the
// cluster was without a leader that serves, as a client sees it.
func (s *soak) probe(ctx context.Context) {
	sess := &soakSession{nodes: s.nodes, timeout: min(s.o.opTimeout, time.Second)}
	defer sess.drop()
	last := s.mark()
	failing := false
	for n := 1; ctx.Err() == nil; n++ {
		if s.gate.held() {
			// A stretch that the pause of the load cuts is not one of the
			// cluster.
			s.gate.pass(ctx)
			last, failing = s.mark(), false
			continue
		}
		reply, outcome, _, _ := sess.do(ctx, "SET", "soak:probe", strconv.Itoa(n))
		if outcome == soakAnswered && reply == "+OK" {
			s.probed.Store(true)
			if failing {
				gap := soakGap{from: last.t, to: time.Now(), length: s.since(last)}
				s.gaps.add(gap)
				if gap.length >= time.Second {
					s.event("probe: no write was answered for %v", gap.length.Round(time.Millisecond))
				}
			}
			last, failing = s.mark(), false
			sleep(ctx, 50*time.Millisecond)
			continue
		}
		if outcome == soakAnswered && !strings.HasPrefix(reply, "-OOM") {
			s.violation("the probe: SET was answered %s", shorten(reply))
		}
		failing = true
		sleep(ctx, 20*time.Millisecond)
	}
}

// soakGap is a stretch of time in which the probe got no write answered.
// Its length leaves out the time the test program itself stood still.
type soakGap struct {
	from, to time.Time
	length   time.Duration
}

type soakGaps struct {
	mu   sync.Mutex
	list []soakGap
}

func (g *soakGaps) add(gap soakGap) {
	g.mu.Lock()
	g.list = append(g.list, gap)
	g.mu.Unlock()
}

// longest returns the longest stretch that overlaps the time from `from`
// to `to`.
func (g *soakGaps) longest(from, to time.Time) time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	longest := time.Duration(0)
	for _, gap := range g.list {
		if gap.to.After(from) && gap.from.Before(to) {
			longest = max(longest, gap.length)
		}
	}
	return longest
}

// The workloads of the windows, one after the other.
var windowWorkloads = []string{workloadRegister, workloadMultiKey, workloadCounter, workloadExpiry}

// windows runs the linearizability test in short windows beside the load,
// one after the other: a few clients on a few keys of the window's own for
// some seconds, whose history is checked and then dropped. It catches what
// one writer per key cannot: a read that goes back in time, or two clients
// that both got what only one can have.
func (s *soak) windows(ctx context.Context) {
	clean := &soakSession{nodes: s.nodes, timeout: s.o.opTimeout}
	defer clean.drop()
	for n := 1; ctx.Err() == nil; n++ {
		s.gate.pass(ctx)
		if ctx.Err() != nil {
			return
		}
		kind := windowWorkloads[n%len(windowWorkloads)]
		history := newHistory()
		steps := s.steps.Load()
		load := newWorkload(kind, s.nodes, 3, history, s.o.opTimeout, 25*time.Millisecond)
		for i := range load.keys {
			load.keys[i] = fmt.Sprintf("lin:%d:%d", n, i)
		}
		s.windowKeys.Add(int64(len(load.keys)))
		windowCtx, stop := context.WithTimeout(ctx, s.so.window)
		// A window ends early when the load is to stand still.
		go func() {
			for windowCtx.Err() == nil {
				if s.gate.held() {
					stop()
				}
				sleep(windowCtx, 50*time.Millisecond)
			}
		}()
		var clients sync.WaitGroup
		for i := 0; i < 4; i++ {
			clients.Add(1)
			go func() {
				defer clients.Done()
				load.runClient(windowCtx, s.o.seed+int64(n)*31+int64(i), i == 3)
			}()
		}
		clients.Wait()
		stop()
		if ctx.Err() != nil {
			return
		}
		read := load.finalReads(time.Now().Add(s.o.recovery))
		ops := history.Ops()
		verdict := checkHistory(ops, checkOptions{timeout: s.so.windowCheck, clockBound: s.so.bound})
		s.windowsRun.Add(1)
		switch {
		case s.steps.Load() != steps:
			// The times of the history are not those of the servers' clocks.
			s.windowsOpen.Add(1)
		case verdict.Result == porcupine.Illegal:
			path := filepath.Join(s.o.out, fmt.Sprintf("window-%d.jsonl", n))
			info := RunInfo{Seed: s.o.seed, Workload: kind, Clients: 3, Readers: 1, Keys: len(load.keys), Nodes: s.o.nodes, Server: s.o.bin, ClockBoundMs: s.so.bound.Milliseconds()}
			if err := writeHistory(path, info, ops, history.Faults()); err != nil {
				path = "not written: " + err.Error()
			}
			s.violation("window %d (%s): the history is not linearizable for %v; %s; history: %s",
				n, kind, verdict.IllegalKeys, strings.Join(verdict.Problems, "; "), path)
		case verdict.Result != porcupine.Ok || !read:
			// Nothing is known about this window.
			s.windowsOpen.Add(1)
		}
		// The keys of the window go, so that the windows leave nothing
		// behind. After a write without a reply, which can still land, and
		// after a removal that is not answered, the keys are removed once
		// more at a later check.
		late := false
		for _, op := range ops {
			late = late || (op.Outcome == outcomeUnknown && op.Kind != opGet && op.Kind != opMGet)
		}
		removed := false
		args := append([]string{"DEL"}, load.keys...)
		for try := 0; try < 50 && ctx.Err() == nil && !removed; try++ {
			reply, outcome, _, _ := clean.do(ctx, args...)
			removed = outcome == soakAnswered && strings.HasPrefix(reply, ":")
		}
		if removed && !late {
			s.windowKeys.Add(-int64(len(load.keys)))
		} else {
			s.mu.Lock()
			s.leftovers = append(s.leftovers, soakLeftover{keys: load.keys, since: time.Now()})
			s.mu.Unlock()
		}
	}
}
