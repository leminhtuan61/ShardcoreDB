package main

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// workload drives the clients. Every client owns one connection at a time
// and sends one command after the other on it, so the operations of one
// client never overlap, while those of different clients do.
//
// In a cluster only one node serves clients at a time, and the clients have
// to find it: a node that answers -READONLY is not the one, and a node that
// answers -TRYAGAIN is not ready. Both are definite: the command had no
// effect. The client waits a little, moves on to the next node after
// -READONLY, and issues a new operation.
type workload struct {
	// Which commands the clients issue; one of the workload names.
	kind string
	// The nodes of the moment with their client addresses, in the order of
	// their numbers. The members of a cluster can change during a run.
	nodes   func() []endpoint
	keys    []string
	history *History
	// How long a client waits for a reply before it gives the operation up
	// as unknown.
	opTimeout time.Duration
	// The mean pause of a client between two operations; zero for none.
	think time.Duration

	nextClient atomic.Int64
	// Values written by SET are unique in a run, which lets the checker
	// tell every write apart. They are integers so that INCR applies to
	// whatever a key holds; see value.
	nextValue atomic.Int64
	// Connection attempts that failed. No operation is invoked without a
	// connection, so these are not part of the history.
	dialFailures atomic.Int64
}

// The workloads.
const (
	// GET, SET, SET NX, INCR and DEL, each on one key.
	workloadRegister = "register"
	// MGET, MSET and DEL on two or three keys at once, which are spread
	// over the shards, and GET and SET on one key.
	workloadMultiKey = "multikey"
	// INCR and GET only: every key is a counter.
	workloadCounter = "counter"
	// SET with a time to live, SET without, GET and DEL.
	workloadExpiry = "expiry"
)

var workloadNames = []string{workloadRegister, workloadMultiKey, workloadCounter, workloadExpiry}

func newWorkload(kind string, nodes func() []endpoint, keys int, history *History, opTimeout, think time.Duration) *workload {
	w := &workload{kind: kind, nodes: nodes, history: history, opTimeout: opTimeout, think: think}
	for i := 0; i < keys; i++ {
		w.keys = append(w.keys, "key:"+strconv.Itoa(i))
	}
	return w
}

func (w *workload) newClientID() int {
	return int(w.nextClient.Add(1) - 1)
}

// value returns a value that no other write of the run has. The values are
// valueStep apart, so that what INCR makes of one is still told apart from
// every other: a number belongs to the value below it.
func (w *workload) value() string {
	return strconv.FormatInt(w.nextValue.Add(1)*valueStep, 10)
}

// The distance between two values written by SET. A key is incremented far
// fewer times than this in a run.
const valueStep = 1_000_000

// generate picks the next operation; for a reader it is always a read.
func (w *workload) generate(rng *rand.Rand, reader bool) Op {
	op := Op{Key: w.keys[rng.Intn(len(w.keys))]}
	n := rng.Intn(100)
	switch {
	case reader:
		op.Kind = opGet
	case w.kind == workloadCounter:
		op.Kind = opIncr
		if n < 30 {
			op.Kind = opGet
		}
	case w.kind == workloadExpiry:
		switch {
		case n < 50:
			op.Kind = opGet
		case n < 70:
			op.Kind = opSetPX
			op.TTL = int64(100 + rng.Intn(1401))
		case n < 85:
			op.Kind = opSet
		default:
			op.Kind = opDel
		}
	case w.kind == workloadMultiKey && n < 85 && len(w.keys) > 1:
		switch {
		case n < 35:
			op.Kind = opMGet
		case n < 70:
			op.Kind = opMSet
		default:
			op.Kind = opMDel
		}
		// Two or three keys, each once.
		count := min(2+rng.Intn(2), len(w.keys))
		op.Key = ""
		for _, i := range rng.Perm(len(w.keys))[:count] {
			op.Keys = append(op.Keys, w.keys[i])
			if op.Kind == opMSet {
				op.Args = append(op.Args, w.value())
			}
		}
	case w.kind == workloadMultiKey:
		op.Kind = opGet
		if n >= 92 {
			op.Kind = opSet
		}
	default:
		switch {
		case n < 35:
			op.Kind = opGet
		case n < 60:
			op.Kind = opSet
		case n < 70:
			op.Kind = opSetNX
		case n < 85:
			op.Kind = opIncr
		default:
			op.Kind = opDel
		}
	}
	if op.Kind == opSet || op.Kind == opSetNX || op.Kind == opSetPX {
		op.Arg = w.value()
	}
	return op
}

func command(op Op) []string {
	switch op.Kind {
	case opGet:
		return []string{"GET", op.Key}
	case opSet:
		return []string{"SET", op.Key, op.Arg}
	case opSetNX:
		return []string{"SET", op.Key, op.Arg, "NX"}
	case opSetPX:
		return []string{"SET", op.Key, op.Arg, "PX", strconv.FormatInt(op.TTL, 10)}
	case opIncr:
		return []string{"INCR", op.Key}
	case opDel:
		return []string{"DEL", op.Key}
	case opMGet:
		return append([]string{"MGET"}, op.Keys...)
	case opMDel:
		return append([]string{"DEL"}, op.Keys...)
	case opMSet:
		args := []string{"MSET"}
		for i, key := range op.Keys {
			args = append(args, key, op.Args[i])
		}
		return args
	}
	panic("unknown operation " + op.Kind)
}

// What a reply or the lack of one means for the client's next step.
const (
	// The node answered: stay with it.
	nextStay = iota
	// The node is not ready (-TRYAGAIN): wait, then ask it again.
	nextWait
	// The node does not serve clients (-READONLY): wait, then ask another.
	nextMove
	// No reply: the connection is unusable and the operation may still be
	// in progress.
	nextLost
)

// invoke sends one operation to a node on the connection and records how it
// ended. It returns the record and what the client should do next.
func (w *workload) invoke(c *conn, client, node int, op Op) (Op, int) {
	op.Client = client
	op.Node = node
	op.Call = w.history.Now()
	reply, err := c.do(w.opTimeout, command(op)...)
	op.Return = w.history.Now()
	next := nextStay
	switch {
	case err != nil:
		// The command may have reached the server or not, and the server
		// may execute it now, later or never.
		op.Outcome = outcomeUnknown
		op.Error = err.Error()
		next = nextLost
	case reply[0] == '-':
		op.Outcome = outcomeFail
		op.Reply = reply
		if strings.HasPrefix(reply, "-READONLY") {
			next = nextMove
		} else if strings.HasPrefix(reply, "-TRYAGAIN") {
			next = nextWait
		}
	default:
		op.Outcome = outcomeOK
		op.Reply = reply
	}
	w.history.AddOp(op)
	return op, next
}

// session is one client's place in the cluster: the node it talks to and
// its connection to it.
type session struct {
	w      *workload
	client int
	at     endpoint
	c      *conn
	// Refusals in a row, which lengthen the wait before the next attempt.
	refused int
}

// newSession is a client that begins at one of the nodes of the moment.
func (w *workload) newSession(pick int) *session {
	nodes := w.nodes()
	return &session{w: w, client: w.newClientID(), at: nodes[pick%len(nodes)]}
}

func (s *session) drop() {
	if s.c != nil {
		s.c.close()
		s.c = nil
	}
}

// moveOn takes the client to the node after its own among the nodes of the
// moment, which also takes it away from a node that is no longer one.
func (s *session) moveOn() {
	s.drop()
	nodes := s.w.nodes()
	for _, node := range nodes {
		if node.id > s.at.id {
			s.at = node
			return
		}
	}
	s.at = nodes[0]
}

// member reports whether the client's node is still one of the nodes.
func (s *session) member() bool {
	for _, node := range s.w.nodes() {
		if node.id == s.at.id {
			return true
		}
	}
	return false
}

// attempt issues one operation and follows up on how it ended: it leaves a
// node that refused or did not answer and waits before the next attempt
// where that is called for. It returns the record, or false if there was no
// connection to send the operation on.
func (s *session) attempt(ctx context.Context, op Op) (Op, bool) {
	if !s.member() {
		s.moveOn()
	}
	if s.c == nil {
		c, err := dial(s.at.addr, s.w.opTimeout)
		if err != nil {
			s.w.dialFailures.Add(1)
			s.moveOn()
			sleep(ctx, 20*time.Millisecond)
			return Op{}, false
		}
		s.c = c
	}
	done, next := s.w.invoke(s.c, s.client, s.at.id, op)
	switch next {
	case nextStay:
		s.refused = 0
	case nextLost:
		// The operation may still be in progress, so nothing more may be
		// issued under its client's name.
		s.client = s.w.newClientID()
		s.moveOn()
	case nextWait, nextMove:
		if next == nextMove {
			s.moveOn()
		}
		s.refused = min(s.refused+1, 20)
		sleep(ctx, time.Duration(s.refused)*10*time.Millisecond)
	}
	return done, true
}

// runClient issues operations until the context ends. A reader only reads.
// Unlike the other clients it is never made to leave a node by a write that
// gets no answer, so it stays with a node that still answers reads after it
// has lost touch with the rest, and what such a node answers gets checked.
func (w *workload) runClient(ctx context.Context, seed int64, reader bool) {
	rng := rand.New(rand.NewSource(seed))
	s := w.newSession(rng.Intn(1 << 20))
	defer s.drop()
	for ctx.Err() == nil {
		if _, sent := s.attempt(ctx, w.generate(rng, reader)); !sent {
			continue
		}
		if w.think > 0 {
			sleep(ctx, time.Duration(rng.Int63n(int64(2*w.think))))
		}
	}
}

// finalReads reads every key once, after the faults are healed and the
// clients have stopped: what the servers hold in the end must follow from
// the history too, which is what catches a write that was acknowledged and
// lost. It reports whether every key was read before the deadline.
func (w *workload) finalReads(deadline time.Time) bool {
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	s := w.newSession(0)
	defer s.drop()
	for _, key := range w.keys {
		for {
			if ctx.Err() != nil {
				return false
			}
			if done, sent := s.attempt(ctx, Op{Kind: opGet, Key: key}); sent && done.Outcome == outcomeOK {
				break
			}
		}
	}
	return true
}

// waitServing waits until the cluster serves clients: every node says that
// it is ready (`ready:1` in `INFO replication`: each of its shards knows a
// leader and holds what was committed when the node started) and one of them
// that it serves every shard, and then that node answers a read of every
// key. A server that does not say whether it is ready is only asked for the
// reads, from one node after the other. Nothing is recorded: reads have no
// effect.
func (w *workload) waitServing(deadline time.Time) error {
	var last string
	for turn := 0; ; turn++ {
		if time.Now().After(deadline) {
			return fmt.Errorf("%w: %s", errNoProgress, last)
		}
		nodes := w.nodes()
		node := nodes[turn%len(nodes)]
		if leader, waiting := w.ready(nodes); waiting != "" {
			last = waiting
			time.Sleep(20 * time.Millisecond)
			continue
		} else if leader != nil {
			node = *leader
		}
		c, err := dial(node.addr, w.opTimeout)
		if err != nil {
			last = fmt.Sprintf("no node answered a read of every key (last: %v)", err)
			time.Sleep(20 * time.Millisecond)
			continue
		}
		served := true
		for _, key := range w.keys {
			reply, err := c.do(w.opTimeout, "GET", key)
			if err != nil || reply[0] == '-' {
				served = false
				last = fmt.Sprintf("no node answered a read of every key (last: node %d: %s %v)", node.id, reply, err)
				break
			}
		}
		c.close()
		if served {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// ready asks every node whether it is ready. It returns what is still waited
// for, or "" and the node that serves clients; no node when the nodes do not
// say whether they are ready.
func (w *workload) ready(nodes []endpoint) (leader *endpoint, waiting string) {
	for _, node := range nodes {
		info, err := askInfo(node.addr, w.opTimeout)
		if err != nil {
			return nil, fmt.Sprintf("node %d does not answer INFO: %v", node.id, err)
		}
		if !info.saysReady {
			return nil, ""
		}
		if !info.ready {
			return nil, fmt.Sprintf("node %d is not ready", node.id)
		}
		if info.servesAll() {
			leader = &node
		}
	}
	if leader == nil {
		return nil, "every node is ready and none serves every shard"
	}
	return leader, ""
}

// probeRemoved goes on asking the nodes that were removed from the cluster
// until the context ends: a read of one key from each, a few times a second,
// each as an operation of the history. A node that is no member has to stop
// or to refuse; one that answers has answered from what it held when it was
// removed, which the checks of the history find (see checkRemoved). `removed`
// returns the client addresses of the nodes that were removed so far.
func (w *workload) probeRemoved(ctx context.Context, seed int64, removed func() []endpoint) {
	rng := rand.New(rand.NewSource(seed))
	for ctx.Err() == nil {
		for _, node := range removed() {
			w.probe(node, w.keys[rng.Intn(len(w.keys))])
		}
		sleep(ctx, 100*time.Millisecond)
	}
}

// probe reads one key from one node as a client of its own, and returns
// the operation, or false if the node takes no connection.
func (w *workload) probe(node endpoint, key string) (Op, bool) {
	c, err := dial(node.addr, 200*time.Millisecond)
	if err != nil {
		return Op{}, false
	}
	defer c.close()
	op, _ := w.invoke(c, w.newClientID(), node.id, Op{Kind: opGet, Key: key})
	return op, true
}

// sleep waits for the duration or until the context ends.
func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
