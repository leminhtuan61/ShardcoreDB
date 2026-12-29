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
	// The client address of every node; node i+1 is at addrs[i].
	addrs   []string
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
	// whatever a key holds.
	nextValue atomic.Int64
	// Connection attempts that failed. No operation is invoked without a
	// connection, so these are not part of the history.
	dialFailures atomic.Int64
}

func newWorkload(addrs []string, keys int, history *History, opTimeout, think time.Duration) *workload {
	w := &workload{addrs: addrs, history: history, opTimeout: opTimeout, think: think}
	for i := 0; i < keys; i++ {
		w.keys = append(w.keys, "key:"+strconv.Itoa(i))
	}
	w.nextValue.Store(1_000_000)
	return w
}

func (w *workload) newClientID() int {
	return int(w.nextClient.Add(1) - 1)
}

// generate picks the next operation; for a reader it is always a read.
func (w *workload) generate(rng *rand.Rand, reader bool) Op {
	op := Op{Key: w.keys[rng.Intn(len(w.keys))]}
	if reader {
		op.Kind = opGet
		return op
	}
	switch n := rng.Intn(100); {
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
	if op.Kind == opSet || op.Kind == opSetNX {
		op.Arg = strconv.FormatInt(w.nextValue.Add(1), 10)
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
	case opIncr:
		return []string{"INCR", op.Key}
	case opDel:
		return []string{"DEL", op.Key}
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
	// Index into w.addrs.
	node int
	c    *conn
	// Refusals in a row, which lengthen the wait before the next attempt.
	refused int
}

func (w *workload) newSession(node int) *session {
	return &session{w: w, client: w.newClientID(), node: node % len(w.addrs)}
}

func (s *session) drop() {
	if s.c != nil {
		s.c.close()
		s.c = nil
	}
}

func (s *session) moveOn() {
	s.drop()
	s.node = (s.node + 1) % len(s.w.addrs)
}

// attempt issues one operation and follows up on how it ended: it leaves a
// node that refused or did not answer and waits before the next attempt
// where that is called for. It returns the record, or false if there was no
// connection to send the operation on.
func (s *session) attempt(ctx context.Context, op Op) (Op, bool) {
	if s.c == nil {
		c, err := dial(s.w.addrs[s.node], s.w.opTimeout)
		if err != nil {
			s.w.dialFailures.Add(1)
			s.moveOn()
			sleep(ctx, 20*time.Millisecond)
			return Op{}, false
		}
		s.c = c
	}
	done, next := s.w.invoke(s.c, s.client, s.node+1, op)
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
	s := w.newSession(rng.Intn(len(w.addrs)))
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

// waitServing waits until one node answers a read of every key, which in a
// cluster means that there is a node that serves clients and can reach
// enough of the others. Nothing is recorded: reads have no effect.
func (w *workload) waitServing(deadline time.Time) error {
	var last string
	for node := 0; ; node = (node + 1) % len(w.addrs) {
		if time.Now().After(deadline) {
			return fmt.Errorf("%w: no node answered a read of every key (last: %s)", errNoProgress, last)
		}
		c, err := dial(w.addrs[node], w.opTimeout)
		if err != nil {
			last = err.Error()
			time.Sleep(20 * time.Millisecond)
			continue
		}
		served := true
		for _, key := range w.keys {
			reply, err := c.do(w.opTimeout, "GET", key)
			if err != nil || reply[0] == '-' {
				served = false
				last = fmt.Sprintf("node %d: %s %v", node+1, reply, err)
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

// sleep waits for the duration or until the context ends.
func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
