package main

import (
	"context"
	"math/rand"
	"strconv"
	"sync/atomic"
	"time"
)

// workload drives the clients. Every client owns one connection at a time
// and sends one command after the other on it, so the operations of one
// client never overlap, while those of different clients do.
type workload struct {
	addr    string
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

func newWorkload(addr string, keys int, history *History, opTimeout, think time.Duration) *workload {
	w := &workload{addr: addr, history: history, opTimeout: opTimeout, think: think}
	for i := 0; i < keys; i++ {
		w.keys = append(w.keys, "key:"+strconv.Itoa(i))
	}
	w.nextValue.Store(1_000_000)
	return w
}

func (w *workload) newClientID() int {
	return int(w.nextClient.Add(1) - 1)
}

// generate picks the next operation.
func (w *workload) generate(rng *rand.Rand) Op {
	op := Op{Key: w.keys[rng.Intn(len(w.keys))]}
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

// invoke sends one operation on the connection and records how it ended. It
// reports whether the connection can be used again.
func (w *workload) invoke(c *conn, client int, op Op) bool {
	op.Client = client
	op.Call = w.history.Now()
	reply, err := c.do(w.opTimeout, command(op)...)
	op.Return = w.history.Now()
	switch {
	case err != nil:
		// The command may have reached the server or not, and the server
		// may execute it now, later or never.
		op.Outcome = outcomeUnknown
		op.Error = err.Error()
	case reply[0] == '-':
		op.Outcome = outcomeFail
		op.Reply = reply
	default:
		op.Outcome = outcomeOK
		op.Reply = reply
	}
	w.history.AddOp(op)
	return err == nil
}

// runClient issues operations until the context ends.
func (w *workload) runClient(ctx context.Context, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	client := w.newClientID()
	var c *conn
	defer func() {
		if c != nil {
			c.close()
		}
	}()
	for ctx.Err() == nil {
		if c == nil {
			var err error
			if c, err = dial(w.addr, w.opTimeout); err != nil {
				c = nil
				w.dialFailures.Add(1)
				sleep(ctx, 20*time.Millisecond)
				continue
			}
		}
		if !w.invoke(c, client, w.generate(rng)) {
			c.close()
			c = nil
			// The operation may still be in progress, so nothing more may
			// be issued under its client's name.
			client = w.newClientID()
		}
		if w.think > 0 {
			sleep(ctx, time.Duration(rng.Int63n(int64(2*w.think))))
		}
	}
}

// finalReads reads every key once, after the faults are healed and the
// clients have stopped: what the server holds in the end must follow from the
// history too, which is what catches a write that was acknowledged and lost.
func (w *workload) finalReads() {
	client := w.newClientID()
	c, err := dial(w.addr, w.opTimeout)
	if err != nil {
		w.dialFailures.Add(1)
		return
	}
	defer c.close()
	for _, key := range w.keys {
		if !w.invoke(c, client, Op{Kind: opGet, Key: key}) {
			return
		}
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
