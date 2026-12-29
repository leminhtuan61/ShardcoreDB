package main

import (
	"fmt"
	"sort"
	"time"

	"github.com/anishathalye/porcupine"
)

// A second linearizability checker for the histories of this test, which
// decides the verdict; Porcupine draws the picture of a violation and is
// compared with it in the tests.
//
// Porcupine searches depth first for one order of all operations and
// remembers every pair of (operations placed, state) it has been through.
// An operation without a reply stays open to the end of the history, so
// with dozens of them, and above all for a history that has no valid order,
// in which the search must exhaust everything, that memory outgrows the
// machine.
//
// This checker walks the history once in the order of time and keeps the
// set of all situations the server can be in at that moment (Wing and Gong's
// search as Lowe's "just-in-time linearization" arranges it). A situation is
// the state of the key, which of the operations in flight have taken effect
// already, and which of the operations without a reply have. When the reply
// of an operation arrives, every situation is extended, by letting
// operations in flight or without a reply take effect, to those in which
// that operation has taken effect with that reply; if none is left, the
// history is not linearizable, and the operation is the first that cannot be
// explained.
//
// Two things keep the set small. Few operations are in flight at a time (one
// per client). And an operation without a reply never has to take effect, so
// of two situations with the same state and the same operations in flight
// done, the one that has used up fewer operations without a reply can do
// everything the other can, and the other is dropped.

// situation is one way the past can have gone.
type situation struct {
	state register
	// The operations in flight that have taken effect, by slot.
	done uint64
	// How many operations without a reply of each kind that are alike have
	// taken effect (see chainUnknown), and which of the others, as a set of
	// bits in a string.
	chains [chainKinds]int32
	used   string
}

type situationGroup struct {
	state register
	done  uint64
}

// covers reports whether a can do everything b can: the same state and
// operations in flight, and no operation without a reply used that b has
// not used.
func (a situation) covers(b situation) bool {
	for kind := range a.chains {
		if a.chains[kind] > b.chains[kind] {
			return false
		}
	}
	for i := 0; i < len(a.used); i++ {
		if a.used[i]&^b.used[i] != 0 {
			return false
		}
	}
	return true
}

// situations is a set of situations none of which covers another.
type situations map[situationGroup][]situation

// add puts s into the set unless one that is there covers it, and removes
// those that it covers. It reports whether s was added.
func (set situations) add(s situation) bool {
	group := situationGroup{s.state, s.done}
	kept := set[group][:0:0]
	for _, other := range set[group] {
		if other.covers(s) {
			return false
		}
		if !s.covers(other) {
			kept = append(kept, other)
		}
	}
	set[group] = append(kept, s)
	return true
}

// stuck describes the first operation of a key's history that no order
// explains.
type stuck struct {
	key string
	// The operation, and when its reply arrived.
	operation string
	at        int64
	// What the key can have held just before, a few of them.
	states []string
}

func (s stuck) String() string {
	return fmt.Sprintf("%s: no order of the operations explains %s, answered at %s; before it the key held %v",
		s.key, s.operation, at(s.at), s.states)
}

// checkKey checks the history of one key. It returns porcupine.Unknown if
// the deadline passes first, and for porcupine.Illegal the operation the
// history breaks at.
func checkKey(ops []porcupine.Operation, deadline time.Time) (porcupine.CheckResult, *stuck) {
	type event struct {
		time int64
		op   int
		ret  bool
	}
	var events []event
	// The operations without a reply that are not alike others, numbered.
	unique := map[int]int{}
	for i, op := range ops {
		events = append(events, event{op.Call, i, false})
		switch in, out := op.Input.(modelInput), op.Output.(modelOutput); {
		case !out.unknown:
			events = append(events, event{op.Return, i, true})
		case in.chain == 0:
			unique[i] = len(unique)
		}
	}
	sort.SliceStable(events, func(a, b int) bool {
		if events[a].time != events[b].time {
			return events[a].time < events[b].time
		}
		// Operations that touch in time count as concurrent.
		return !events[a].ret && events[b].ret
	})

	slots := map[int]int{} // operation in flight -> slot
	var free []int
	for slot := 63; slot >= 0; slot-- {
		free = append(free, slot)
	}
	var called [chainKinds]int32 // operations without a reply sent so far, by kind
	chained := [chainKinds][]int{}
	var open []int // those that are not alike others

	current := situations{}
	current.add(situation{used: string(make([]byte, (len(unique)+7)/8))})

	// extend returns every situation that follows from s by one operation
	// taking effect.
	extend := func(s situation, visit func(situation)) {
		for op, slot := range slots {
			if s.done&(1<<slot) != 0 {
				continue
			}
			if legal, state := stepValue(s.state, ops[op].Input.(modelInput), ops[op].Output.(modelOutput)); legal {
				next := s
				next.state, next.done = state, s.done|1<<slot
				visit(next)
			}
		}
		for kind := range chained {
			if s.chains[kind] >= called[kind] {
				continue
			}
			op := chained[kind][s.chains[kind]]
			if legal, state := stepValue(s.state, ops[op].Input.(modelInput), ops[op].Output.(modelOutput)); legal {
				next := s
				next.state = state
				next.chains[kind]++
				visit(next)
			}
		}
		for _, op := range open {
			bit := unique[op]
			if s.used[bit/8]&(1<<(bit%8)) != 0 {
				continue
			}
			if legal, state := stepValue(s.state, ops[op].Input.(modelInput), ops[op].Output.(modelOutput)); legal {
				next := s
				next.state = state
				used := []byte(s.used)
				used[bit/8] |= 1 << (bit % 8)
				next.used = string(used)
				visit(next)
			}
		}
	}

	for n, e := range events {
		if n%256 == 0 && time.Now().After(deadline) {
			return porcupine.Unknown, nil
		}
		in, out := ops[e.op].Input.(modelInput), ops[e.op].Output.(modelOutput)
		if !e.ret {
			switch {
			case !out.unknown:
				if len(free) == 0 {
					// More operations in flight than any run of this
					// test has clients.
					return porcupine.Unknown, nil
				}
				slots[e.op] = free[len(free)-1]
				free = free[:len(free)-1]
			case in.chain > 0:
				kind := chainOf(in.kind)
				chained[kind] = append(chained[kind], e.op)
				called[kind]++
			default:
				open = append(open, e.op)
			}
			continue
		}

		// The reply of an operation: it has taken effect by now.
		slot := slots[e.op]
		bit := uint64(1) << slot
		after, seen := situations{}, situations{}
		var queue []situation
		for _, group := range current {
			for _, s := range group {
				seen.add(s)
				queue = append(queue, s)
			}
		}
		for steps := 0; len(queue) > 0; steps++ {
			if steps%4096 == 4095 && time.Now().After(deadline) {
				return porcupine.Unknown, nil
			}
			s := queue[len(queue)-1]
			queue = queue[:len(queue)-1]
			if s.done&bit != 0 {
				s.done &^= bit
				after.add(s)
				continue
			}
			extend(s, func(next situation) {
				if seen.add(next) {
					queue = append(queue, next)
				}
			})
		}
		if len(after) == 0 {
			found := &stuck{key: in.key, operation: describeOperation(in, out), at: e.time}
			held := map[string]bool{}
			for group := range current {
				held[group.state.String()] = true
			}
			for state := range held {
				found.states = append(found.states, state)
			}
			sort.Strings(found.states)
			if len(found.states) > 6 {
				found.states = append(found.states[:6], "...")
			}
			return porcupine.Illegal, found
		}
		current = after
		delete(slots, e.op)
		free = append(free, slot)
	}
	return porcupine.Ok, nil
}
