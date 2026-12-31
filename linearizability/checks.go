package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Checks that need no search. They find what the linearizability check finds
// too, but they are cheap whatever the history looks like, and they say what
// went wrong in the words of the workload.

// The most problems of one kind that are listed.
const maxProblems = 5

// checkCounters looks at every key that was only incremented and read: a
// counter. For such a key the number an operation saw is bounded by the
// increments around it:
//
//   - it is at least the number of increments that were acknowledged before
//     the operation was sent: an acknowledged increment is never lost;
//   - it is at most the number of increments that were sent before the reply
//     arrived, whatever became of them: no increment counts twice;
//   - no two increments are answered with the same number.
func checkCounters(ops []Op) []string {
	byKey := map[string][]Op{}
	counter := map[string]bool{}
	for _, whole := range ops {
		for _, op := range perKey(whole) {
			if _, seen := counter[op.Key]; !seen {
				counter[op.Key] = true
			}
			if op.Kind != opIncr && op.Kind != opGet {
				counter[op.Key] = false
			}
			byKey[op.Key] = append(byKey[op.Key], op)
		}
	}
	keys := make([]string, 0, len(byKey))
	for key := range byKey {
		if counter[key] {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)

	var problems []string
	for _, key := range keys {
		var acked, sent []int64 // return times of acknowledged increments, call times of all
		for _, op := range byKey[key] {
			if op.Kind != opIncr || op.Outcome == outcomeFail {
				continue
			}
			sent = append(sent, op.Call)
			if op.Outcome == outcomeOK {
				acked = append(acked, op.Return)
			}
		}
		sort.Slice(acked, func(i, j int) bool { return acked[i] < acked[j] })
		sort.Slice(sent, func(i, j int) bool { return sent[i] < sent[j] })
		before := func(times []int64, t int64) int64 {
			return int64(sort.Search(len(times), func(i int) bool { return times[i] >= t }))
		}

		found := 0
		problem := func(format string, args ...any) {
			if found++; found <= maxProblems {
				problems = append(problems, key+": "+fmt.Sprintf(format, args...))
			}
		}
		answers := map[int64]Op{}
		for _, op := range byKey[key] {
			if op.Outcome != outcomeOK {
				continue
			}
			var seen int64
			switch {
			case op.Kind == opGet && op.Reply == replyNil:
			case op.Kind == opGet && strings.HasPrefix(op.Reply, "$"):
				n, err := strconv.ParseInt(op.Reply[1:], 10, 64)
				if err != nil {
					problem("a read answered %s, which is not a number", op.Reply)
					continue
				}
				seen = n
			case op.Kind == opIncr && strings.HasPrefix(op.Reply, ":"):
				n, err := strconv.ParseInt(op.Reply[1:], 10, 64)
				if err != nil {
					problem("an increment answered %s", op.Reply)
					continue
				}
				seen = n
				if other, twice := answers[n]; twice {
					problem("two increments were answered with %d: client %d on node %d at %s and client %d on node %d at %s",
						n, other.Client, other.Node, at(other.Call), op.Client, op.Node, at(op.Call))
				}
				answers[n] = op
			default:
				problem("%s answered %s", op.Kind, op.Reply)
				continue
			}
			if least := before(acked, op.Call); seen < least {
				problem("lost increments: %s by client %d on node %d at %s saw %d, and %d increments had been acknowledged before it was sent",
					op.Kind, op.Client, op.Node, at(op.Call), seen, least)
			}
			if most := before(sent, op.Return); seen > most {
				problem("doubled increments: %s by client %d on node %d at %s saw %d, and only %d increments had been sent when it was answered",
					op.Kind, op.Client, op.Node, at(op.Call), seen, most)
			}
		}
		if found > maxProblems {
			problems = append(problems, fmt.Sprintf("%s: and %d more", key, found-maxProblems))
		}
	}
	return problems
}

// checkRefused looks for commands that were answered with an error and took
// effect all the same. An error reply says that nothing was done, also for a
// command on several keys; the values written are used once in a run, so a
// read that returns the value of a refused write shows that part of it was
// done. Keys that are also incremented are left to the search: an INCR makes
// a number that a SET may have been given as well.
func checkRefused(ops []Op) []string {
	refused := map[string]Op{}
	incremented := map[string]bool{}
	for _, op := range ops {
		if op.Kind == opIncr {
			incremented[op.Key] = true
		}
		if op.Outcome != outcomeFail {
			continue
		}
		switch op.Kind {
		case opSet, opSetNX, opSetPX:
			refused[op.Key+"\x00"+op.Arg] = op
		case opMSet:
			for i, key := range op.Keys {
				refused[key+"\x00"+op.Args[i]] = op
			}
		}
	}
	if len(refused) == 0 {
		return nil
	}
	var problems []string
	found := 0
	reported := map[string]bool{}
	for _, whole := range ops {
		if whole.Outcome != outcomeOK || (whole.Kind != opGet && whole.Kind != opMGet) {
			continue
		}
		for _, read := range perKey(whole) {
			if !strings.HasPrefix(read.Reply, "$") {
				continue
			}
			id := read.Key + "\x00" + read.Reply[1:]
			write, was := refused[id]
			if !was || reported[id] || incremented[read.Key] {
				continue
			}
			reported[id] = true
			if found++; found <= maxProblems {
				problems = append(problems, fmt.Sprintf(
					"a refused command took effect: %s of %s=%s by client %d on node %d at %s was answered %q, and a read by client %d on node %d at %s returned the value",
					write.Kind, read.Key, read.Reply[1:], write.Client, write.Node, at(write.Call), write.Reply,
					read.Client, read.Node, at(read.Call)))
			}
		}
	}
	if found > maxProblems {
		problems = append(problems, fmt.Sprintf("and %d more refused writes that took effect", found-maxProblems))
	}
	return problems
}

// checkRemoved looks for commands that a node carried out after it was
// removed from the cluster. `removed` has the time at which the removal of
// each such node was acknowledged: the node is in no shard's table then, and
// whatever it answers a client with later, it answers without the members.
// Any reply but an error to a command sent after that time is a problem,
// whatever the reply says.
func checkRemoved(ops []Op, removed map[int]int64) []string {
	var problems []string
	found := 0
	for _, op := range ops {
		since, was := removed[op.Node]
		if !was || op.Outcome != outcomeOK || op.Call <= since {
			continue
		}
		if found++; found <= maxProblems {
			key := op.Key
			if key == "" {
				key = strings.Join(op.Keys, ",")
			}
			problems = append(problems, fmt.Sprintf(
				"a node that was removed served a client: node %d, whose removal was acknowledged at %s, answered %s of %s by client %d at %s with %q",
				op.Node, at(since), op.Kind, key, op.Client, at(op.Call), op.Reply))
		}
	}
	if found > maxProblems {
		problems = append(problems, fmt.Sprintf("and %d more commands that a removed node served", found-maxProblems))
	}
	return problems
}

// at writes a time of the history in seconds since the start of the run.
func at(ns int64) string {
	return strconv.FormatFloat(float64(ns)/1e9, 'f', 3, 64) + "s"
}
