package main

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
)

// The model: every key is a register that is either absent or holds a string,
// and the keys are independent of each other, so the history is checked one
// key at a time. A command on several keys is checked as one command per key
// with the times of the whole: the server promises that each key is
// linearizable, not that the keys of one command change together.
//
// A value written with a time to live may go away by itself. The model lets
// it: a read that finds the key gone is accepted and the key is gone from
// then on, so a value that comes back after it was seen gone is a violation.
// When the value may go is bounded on both sides by the times at which the
// test program sent the write and got its reply (see checkOptions).

type modelInput struct {
	kind string
	key  string
	arg  string
	// For a write with a time to live: the value is there for every read
	// that ends before `earliest`, and for no read that begins after
	// `latest`, on the test program's clock.
	earliest, latest int64
	// When the operation was sent and when its reply arrived.
	call, ret int64
	// For an operation without a reply that is one of several alike on its
	// key: its place among them, from 1; see chainUnknown.
	chain int32
}

type modelOutput struct {
	// No reply arrived: the command may or may not have taken effect, and
	// whatever it would have replied is acceptable.
	unknown bool
	// The command took effect and its reply says nothing about this key: a
	// DEL of several keys that removed some of them.
	unchecked bool
	reply     string
}

type register struct {
	present bool
	value   string
	// The value has a time to live; see modelInput.
	volatile         bool
	earliest, latest int64
	// How many of the operations without a reply that are alike have taken
	// effect, by kind; see chainUnknown.
	chains [chainKinds]int32
}

// The kinds of operations without a reply that are alike on one key.
const (
	chainIncr = iota
	chainDel
	chainSet
	chainSetNX
	chainKinds
)

// The value that stands for those written by SETs without a reply that no
// read ever returned.
const unreadValue = "(a value that is never read)"

func chainOf(kind string) int {
	switch kind {
	case opIncr:
		return chainIncr
	case opDel:
		return chainDel
	case opSetNX:
		return chainSetNX
	}
	return chainSet
}

func (r register) String() string {
	if !r.present {
		return "(absent)"
	}
	if r.volatile {
		return strconv.Quote(r.value) + " (with a time to live)"
	}
	if r.value == unreadValue {
		return r.value
	}
	return strconv.Quote(r.value)
}

// stepRegister applies one command to a register. It returns whether the
// reply is the one the command gives in that state, and the state after it.
func stepRegister(state register, in modelInput, out modelOutput) (bool, register) {
	legal, next := stepValue(state, in, out)
	next.chains = state.chains
	if in.chain > 0 {
		// Operations that are alike take effect in the order in which
		// they were sent.
		kind := chainOf(in.kind)
		legal = legal && state.chains[kind] == in.chain-1
		next.chains[kind] = in.chain
	}
	return legal, next
}

func stepValue(state register, in modelInput, out modelOutput) (bool, register) {
	free := out.unknown || out.unchecked
	switch in.kind {
	case opGet:
		if !state.present {
			return free || out.reply == replyNil, state
		}
		if state.volatile && !free && out.reply == replyNil {
			// The value has run out, which it may not have before
			// `earliest`.
			return in.ret >= state.earliest, register{}
		}
		if state.volatile && !free && in.call > state.latest {
			return false, state
		}
		return free || out.reply == "$"+state.value, state
	case opSet:
		return free || out.reply == "+OK", register{present: true, value: in.arg}
	case opSetPX:
		return free || out.reply == "+OK",
			register{present: true, value: in.arg, volatile: true, earliest: in.earliest, latest: in.latest}
	case opSetNX:
		if state.present {
			return free || out.reply == replyNil, state
		}
		return free || out.reply == "+OK", register{present: true, value: in.arg}
	case opIncr:
		if state.present && state.value == unreadValue {
			// Whatever number this makes, no reply ever showed it.
			return free, state
		}
		n := int64(0)
		if state.present {
			var err error
			if n, err = strconv.ParseInt(state.value, 10, 64); err != nil {
				// The workload stores integers only, so an INCR that was
				// answered with a number cannot have seen this value.
				return false, state
			}
		}
		n++
		return free || out.reply == ":"+strconv.FormatInt(n, 10),
			register{present: true, value: strconv.FormatInt(n, 10)}
	case opDel:
		switch {
		case free:
			return true, register{}
		case !state.present:
			return out.reply == ":0", register{}
		case state.volatile && out.reply == ":0":
			return in.ret >= state.earliest, register{}
		}
		return out.reply == ":1", register{}
	}
	return false, state
}

func describeOperation(in modelInput, out modelOutput) string {
	command := map[string]string{
		opGet: "GET", opSet: "SET", opSetNX: "SET NX", opSetPX: "SET PX", opIncr: "INCR", opDel: "DEL",
	}[in.kind]
	text := command + " " + in.key
	if in.arg != "" {
		text += " " + in.arg
	}
	switch {
	case out.unknown:
		return text + " -> ?"
	case out.unchecked:
		return text + " -> (part of a reply for several keys)"
	}
	return text + " -> " + out.reply
}

var registerModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			key := op.Input.(modelInput).key
			byKey[key] = append(byKey[key], op)
		}
		keys := make([]string, 0, len(byKey))
		for key := range byKey {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		parts := make([][]porcupine.Operation, 0, len(keys))
		for _, key := range keys {
			parts = append(parts, byKey[key])
		}
		return parts
	},
	Init: func() interface{} { return register{} },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		return stepRegister(state.(register), input.(modelInput), output.(modelOutput))
	},
	DescribeOperation: func(input, output interface{}) string {
		return describeOperation(input.(modelInput), output.(modelOutput))
	},
	DescribeState: func(state interface{}) string { return state.(register).String() },
}

// checkOptions are what the check of a history depends on besides the
// operations.
type checkOptions struct {
	timeout time.Duration
	// How far the moment at which a value with a time to live goes away may
	// be from the moment the test program expects: the value must be there
	// until `bound` before the time to live has passed since the write was
	// sent, and gone `bound` after it has passed since the write was
	// answered. It covers the clocks of the nodes being apart and a server
	// that reads its clock a little before it runs a command.
	clockBound time.Duration
	// Take a command on several keys that was refused with an error for one
	// with an unknown outcome: each of its keys may have been written or
	// not. Without it such a command must have had no effect.
	refusedMayApply bool
}

// perKey splits a command on several keys into one operation per key, with
// the times and the outcome of the whole. A command on one key is returned as
// it is.
func perKey(op Op) []Op {
	if !multiKey(op.Kind) {
		return []Op{op}
	}
	var replies []string
	if op.Kind == opMGet && op.Outcome == outcomeOK {
		replies = strings.Fields(strings.TrimPrefix(op.Reply, "*"))
	}
	out := make([]Op, len(op.Keys))
	for i, key := range op.Keys {
		single := op
		single.Keys, single.Args, single.Key = nil, nil, key
		switch op.Kind {
		case opMGet:
			single.Kind = opGet
			if op.Outcome == outcomeOK {
				single.Reply = "-ERR a reply of another length than the keys"
				if len(replies) == len(op.Keys) {
					single.Reply = replies[i]
				}
			}
		case opMSet:
			single.Kind = opSet
			single.Arg = op.Args[i]
		case opMDel:
			single.Kind = opDel
			if op.Outcome == outcomeOK {
				// The reply is the number of keys that were there. All or
				// none says it for every key; anything between does not
				// say for which.
				switch op.Reply {
				case ":" + strconv.Itoa(len(op.Keys)):
					single.Reply = ":1"
				case ":0":
					single.Reply = ":0"
				default:
					single.Reply = ""
				}
			}
		}
		out[i] = single
	}
	return out
}

// porcupineOps turns recorded operations into the checker's input.
//
//   - An operation that was answered is checked with its reply and its times.
//   - An operation that the server refused with an error reply had no effect
//     and is left out.
//   - An operation with an unknown outcome stays open until after everything
//     else in the history: it may take effect at any point after its
//     invocation, and the case in which it never took effect is covered by
//     placing it last, where nothing observes it. A read with an unknown
//     outcome says nothing and is left out.
func porcupineOps(ops []Op, options checkOptions) []porcupine.Operation {
	end := int64(0)
	for _, op := range ops {
		end = max(end, op.Call, op.Return)
	}
	end++

	out := make([]porcupine.Operation, 0, len(ops))
	for _, whole := range ops {
		outcome := whole.Outcome
		if outcome == outcomeFail && options.refusedMayApply && (whole.Kind == opMSet || whole.Kind == opMDel) {
			outcome = outcomeUnknown
		}
		for _, op := range perKey(whole) {
			input := modelInput{kind: op.Kind, key: op.Key, arg: op.Arg, call: op.Call, ret: op.Return}
			checked := porcupine.Operation{ClientId: op.Client, Call: op.Call}
			switch outcome {
			case outcomeOK:
				checked.Output = modelOutput{reply: op.Reply, unchecked: op.Reply == ""}
				checked.Return = op.Return
			case outcomeUnknown:
				if op.Kind == opGet {
					continue
				}
				checked.Output = modelOutput{unknown: true}
				checked.Return = end
				input.ret = end
			default:
				continue
			}
			if op.Kind == opSetPX {
				ttl := op.TTL * int64(time.Millisecond)
				input.earliest = op.Call + ttl - int64(options.clockBound)
				input.latest = int64(math.MaxInt64)
				if outcome == outcomeOK {
					input.latest = op.Return + ttl + int64(options.clockBound)
				}
			}
			checked.Input = input
			out = append(out, checked)
		}
	}
	chainUnknown(out)
	return out
}

// chainUnknown keeps the search small when many operations got no reply.
//
// Each of them may take effect at any time after it was sent or never, so
// the search has to try every subset of them at every point, and a few dozen
// on one key are more than it can try. But many of them are alike: two INCRs
// without a reply on one key, or two DELs, are the same command with the
// same possible effects, and whenever a history can be explained with the
// later one taking effect first, it can be explained with the two swapped.
// So it is enough to let those that are alike take effect in the order in
// which they were sent: each gets its place in that order, and the model
// refuses one whose predecessors have not taken effect yet. Nothing is lost,
// and the subsets shrink to prefixes.
//
// SETs without a reply differ in their values. But where no reply on the key
// ever showed the value of such a SET, neither the value itself nor a number
// that INCR made of it (the values of the workload are far enough apart to
// tell, see valueStep), the values might as well be the same, and then
// those SETs are alike too, and likewise those SET NXs.
func chainUnknown(ops []porcupine.Operation) {
	type class struct {
		key  string
		kind int
	}
	// What the replies on a key showed: values as they are, and numbers.
	shown := map[[2]string]bool{}
	numbers := map[string][]int64{}
	incremented := map[string]bool{}
	for _, op := range ops {
		in, out := op.Input.(modelInput), op.Output.(modelOutput)
		if in.kind == opIncr {
			incremented[in.key] = true
		}
		if out.unknown || len(out.reply) < 2 || (out.reply[0] != '$' && out.reply[0] != ':') {
			continue
		}
		shown[[2]string{in.key, out.reply[1:]}] = true
		if n, err := strconv.ParseInt(out.reply[1:], 10, 64); err == nil {
			numbers[in.key] = append(numbers[in.key], n)
		}
	}
	for _, list := range numbers {
		sort.Slice(list, func(a, b int) bool { return list[a] < list[b] })
	}
	// unread reports whether no reply showed the value or, on a key that is
	// incremented, a number of up to valueStep above it.
	unread := func(key, value string) bool {
		if shown[[2]string{key, value}] {
			return false
		}
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || !incremented[key] {
			return true
		}
		list := numbers[key]
		i := sort.Search(len(list), func(i int) bool { return list[i] >= n })
		return i == len(list) || list[i]-n >= valueStep
	}
	order := make([]int, len(ops))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool { return ops[order[a]].Call < ops[order[b]].Call })
	next := map[class]int32{}
	for _, i := range order {
		in := ops[i].Input.(modelInput)
		if !ops[i].Output.(modelOutput).unknown {
			continue
		}
		switch in.kind {
		case opIncr, opDel:
		case opSet, opSetNX:
			if !unread(in.key, in.arg) {
				continue
			}
			in.arg = unreadValue
		default:
			continue
		}
		c := class{in.key, chainOf(in.kind)}
		next[c]++
		in.chain = next[c]
		ops[i].Input = in
	}
}

// Verdict is the result of checking a history.
type Verdict struct {
	Result porcupine.CheckResult
	// The keys whose histories are not linearizable, and for each the first
	// operation that no order explains.
	IllegalKeys []string
	Stuck       []stuck
	// What the checks that need no search found: lost or doubled
	// increments, and commands that were refused and took effect all the
	// same. Any of them makes the result Illegal.
	Problems []string
	// The operations as they were checked, by key.
	parts map[string][]porcupine.Operation
}

// checkHistory checks every key's history against the register model
// (frontier.go), and runs the checks that need no search (checks.go). The
// result is porcupine.Unknown if the search did not finish within the timeout
// and nothing else was found.
func checkHistory(ops []Op, options checkOptions) Verdict {
	parts := registerModel.Partition(porcupineOps(ops, options))
	deadline := time.Now().Add(options.timeout)
	results := make([]porcupine.CheckResult, len(parts))
	found := make([]*stuck, len(parts))
	var checks sync.WaitGroup
	for i, part := range parts {
		checks.Add(1)
		go func() {
			defer checks.Done()
			results[i], found[i] = checkKey(part, deadline)
		}()
	}
	checks.Wait()

	verdict := Verdict{Result: porcupine.Ok, parts: map[string][]porcupine.Operation{}}
	for i, part := range parts {
		key := part[0].Input.(modelInput).key
		verdict.parts[key] = part
		switch results[i] {
		case porcupine.Illegal:
			verdict.IllegalKeys = append(verdict.IllegalKeys, key)
			verdict.Stuck = append(verdict.Stuck, *found[i])
		case porcupine.Unknown:
			verdict.Result = porcupine.Unknown
		}
	}
	verdict.Problems = append(checkCounters(ops), checkRefused(ops, options.refusedMayApply)...)
	if len(verdict.IllegalKeys) > 0 || len(verdict.Problems) > 0 {
		verdict.Result = porcupine.Illegal
	}
	return verdict
}

// The most operations of one key that the view of a violation is drawn for.
const maxDrawn = 6000

// writeVisualization writes Porcupine's interactive view of the first key
// that is not linearizable, as a self-contained HTML file: the history of
// the key up to the operation that no order explains, and the longest
// linearizable prefixes Porcupine found. It is skipped, with an error that
// says so, where that part of the history is too long for Porcupine's
// search.
func (v Verdict) writeVisualization(path string) error {
	if len(v.Stuck) == 0 {
		return errors.New("no view: no key's history is not linearizable")
	}
	first := v.Stuck[0]
	var upTo []porcupine.Operation
	for _, op := range v.parts[first.key] {
		if op.Call <= first.at {
			upTo = append(upTo, op)
		}
	}
	if len(upTo) > maxDrawn {
		return fmt.Errorf("no view: the violation comes after %d operations on %s, more than Porcupine is given (%d)", len(upTo), first.key, maxDrawn)
	}
	result, info := porcupine.CheckOperationsVerbose(registerModel, upTo, 30*time.Second)
	switch result {
	case porcupine.Ok:
		return fmt.Errorf("the two checkers disagree: Porcupine finds an order for the operations on %s up to %s", first.key, at(first.at))
	case porcupine.Unknown:
		return fmt.Errorf("no view: Porcupine did not finish with the operations on %s up to %s", first.key, at(first.at))
	}
	if err := porcupine.VisualizePath(registerModel, info, path); err != nil {
		return fmt.Errorf("writing %s: %w", path, err)
	}
	return nil
}
