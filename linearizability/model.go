package main

import (
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/anishathalye/porcupine"
)

// The model: every key is a register that is either absent or holds a string,
// and the keys are independent of each other, so the history is checked one
// key at a time.

type modelInput struct {
	kind string
	key  string
	arg  string
}

type modelOutput struct {
	// No reply arrived: the command may or may not have taken effect, and
	// whatever it would have replied is acceptable.
	unknown bool
	reply   string
}

type register struct {
	present bool
	value   string
}

func (r register) String() string {
	if !r.present {
		return "(absent)"
	}
	return strconv.Quote(r.value)
}

// stepRegister applies one command to a register. It returns whether the
// reply is the one the command gives in that state, and the state after it.
func stepRegister(state register, in modelInput, out modelOutput) (bool, register) {
	switch in.kind {
	case opGet:
		want := replyNil
		if state.present {
			want = "$" + state.value
		}
		return out.unknown || out.reply == want, state
	case opSet:
		return out.unknown || out.reply == "+OK", register{present: true, value: in.arg}
	case opSetNX:
		if state.present {
			return out.unknown || out.reply == replyNil, state
		}
		return out.unknown || out.reply == "+OK", register{present: true, value: in.arg}
	case opIncr:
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
		return out.unknown || out.reply == ":"+strconv.FormatInt(n, 10),
			register{present: true, value: strconv.FormatInt(n, 10)}
	case opDel:
		want := ":0"
		if state.present {
			want = ":1"
		}
		return out.unknown || out.reply == want, register{}
	}
	return false, state
}

func describeOperation(in modelInput, out modelOutput) string {
	command := map[string]string{opGet: "GET", opSet: "SET", opSetNX: "SET NX", opIncr: "INCR", opDel: "DEL"}[in.kind]
	text := command + " " + in.key
	if in.arg != "" {
		text += " " + in.arg
	}
	if out.unknown {
		return text + " -> ?"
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
func porcupineOps(ops []Op) []porcupine.Operation {
	end := int64(0)
	for _, op := range ops {
		end = max(end, op.Call, op.Return)
	}
	end++

	out := make([]porcupine.Operation, 0, len(ops))
	for _, op := range ops {
		checked := porcupine.Operation{
			ClientId: op.Client,
			Input:    modelInput{kind: op.Kind, key: op.Key, arg: op.Arg},
			Call:     op.Call,
		}
		switch op.Outcome {
		case outcomeOK:
			checked.Output = modelOutput{reply: op.Reply}
			checked.Return = op.Return
		case outcomeUnknown:
			if op.Kind == opGet {
				continue
			}
			checked.Output = modelOutput{unknown: true}
			checked.Return = end
		default:
			continue
		}
		out = append(out, checked)
	}
	return out
}

// Verdict is the result of checking a history.
type Verdict struct {
	Result porcupine.CheckResult
	// The keys whose histories are not linearizable.
	IllegalKeys []string
	info        porcupine.LinearizationInfo
}

// checkHistory checks every key's history against the register model. The
// result is porcupine.Unknown if the search did not finish within the timeout.
func checkHistory(ops []Op, timeout time.Duration) Verdict {
	checked := porcupineOps(ops)
	result, info := porcupine.CheckOperationsVerbose(registerModel, checked, timeout)
	verdict := Verdict{Result: result, info: info}
	if result == porcupine.Illegal {
		for _, part := range registerModel.Partition(checked) {
			if porcupine.CheckOperationsTimeout(registerModel, part, timeout) == porcupine.Illegal {
				verdict.IllegalKeys = append(verdict.IllegalKeys, part[0].Input.(modelInput).key)
			}
		}
	}
	return verdict
}

// writeVisualization writes Porcupine's interactive view of the history and of
// the longest linearizable prefixes it found, as a self-contained HTML file.
func (v Verdict) writeVisualization(path string) error {
	if err := porcupine.VisualizePath(registerModel, v.info, path); err != nil {
		return fmt.Errorf("writing %s: %w", path, err)
	}
	return nil
}
