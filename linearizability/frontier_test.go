package main

import (
	"math/rand"
	"strconv"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// randomHistory makes up a history of one key: operations that take effect
// one after the other on a register, with times around the moment each took
// effect, so that they overlap. Some get no reply, with or without having
// taken effect, some are refused, a value with a time to live goes away
// sooner or later, and now and then a reply is changed into another one,
// which may or may not leave the history linearizable.
func randomHistory(rng *rand.Rand) []Op {
	var ops []Op
	present, value, volatile := false, "", false
	next := 100
	spread := int64(1 + rng.Intn(40))
	for i, count := 0, 5+rng.Intn(40); i < count; i++ {
		now := int64(i+1) * 10
		op := Op{Client: i, Key: "k", Call: now - rng.Int63n(spread), Return: now + 1 + rng.Int63n(spread), Outcome: outcomeOK}
		if volatile && rng.Intn(6) == 0 {
			present, volatile = false, false
		}
		kind := []string{opGet, opGet, opSet, opSetNX, opSetPX, opIncr, opDel}[rng.Intn(7)]
		op.Kind = kind
		applied := true
		switch roll := rng.Intn(10); {
		case roll == 0 && kind != opGet:
			op.Outcome, op.Reply = outcomeFail, "-TRYAGAIN"
			applied = false
		case roll <= 2:
			op.Outcome = outcomeUnknown
			applied = rng.Intn(2) == 0
		}
		if kind == opSet || kind == opSetNX || kind == opSetPX {
			// As far apart as the values of the workload are.
			next++
			op.Arg = strconv.Itoa(next * valueStep)
		}
		if kind == opSetPX {
			op.TTL = int64(1 + rng.Intn(3))
		}
		if applied {
			switch kind {
			case opGet:
				op.Reply = replyNil
				if present {
					op.Reply = "$" + value
				}
			case opSet, opSetPX:
				present, value, volatile = true, op.Arg, kind == opSetPX
				op.Reply = "+OK"
			case opSetNX:
				op.Reply = replyNil
				if !present {
					present, value, volatile = true, op.Arg, false
					op.Reply = "+OK"
				}
			case opIncr:
				n := 0
				if present {
					n, _ = strconv.Atoi(value)
				}
				present, value = true, strconv.Itoa(n+1)
				op.Reply = ":" + value
			case opDel:
				op.Reply = ":0"
				if present {
					op.Reply = ":1"
				}
				present, volatile = false, false
			}
		}
		if op.Outcome == outcomeUnknown {
			op.Reply = ""
		}
		ops = append(ops, op)
	}
	if rng.Intn(3) == 0 {
		// A reply that some other state would have given.
		for tries := 0; tries < 20; tries++ {
			op := &ops[rng.Intn(len(ops))]
			if op.Outcome != outcomeOK {
				continue
			}
			switch op.Kind {
			case opGet:
				op.Reply = []string{
					replyNil,
					"$" + strconv.Itoa((100+rng.Intn(20))*valueStep+rng.Intn(3)),
					"$" + strconv.Itoa(1+rng.Intn(3)),
				}[rng.Intn(3)]
			case opIncr:
				op.Reply = []string{
					":" + strconv.Itoa(1+rng.Intn(3)),
					":" + strconv.Itoa((100+rng.Intn(20))*valueStep+1+rng.Intn(2)),
				}[rng.Intn(2)]
			case opDel:
				op.Reply = []string{":0", ":1"}[rng.Intn(2)]
			case opSetNX:
				op.Reply = []string{replyNil, "+OK"}[rng.Intn(2)]
			default:
				continue
			}
			break
		}
	}
	return ops
}

// The checker of this test and Porcupine give the same verdict on histories
// made up at random, linearizable or not.
func TestCheckersAgree(t *testing.T) {
	histories := 4000
	if testing.Short() {
		histories = 500
	}
	rng := rand.New(rand.NewSource(1))
	verdicts := map[porcupine.CheckResult]int{}
	for i := 0; i < histories; i++ {
		ops := randomHistory(rng)
		options := checkOptions{timeout: time.Minute, clockBound: time.Duration(rng.Intn(30)), refusedMayApply: rng.Intn(2) == 0}
		for _, part := range registerModel.Partition(porcupineOps(ops, options)) {
			want := porcupine.CheckOperations(registerModel, part)
			result := porcupine.Ok
			if !want {
				result = porcupine.Illegal
			}
			got, found := checkKey(part, time.Now().Add(time.Minute))
			if got != result || (got == porcupine.Illegal) != (found != nil) {
				t.Fatalf("history %d: %v (%v), and Porcupine says linearizable: %v\n%+v", i, got, found, want, ops)
			}
			verdicts[got]++
		}
	}
	// Both kinds of history have to come up for the comparison to say
	// anything.
	if verdicts[porcupine.Ok] < histories/10 || verdicts[porcupine.Illegal] < histories/10 {
		t.Fatalf("verdicts %v of %d histories", verdicts, histories)
	}
	t.Logf("verdicts: %v", verdicts)
}
