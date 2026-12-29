package main

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func multi(client int, kind string, keys, args []string, call, ret int64, outcome, reply string) Op {
	return Op{Client: client, Node: 1, Kind: kind, Keys: keys, Args: args, Call: call, Return: ret, Outcome: outcome, Reply: reply}
}

func withTTL(client int, key, arg string, ttl time.Duration, call, ret time.Duration) Op {
	return Op{
		Client: client, Node: 1, Kind: opSetPX, Key: key, Arg: arg, TTL: ttl.Milliseconds(),
		Call: int64(call), Return: int64(ret), Outcome: outcomeOK, Reply: "+OK",
	}
}

func readAt(client int, key string, call, ret time.Duration, reply string) Op {
	return answered(client, opGet, key, "", int64(call), int64(ret), reply)
}

// Commands on several keys are checked key by key, and a refused one must
// have left nothing behind.
func TestMultiKeyHistories(t *testing.T) {
	ab := []string{"a", "b"}
	cases := []struct {
		name string
		ops  []Op
		// Whether the history passes as it is, and with refused commands
		// on several keys taken as possibly applied.
		want, lenient porcupine.CheckResult
		problem       string
	}{
		{
			name: "MSET, MGET and DEL of several keys",
			ops: []Op{
				multi(0, opMSet, ab, []string{"1", "2"}, 0, 1, outcomeOK, "+OK"),
				multi(1, opMGet, []string{"b", "a", "c"}, nil, 2, 3, outcomeOK, "*$2 $1 nil"),
				multi(0, opMDel, []string{"a", "c"}, nil, 4, 5, outcomeOK, ":1"),
				multi(1, opMGet, ab, nil, 6, 7, outcomeOK, "*nil $2"),
				multi(0, opMDel, ab, nil, 8, 9, outcomeOK, ":1"),
				multi(0, opMDel, ab, nil, 10, 11, outcomeOK, ":0"),
			},
			want: porcupine.Ok, lenient: porcupine.Ok,
		},
		{
			name: "one key of an MGET is stale",
			ops: []Op{
				multi(0, opMSet, ab, []string{"1", "2"}, 0, 1, outcomeOK, "+OK"),
				multi(0, opMSet, ab, []string{"3", "4"}, 2, 3, outcomeOK, "+OK"),
				multi(1, opMGet, ab, nil, 4, 5, outcomeOK, "*$3 $2"),
			},
			want: porcupine.Illegal, lenient: porcupine.Illegal,
		},
		{
			name: "a DEL that says it removed every key and did not",
			ops: []Op{
				multi(0, opMSet, ab, []string{"1", "2"}, 0, 1, outcomeOK, "+OK"),
				multi(0, opMDel, ab, nil, 2, 3, outcomeOK, ":2"),
				multi(1, opMGet, ab, nil, 4, 5, outcomeOK, "*nil $2"),
			},
			want: porcupine.Illegal, lenient: porcupine.Illegal,
		},
		{
			name: "an MSET without a reply may be applied to one key only",
			ops: []Op{
				multi(0, opMSet, ab, []string{"1", "2"}, 0, 1, outcomeUnknown, ""),
				multi(1, opMGet, ab, nil, 2, 3, outcomeOK, "*$1 nil"),
			},
			want: porcupine.Ok, lenient: porcupine.Ok,
		},
		{
			name: "a refused MSET was applied to one of its keys",
			ops: []Op{
				multi(0, opMSet, ab, []string{"1", "2"}, 0, 1, outcomeFail, "-TRYAGAIN"),
				multi(1, opMGet, ab, nil, 2, 3, outcomeOK, "*nil $2"),
			},
			want: porcupine.Illegal, lenient: porcupine.Ok,
			problem: "a refused command took effect: mset of b=2",
		},
		{
			name: "an INCR arrives at the value of a refused SET",
			ops: []Op{
				answered(0, opSet, "a", "7", 0, 1, "+OK"),
				refused(1, opSet, "a", "8", 2, 3),
				answered(0, opIncr, "a", "", 4, 5, ":8"),
				answered(1, opGet, "a", "", 6, 7, "$8"),
			},
			want: porcupine.Ok, lenient: porcupine.Ok,
		},
		{
			name: "a refused DEL removed one of its keys",
			ops: []Op{
				multi(0, opMSet, ab, []string{"1", "2"}, 0, 1, outcomeOK, "+OK"),
				multi(0, opMDel, ab, nil, 2, 3, outcomeFail, "-READONLY"),
				multi(1, opMGet, ab, nil, 4, 5, outcomeOK, "*$1 nil"),
			},
			want: porcupine.Illegal, lenient: porcupine.Ok,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			verdict := checkHistory(c.ops, checkOptions{timeout: time.Minute})
			if verdict.Result != c.want {
				t.Fatalf("result %v, want %v", verdict.Result, c.want)
			}
			if (c.problem == "") != (len(verdict.Problems) == 0) ||
				(c.problem != "" && !strings.Contains(verdict.Problems[0], c.problem)) {
				t.Fatalf("problems %q, want %q", verdict.Problems, c.problem)
			}
			lenient := checkHistory(c.ops, checkOptions{timeout: time.Minute, refusedMayApply: true})
			if len(lenient.IllegalKeys) > 0 != (c.lenient == porcupine.Illegal) {
				t.Fatalf("with refused commands taken as possibly applied: illegal keys %v, want %v", lenient.IllegalKeys, c.lenient)
			}
		})
	}
}

// A key that is only incremented and read is a counter, and its numbers are
// bounded by the increments around them.
func TestCounterHistories(t *testing.T) {
	cases := []struct {
		name    string
		ops     []Op
		problem string
	}{
		{
			name: "increments with and without replies",
			ops: []Op{
				answered(0, opIncr, "k", "", 0, 1, ":1"),
				unanswered(1, opIncr, "k", "", 2, 3),
				answered(0, opIncr, "k", "", 4, 5, ":3"),
				refused(2, opIncr, "k", "", 6, 7),
				answered(0, opGet, "k", "", 8, 9, "$3"),
			},
		},
		{
			name: "an acknowledged increment is lost",
			ops: []Op{
				answered(0, opIncr, "k", "", 0, 1, ":1"),
				answered(0, opIncr, "k", "", 2, 3, ":2"),
				answered(1, opGet, "k", "", 4, 5, "$1"),
			},
			problem: "lost increments",
		},
		{
			name: "an increment counts twice",
			ops: []Op{
				answered(0, opIncr, "k", "", 0, 1, ":1"),
				answered(1, opGet, "k", "", 2, 3, "$2"),
			},
			problem: "doubled increments",
		},
		{
			name: "two increments get the same number",
			ops: []Op{
				answered(0, opIncr, "k", "", 0, 3, ":1"),
				answered(1, opIncr, "k", "", 1, 2, ":1"),
			},
			problem: "two increments were answered with 1",
		},
		{
			name: "a key that is also set is no counter",
			ops: []Op{
				answered(0, opSet, "k", "7", 0, 1, "+OK"),
				answered(0, opIncr, "k", "", 2, 3, ":8"),
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			problems := checkCounters(c.ops)
			if (c.problem == "") != (len(problems) == 0) ||
				(c.problem != "" && !strings.Contains(strings.Join(problems, "\n"), c.problem)) {
				t.Fatalf("problems %q, want %q", problems, c.problem)
			}
			verdict := checkHistory(c.ops, checkOptions{timeout: time.Minute})
			if (verdict.Result == porcupine.Illegal) != (c.problem != "") {
				t.Fatalf("result %v with problems %q", verdict.Result, problems)
			}
		})
	}
}

// A value with a time to live may go away by itself, within the bound around
// the end of its time, and does not come back.
func TestExpiryHistories(t *testing.T) {
	const ms = time.Millisecond
	cases := []struct {
		name string
		ops  []Op
		want porcupine.CheckResult
	}{
		{
			name: "there, then gone",
			ops: []Op{
				withTTL(0, "k", "1", 500*ms, 0, 10*ms),
				readAt(1, "k", 100*ms, 110*ms, "$1"),
				readAt(1, "k", 520*ms, 530*ms, replyNil),
				readAt(1, "k", 600*ms, 610*ms, replyNil),
			},
			want: porcupine.Ok,
		},
		{
			name: "gone and back again",
			ops: []Op{
				withTTL(0, "k", "1", 500*ms, 0, 10*ms),
				readAt(1, "k", 520*ms, 530*ms, replyNil),
				readAt(1, "k", 540*ms, 550*ms, "$1"),
			},
			want: porcupine.Illegal,
		},
		{
			name: "gone long before its time",
			ops: []Op{
				withTTL(0, "k", "1", 500*ms, 0, 10*ms),
				readAt(1, "k", 100*ms, 110*ms, replyNil),
			},
			want: porcupine.Illegal,
		},
		{
			name: "there long after its time",
			ops: []Op{
				withTTL(0, "k", "1", 500*ms, 0, 10*ms),
				readAt(1, "k", 900*ms, 910*ms, "$1"),
			},
			want: porcupine.Illegal,
		},
		{
			name: "within the bound on both sides",
			ops: []Op{
				withTTL(0, "k", "1", 500*ms, 0, 10*ms),
				readAt(1, "k", 590*ms, 600*ms, "$1"),
				withTTL(0, "k", "2", 500*ms, 1000*ms, 1010*ms),
				readAt(1, "k", 1400*ms, 1410*ms, replyNil),
			},
			want: porcupine.Ok,
		},
		{
			name: "a value written over one with a time to live stays",
			ops: []Op{
				withTTL(0, "k", "1", 100*ms, 0, 10*ms),
				answered(0, opSet, "k", "2", int64(20*ms), int64(30*ms), "+OK"),
				readAt(1, "k", 900*ms, 910*ms, "$2"),
				answered(0, opDel, "k", "", int64(920*ms), int64(930*ms), ":1"),
			},
			want: porcupine.Ok,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			verdict := checkHistory(c.ops, checkOptions{timeout: time.Minute, clockBound: 100 * ms})
			if verdict.Result != c.want {
				t.Fatalf("result %v, want %v", verdict.Result, c.want)
			}
		})
	}
}

// Dozens of operations without a reply on one key do not make the search
// long: those that are alike are tried in one order only.
func TestManyUnansweredOperations(t *testing.T) {
	var counter, values []Op
	for i := int64(0); i < 60; i++ {
		counter = append(counter, unanswered(int(i), opIncr, "k", "", i, i+1))
		values = append(values,
			unanswered(int(i), opSet, "k", strconv.FormatInt(1000+i, 10), i, i+1),
			unanswered(100+int(i), opDel, "k", "", i, i+1))
	}
	// 17 of the increments took effect before the read, 5 more after it.
	counter = append(counter,
		answered(100, opGet, "k", "", 200, 201, "$17"),
		answered(100, opIncr, "k", "", 202, 203, ":18"),
		answered(100, opGet, "k", "", 300, 301, "$23"))
	// One of the values was read, then the key was gone, then it was there.
	values = append(values,
		answered(200, opGet, "k", "", 200, 201, "$1042"),
		answered(200, opGet, "k", "", 202, 203, replyNil),
		multi(200, opMDel, []string{"k", "other"}, nil, 204, 205, outcomeOK, ":1"),
		answered(200, opGet, "k", "", 206, 207, replyNil))
	for name, ops := range map[string][]Op{"increments": counter, "values": values} {
		started := time.Now()
		if verdict := checkHistory(ops, checkOptions{timeout: 20 * time.Second}); verdict.Result != porcupine.Ok {
			t.Fatalf("%s: result %v after %v, problems %q", name, verdict.Result, time.Since(started), verdict.Problems)
		}
	}
	// What cannot be explained is still found.
	counter = append(counter, answered(100, opGet, "k", "", 400, 401, "$62"))
	values = append(values, answered(200, opGet, "k", "", 400, 401, "$999"))
	for name, ops := range map[string][]Op{"increments": counter, "values": values} {
		if verdict := checkHistory(ops, checkOptions{timeout: 20 * time.Second}); verdict.Result != porcupine.Illegal {
			t.Fatalf("%s: result %v, want %v", name, verdict.Result, porcupine.Illegal)
		}
	}
}
