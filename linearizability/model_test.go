package main

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// Shorthands for building histories by hand. Times are in arbitrary units.
func answered(client int, kind, key, arg string, call, ret int64, reply string) Op {
	return Op{Client: client, Kind: kind, Key: key, Arg: arg, Call: call, Return: ret, Outcome: outcomeOK, Reply: reply}
}

func unanswered(client int, kind, key, arg string, call, ret int64) Op {
	return Op{Client: client, Kind: kind, Key: key, Arg: arg, Call: call, Return: ret, Outcome: outcomeUnknown, Error: "i/o timeout"}
}

func refused(client int, kind, key, arg string, call, ret int64) Op {
	return Op{Client: client, Kind: kind, Key: key, Arg: arg, Call: call, Return: ret, Outcome: outcomeFail, Reply: "-OOM"}
}

func TestChecker(t *testing.T) {
	cases := []struct {
		name    string
		ops     []Op
		want    porcupine.CheckResult
		illegal []string
	}{
		{
			name: "one client, every command",
			ops: []Op{
				answered(0, opGet, "k", "", 0, 1, replyNil),
				answered(0, opSetNX, "k", "5", 2, 3, "+OK"),
				answered(0, opSetNX, "k", "6", 4, 5, replyNil),
				answered(0, opIncr, "k", "", 6, 7, ":6"),
				answered(0, opGet, "k", "", 8, 9, "$6"),
				answered(0, opDel, "k", "", 10, 11, ":1"),
				answered(0, opDel, "k", "", 12, 13, ":0"),
				answered(0, opIncr, "k", "", 14, 15, ":1"),
				answered(0, opSet, "k", "9", 16, 17, "+OK"),
				answered(0, opGet, "k", "", 18, 19, "$9"),
			},
			want: porcupine.Ok,
		},
		{
			name: "a read during a write may see either value",
			ops: []Op{
				answered(0, opSet, "k", "1", 0, 1, "+OK"),
				answered(0, opSet, "k", "2", 2, 10, "+OK"),
				answered(1, opGet, "k", "", 3, 4, "$2"),
				answered(2, opGet, "k", "", 5, 6, "$2"),
			},
			want: porcupine.Ok,
		},
		{
			// The second read begins after the first one ended, so once the
			// new value was seen the old one must not come back.
			name: "a read goes back in time",
			ops: []Op{
				answered(0, opSet, "k", "1", 0, 1, "+OK"),
				answered(0, opSet, "k", "2", 2, 10, "+OK"),
				answered(1, opGet, "k", "", 3, 4, "$2"),
				answered(2, opGet, "k", "", 5, 6, "$1"),
			},
			want:    porcupine.Illegal,
			illegal: []string{"k"},
		},
		{
			name: "a stale read",
			ops: []Op{
				answered(0, opSet, "k", "1", 0, 1, "+OK"),
				answered(1, opSet, "k", "2", 2, 3, "+OK"),
				answered(0, opGet, "k", "", 4, 5, "$1"),
			},
			want:    porcupine.Illegal,
			illegal: []string{"k"},
		},
		{
			// What a server that keeps nothing across a restart produces.
			name: "an acknowledged write is lost",
			ops: []Op{
				answered(0, opSet, "k", "1", 0, 1, "+OK"),
				answered(1, opGet, "k", "", 2, 3, replyNil),
			},
			want:    porcupine.Illegal,
			illegal: []string{"k"},
		},
		{
			name: "two counter increments get the same number",
			ops: []Op{
				answered(0, opIncr, "k", "", 0, 3, ":1"),
				answered(1, opIncr, "k", "", 1, 2, ":1"),
			},
			want:    porcupine.Illegal,
			illegal: []string{"k"},
		},
		{
			name: "two clients both win SET NX",
			ops: []Op{
				answered(0, opSetNX, "k", "1", 0, 3, "+OK"),
				answered(1, opSetNX, "k", "2", 1, 2, "+OK"),
			},
			want:    porcupine.Illegal,
			illegal: []string{"k"},
		},
		{
			name: "a write without a reply that took effect",
			ops: []Op{
				answered(0, opSet, "k", "1", 0, 1, "+OK"),
				unanswered(1, opSet, "k", "2", 2, 3),
				answered(0, opGet, "k", "", 4, 5, "$2"),
			},
			want: porcupine.Ok,
		},
		{
			name: "a write without a reply that never took effect",
			ops: []Op{
				answered(0, opSet, "k", "1", 0, 1, "+OK"),
				unanswered(1, opSet, "k", "2", 2, 3),
				answered(0, opGet, "k", "", 4, 5, "$1"),
				answered(0, opGet, "k", "", 6, 7, "$1"),
			},
			want: porcupine.Ok,
		},
		{
			// The client gave up at time 3, and the server executed the
			// command much later.
			name: "a write without a reply that took effect late",
			ops: []Op{
				answered(0, opSet, "k", "1", 0, 1, "+OK"),
				unanswered(1, opDel, "k", "", 2, 3),
				answered(0, opGet, "k", "", 4, 5, "$1"),
				answered(0, opGet, "k", "", 6, 7, replyNil),
			},
			want: porcupine.Ok,
		},
		{
			name: "a write without a reply cannot take effect before it was sent",
			ops: []Op{
				answered(0, opSet, "k", "1", 0, 1, "+OK"),
				answered(0, opGet, "k", "", 2, 3, "$2"),
				unanswered(1, opSet, "k", "2", 4, 5),
			},
			want:    porcupine.Illegal,
			illegal: []string{"k"},
		},
		{
			name: "a write without a reply takes effect at most once",
			ops: []Op{
				unanswered(1, opIncr, "k", "", 0, 1),
				answered(0, opGet, "k", "", 2, 3, "$2"),
			},
			want:    porcupine.Illegal,
			illegal: []string{"k"},
		},
		{
			name: "a refused write has no effect",
			ops: []Op{
				answered(0, opSet, "k", "1", 0, 1, "+OK"),
				refused(0, opSet, "k", "2", 2, 3),
				answered(0, opGet, "k", "", 4, 5, "$2"),
			},
			want:    porcupine.Illegal,
			illegal: []string{"k"},
		},
		{
			name: "a read without a reply is ignored",
			ops: []Op{
				answered(0, opSet, "k", "1", 0, 1, "+OK"),
				unanswered(1, opGet, "k", "", 2, 3),
				answered(0, opGet, "k", "", 4, 5, "$1"),
			},
			want: porcupine.Ok,
		},
		{
			name: "keys are checked apart and the bad ones are named",
			ops: []Op{
				answered(0, opSet, "a", "1", 0, 1, "+OK"),
				answered(1, opSet, "b", "1", 0, 1, "+OK"),
				answered(2, opSet, "c", "1", 0, 1, "+OK"),
				answered(0, opGet, "a", "", 2, 3, "$1"),
				answered(1, opGet, "b", "", 2, 3, replyNil),
				answered(2, opGet, "c", "", 2, 3, "$7"),
			},
			want:    porcupine.Illegal,
			illegal: []string{"b", "c"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			verdict := checkHistory(c.ops, checkOptions{timeout: time.Minute})
			if verdict.Result != c.want {
				t.Fatalf("result %v, want %v", verdict.Result, c.want)
			}
			if !reflect.DeepEqual(verdict.IllegalKeys, c.illegal) {
				t.Fatalf("illegal keys %v, want %v", verdict.IllegalKeys, c.illegal)
			}
		})
	}
}

// A violation can be written out as a view, and a history survives the trip
// through a file with the verdict unchanged.
func TestHistoryFileAndVisualization(t *testing.T) {
	ops := []Op{
		answered(0, opSet, "k", "1", 10, 20, "+OK"),
		unanswered(1, opIncr, "k", "", 25, 30),
		refused(2, opSet, "k", "3", 31, 32),
		answered(3, opGet, "k", "", 40, 50, replyNil),
	}
	faults := []Fault{{Nemesis: "pause", Action: "inject", At: 22}, {Nemesis: "pause", Action: "heal", At: 35, Error: "failed"}}
	run := RunInfo{Seed: 7, Clients: 4, Keys: 1, Nemeses: []string{"pause"}}

	dir := t.TempDir()
	path := filepath.Join(dir, "history.jsonl")
	if err := writeHistory(path, run, ops, faults); err != nil {
		t.Fatal(err)
	}
	gotRun, gotOps, gotFaults, err := readHistory(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotRun, run) || !reflect.DeepEqual(gotOps, ops) || !reflect.DeepEqual(gotFaults, faults) {
		t.Fatalf("read back\n%+v\n%+v\n%+v\nwant\n%+v\n%+v\n%+v", gotRun, gotOps, gotFaults, run, ops, faults)
	}

	verdict := checkHistory(gotOps, checkOptions{timeout: time.Minute})
	if verdict.Result != porcupine.Illegal {
		t.Fatalf("result %v, want %v", verdict.Result, porcupine.Illegal)
	}
	if err := verdict.writeVisualization(filepath.Join(dir, "violation.html")); err != nil {
		t.Fatal(err)
	}
}
