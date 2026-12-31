package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"
)

// The commands the workloads issue. The first six touch exactly one key; the
// last three name several keys, which can be on different shards.
const (
	opGet   = "get"   // GET key
	opSet   = "set"   // SET key arg
	opSetNX = "setnx" // SET key arg NX
	opSetPX = "setpx" // SET key arg PX ttl
	opIncr  = "incr"  // INCR key
	opDel   = "del"   // DEL key
	opMGet  = "mget"  // MGET key [key ...]
	opMSet  = "mset"  // MSET key arg [key arg ...]
	opMDel  = "mdel"  // DEL key [key ...]
)

// multiKey reports whether the kind of operation names several keys.
func multiKey(kind string) bool {
	return kind == opMGet || kind == opMSet || kind == opMDel
}

// How an operation ended, as far as the client can tell.
const (
	// The server answered with a value, an integer or OK.
	outcomeOK = "ok"
	// The server answered with an error reply: the command had no effect.
	outcomeFail = "fail"
	// No answer arrived (timeout, connection closed or reset). The command
	// may have taken effect, may still take effect later, or never will.
	outcomeUnknown = "unknown"
)

// Replies are kept in a short text form that says what kind of RESP value
// arrived:
//
//	nil       a null bulk string
//	$text     a bulk string
//	+text     a simple string
//	:number   an integer
//	-text     an error
//	*a b c    an array, its elements in the forms above, separated by blanks
const replyNil = "nil"

// Op is one operation of one client: the command, the times at which it was
// sent and at which its reply arrived, and the reply.
type Op struct {
	// Client names the logical client. A client whose operation ends with an
	// unknown outcome continues under a new number, because that operation
	// may still be in progress.
	Client int `json:"client"`
	// Node is the number of the node the command was sent to, which is the
	// one that answered if there is a reply.
	Node int    `json:"node"`
	Kind string `json:"op"`
	// The key and the value written of a command on one key.
	Key string `json:"key,omitempty"`
	Arg string `json:"arg,omitempty"`
	// The keys of a command on several keys, and for MSET the value written
	// to each.
	Keys []string `json:"keys,omitempty"`
	Args []string `json:"args,omitempty"`
	// The time to live of SET ... PX, in milliseconds.
	TTL int64 `json:"ttl_ms,omitempty"`
	// Nanoseconds since the start of the run, on the harness's monotonic
	// clock. Call is taken before the command is sent and Return after the
	// reply was read; for an unknown outcome Return is the time at which the
	// client gave up.
	Call    int64  `json:"call_ns"`
	Return  int64  `json:"return_ns"`
	Outcome string `json:"outcome"`
	Reply   string `json:"reply,omitempty"`
	Error   string `json:"error,omitempty"`
}

// Fault is one action of a nemesis.
type Fault struct {
	Nemesis string `json:"nemesis"`
	// "inject" or "heal", or "step" for something a fault does in between.
	Action string `json:"action"`
	// What the fault hit, for example which node or which links.
	Detail string `json:"detail,omitempty"`
	At     int64  `json:"at_ns"`
	Error  string `json:"error,omitempty"`
	// The number of a node whose removal from the cluster was acknowledged
	// at this time: from here on the node must not serve.
	Removed int `json:"removed,omitempty"`
}

// RunInfo describes the run a history comes from.
type RunInfo struct {
	Seed     int64  `json:"seed"`
	Workload string `json:"workload,omitempty"`
	Clients  int    `json:"clients"`
	Readers  int    `json:"readers"`
	Keys     int    `json:"keys"`
	Nodes    int    `json:"nodes"`
	// Threads of every node of a cluster.
	NodeThreads int      `json:"node_threads,omitempty"`
	Nemeses     []string `json:"nemeses"`
	// How far the time at which a key with a time to live goes away may be
	// from the time the test program expects, in milliseconds (see
	// model.go).
	ClockBoundMs int64    `json:"clock_bound_ms,omitempty"`
	Server       string   `json:"server,omitempty"`
	ServerArgs   []string `json:"server_args,omitempty"`
}

// A history file holds one JSON object per line: first the run, then
// operations and faults ordered by time. Every line has a "type" that says
// which of the three it is.
type runRecord struct {
	Type string `json:"type"`
	RunInfo
}

type opRecord struct {
	Type string `json:"type"`
	Op
}

type faultRecord struct {
	Type string `json:"type"`
	Fault
}

// History collects operations and faults from concurrent goroutines.
type History struct {
	start time.Time

	mu     sync.Mutex
	ops    []Op
	faults []Fault
}

func newHistory() *History {
	return &History{start: time.Now()}
}

// Now is the time since the start of the run in nanoseconds. time.Since uses
// the monotonic clock, so steps of the wall clock do not disturb the order.
func (h *History) Now() int64 {
	return int64(time.Since(h.start))
}

func (h *History) AddOp(op Op) {
	h.mu.Lock()
	h.ops = append(h.ops, op)
	h.mu.Unlock()
}

func (h *History) AddFault(nemesis, action, detail string, err error) {
	fault := Fault{Nemesis: nemesis, Action: action, Detail: detail, At: h.Now()}
	if err != nil {
		fault.Error = err.Error()
	}
	h.mu.Lock()
	h.faults = append(h.faults, fault)
	h.mu.Unlock()
}

// AddRemoval records that the removal of a node from the cluster was
// acknowledged, and returns the time it is recorded with.
func (h *History) AddRemoval(node int) int64 {
	fault := Fault{Nemesis: "membership", Action: "step", Detail: fmt.Sprintf("the removal of node %d is acknowledged", node), At: h.Now(), Removed: node}
	h.mu.Lock()
	h.faults = append(h.faults, fault)
	h.mu.Unlock()
	return fault.At
}

// removals returns the nodes whose removal the faults record, and when.
func removals(faults []Fault) map[int]int64 {
	removed := map[int]int64{}
	for _, fault := range faults {
		if fault.Removed != 0 {
			removed[fault.Removed] = fault.At
		}
	}
	return removed
}

// Ops returns the operations recorded so far, ordered by invocation.
func (h *History) Ops() []Op {
	h.mu.Lock()
	ops := append([]Op(nil), h.ops...)
	h.mu.Unlock()
	sort.SliceStable(ops, func(i, j int) bool { return ops[i].Call < ops[j].Call })
	return ops
}

func (h *History) Faults() []Fault {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]Fault(nil), h.faults...)
}

// writeHistory writes a history file.
func writeHistory(path string, run RunInfo, ops []Op, faults []Fault) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	out := bufio.NewWriter(file)
	enc := json.NewEncoder(out)
	if err := enc.Encode(runRecord{"run", run}); err != nil {
		file.Close()
		return err
	}
	// Merge the two lists by time.
	f := 0
	for i := range ops {
		for ; f < len(faults) && faults[f].At <= ops[i].Call; f++ {
			if err := enc.Encode(faultRecord{"fault", faults[f]}); err != nil {
				file.Close()
				return err
			}
		}
		if err := enc.Encode(opRecord{"op", ops[i]}); err != nil {
			file.Close()
			return err
		}
	}
	for ; f < len(faults); f++ {
		if err := enc.Encode(faultRecord{"fault", faults[f]}); err != nil {
			file.Close()
			return err
		}
	}
	if err := out.Flush(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

// readHistory reads a file written by writeHistory.
func readHistory(path string) (RunInfo, []Op, []Fault, error) {
	var run RunInfo
	var ops []Op
	var faults []Fault
	file, err := os.Open(path)
	if err != nil {
		return run, nil, nil, err
	}
	defer file.Close()
	lines := bufio.NewScanner(file)
	lines.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for n := 1; lines.Scan(); n++ {
		if len(lines.Bytes()) == 0 {
			continue
		}
		var kind struct {
			Type string `json:"type"`
		}
		err := json.Unmarshal(lines.Bytes(), &kind)
		switch {
		case err != nil:
		case kind.Type == "run":
			err = json.Unmarshal(lines.Bytes(), &run)
		case kind.Type == "op":
			var op Op
			err = json.Unmarshal(lines.Bytes(), &op)
			ops = append(ops, op)
		case kind.Type == "fault":
			var fault Fault
			err = json.Unmarshal(lines.Bytes(), &fault)
			faults = append(faults, fault)
		default:
			err = fmt.Errorf("unknown record type %q", kind.Type)
		}
		if err != nil {
			return run, nil, nil, fmt.Errorf("%s:%d: %w", path, n, err)
		}
	}
	return run, ops, faults, lines.Err()
}
