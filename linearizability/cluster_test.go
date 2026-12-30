package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// fakeOptions are the options of a run against a cluster of fake nodes. The
// output goes to results/test/<name>, where it stays for a look after a
// failure.
func fakeOptions(t *testing.T, name string, nodes int, nodeOptions ...string) options {
	t.Helper()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join("results", "test", name)
	if err := os.RemoveAll(out); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatal(err)
	}
	o := options{
		bin:          bin,
		serverArgs:   nodeOptions,
		out:          out,
		nodes:        nodes,
		nodeThreads:  2,
		nodeArgs:     fakeNodeArgs,
		clusterID:    1,
		duration:     8 * time.Second,
		clients:      6,
		readers:      2,
		keys:         3,
		rate:         300,
		workload:     workloadRegister,
		election:     time.Second,
		clockSkew:    3 * time.Second,
		faultEvery:   time.Second,
		faultFor:     1200 * time.Millisecond,
		opTimeout:    time.Second,
		recovery:     20 * time.Second,
		checkTimeout: 2 * time.Minute,
		seed:         time.Now().UnixNano(),
	}
	if testing.Short() {
		o.duration = 4 * time.Second
	}
	return o
}

// The fake with both safeguards in place stays linearizable under every
// fault the harness has for a cluster, and the cluster serves clients again
// after each run's last fault.
func TestSafeFakeUnderFaults(t *testing.T) {
	cases := []struct {
		nemeses  string
		nodes    int
		workload string
	}{
		{"partition-isolate", 3, workloadRegister},
		{"partition-split", 5, workloadMultiKey},
		{"partition-bridge", 5, workloadRegister},
		{"partition-oneway", 3, workloadCounter},
		{"partition-leader", 3, workloadMultiKey},
		{"partition-flap", 3, workloadCounter},
		{"delay", 3, workloadMultiKey},
		{"kill,pause", 3, workloadRegister},
		{"kill-leader,pause-leader", 3, workloadCounter},
		{"kill-majority", 3, workloadMultiKey},
		{"partition,delay,kill,pause", 5, workloadRegister},
		// The stand-in refuses a start without its data as the server
		// does. It does not say how far its log goes, so `restart-stale`
		// is a kill, a copy and a restart against it.
		{"restart-empty,restart-stale", 3, workloadRegister},
		{"partition-leader,partition-flap,delay,kill-leader,kill-majority,pause-leader,clock-skew", 3, workloadMultiKey},
	}
	for _, c := range cases {
		t.Run(c.nemeses, func(t *testing.T) {
			o := fakeOptions(t, "safe-"+strings.ReplaceAll(c.nemeses, ",", "+"), c.nodes)
			o.nemeses = c.nemeses
			o.workload = c.workload
			if c.workload == workloadMultiKey {
				o.keys = 5
			}
			if status := run(o); status != exitOK {
				t.Fatalf("exit status %d, want %d; see %s", status, exitOK, o.out)
			}

			info, ops, faults, err := readHistory(filepath.Join(o.out, "history.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			if info.Nodes != c.nodes {
				t.Fatalf("the history says %d nodes, want %d", info.Nodes, c.nodes)
			}
			answered, redirected := 0, 0
			for _, op := range ops {
				if op.Node < 1 || op.Node > c.nodes {
					t.Fatalf("an operation without its node: %+v", op)
				}
				switch {
				case op.Outcome == outcomeOK:
					answered++
				case strings.HasPrefix(op.Reply, "-READONLY"):
					redirected++
				}
			}
			// The clients start at random nodes, so some of them have to
			// be sent on before they find the leader.
			if answered < 100 || redirected == 0 {
				t.Fatalf("%d operations answered and %d sent on to another node", answered, redirected)
			}
			if len(faults) < 2 || faults[0].Detail == "" {
				t.Fatalf("faults: %+v", faults)
			}
		})
	}
}

// Every node is started with its own number, ports, peers and directories,
// and can be killed, restarted, paused and continued on its own.
func TestClusterNodes(t *testing.T) {
	o := fakeOptions(t, "nodes", 3)
	servers, err := newCluster(o)
	if err != nil {
		t.Fatal(err)
	}
	defer servers.Close()
	if err := servers.Start(); err != nil {
		t.Fatal(err)
	}
	load := newWorkload(workloadRegister, servers.Endpoints, 1, newHistory(), o.opTimeout, 0)
	if err := load.waitServing(time.Now().Add(o.recovery)); err != nil {
		t.Fatal(err)
	}

	answers := func(node Node) bool { return ping(node.Addr(), 300*time.Millisecond) == nil }
	nodes := servers.Nodes()
	for i, node := range servers.nodes {
		id := i + 1
		if node.ID() != id || !answers(node) {
			t.Fatalf("node %d: number %d, answers PING: %v", id, node.ID(), answers(node))
		}
		// Its peers: every node at its port of the network, the same list
		// on every node, and its own port to listen on.
		var peers, listen string
		for j, arg := range node.args {
			switch arg {
			case "--peers":
				peers = node.args[j+1]
			case "--peer-listen":
				listen = node.args[j+1]
			}
		}
		entries := strings.Split(peers, ",")
		if len(entries) != 3 {
			t.Fatalf("node %d: peers %q", id, peers)
		}
		for j, entry := range entries {
			peer := j + 1
			if want := servers.network.Port(peer); entry != strconv.Itoa(peer)+"="+localAddr(want) {
				t.Fatalf("node %d: peer entry %q, want port %d", id, entry, want)
			}
		}
		if listen != localAddr(servers.network.targets[id]) || listen == localAddr(servers.network.Port(id)) {
			t.Fatalf("node %d: listens on %q", id, listen)
		}
		dir := filepath.Join(o.out, "node-"+strconv.Itoa(id))
		log, err := os.ReadFile(filepath.Join(dir, "server.log"))
		if err != nil || !strings.Contains(string(log), "fake node "+strconv.Itoa(id)+" of 3, 2 threads") {
			t.Fatalf("node %d: log %q, %v", id, log, err)
		}
		// Every node has taken part in an election by now and has written
		// what it must remember into its own directory.
		if _, err := os.Stat(filepath.Join(dir, "data", "state.json")); err != nil {
			t.Fatalf("node %d: %v", id, err)
		}
	}

	if err := nodes[1].Kill(); err != nil {
		t.Fatal(err)
	}
	if answers(nodes[1]) || !answers(nodes[0]) || !answers(nodes[2]) {
		t.Fatal("after the kill of node 2: it answers, or another node does not")
	}
	if err := nodes[1].Start(); err != nil {
		t.Fatal(err)
	}
	if !answers(nodes[1]) {
		t.Fatal("node 2 does not answer after its restart")
	}

	if err := nodes[2].Pause(); err != nil {
		t.Fatal(err)
	}
	if answers(nodes[2]) || !answers(nodes[0]) || !answers(nodes[1]) {
		t.Fatal("after the pause of node 3: it answers, or another node does not")
	}
	if err := nodes[2].Resume(); err != nil {
		t.Fatal(err)
	}
	if ping(nodes[2].Addr(), 5*time.Second) != nil {
		t.Fatal("node 3 does not answer after it was continued")
	}
	if err := load.waitServing(time.Now().Add(o.recovery)); err != nil {
		t.Fatal(err)
	}
}

// A server that has no --peer-listen listens on its own entry of --peers.
// With {own-peers} that entry is the node's own port, the others are ports
// of the network, and the nodes still talk through the network.
func TestClusterNodesOwnPeers(t *testing.T) {
	o := fakeOptions(t, "own-peers", 3)
	o.nodeArgs = "fake-node --port {port} --node-id {id} --peers {own-peers} --cluster-id {cluster} --data-dir {data} --threads {threads} --cluster-state {state}"
	servers, err := newCluster(o)
	if err != nil {
		t.Fatal(err)
	}
	defer servers.Close()
	if err := servers.Start(); err != nil {
		t.Fatal(err)
	}
	load := newWorkload(workloadRegister, servers.Endpoints, 1, newHistory(), o.opTimeout, 0)
	if err := load.waitServing(time.Now().Add(o.recovery)); err != nil {
		t.Fatal(err)
	}
	for _, node := range servers.nodes {
		var peers string
		for j, arg := range node.args {
			if arg == "--peers" {
				peers = node.args[j+1]
			}
			if arg == "--peer-listen" {
				t.Fatalf("node %d was given --peer-listen", node.id)
			}
		}
		for j, entry := range strings.Split(peers, ",") {
			peer := servers.node(j + 1)
			want := peer.peerAddr
			if peer.id == node.id {
				want = node.listen
			}
			if entry != strconv.Itoa(peer.id)+"="+want {
				t.Fatalf("node %d: peer entry %q, want %s", node.id, entry, want)
			}
		}
	}
	// The leader sends its state to the two others, and they answer.
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		busy := 0
		for from := 1; from <= 3; from++ {
			for to := 1; to <= 3; to++ {
				if from != to && servers.network.Delivered(from, to) > 0 {
					busy++
				}
			}
		}
		if busy >= 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("traffic went through the network on %d of the 6 links, want the 4 of the leader at least", busy)
		}
	}
	if err := servers.network.Unusable(); err != nil {
		t.Fatal(err)
	}
}

// scripted plays a fixed sequence of operations and faults against a
// cluster of fake nodes, one operation at a time.
type scripted struct {
	t       *testing.T
	servers *cluster
	load    *workload
	history *History
	key     string
}

func startScripted(t *testing.T, name string, nodeOptions ...string) *scripted {
	t.Helper()
	o := fakeOptions(t, name, 3, nodeOptions...)
	servers, err := newCluster(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(servers.Close)
	if err := servers.Start(); err != nil {
		t.Fatal(err)
	}
	history := newHistory()
	load := newWorkload(workloadRegister, servers.Endpoints, 1, history, o.opTimeout, 0)
	if err := load.waitServing(time.Now().Add(o.recovery)); err != nil {
		t.Fatal(err)
	}
	return &scripted{t: t, servers: servers, load: load, history: history, key: load.keys[0]}
}

// at sends one operation to one node as a client of its own and returns
// how it ended.
func (s *scripted) at(node int, kind, arg string) Op {
	s.t.Helper()
	c, err := dial(s.servers.node(node).addr, time.Second)
	if err != nil {
		s.t.Fatal(err)
	}
	defer c.close()
	op, _ := s.load.invoke(c, s.load.newClientID(), node, Op{Kind: kind, Key: s.key, Arg: arg})
	return op
}

// leaderAmong reads the key at the given nodes in turn until one answers,
// and returns that node and what it read.
func (s *scripted) leaderAmong(nodes ...int) (int, Op) {
	s.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		node := nodes[i%len(nodes)]
		if op := s.at(node, opGet, ""); op.Outcome == outcomeOK {
			return node, op
		}
		time.Sleep(20 * time.Millisecond)
	}
	s.t.Fatalf("none of the nodes %v answered a read", nodes)
	return 0, Op{}
}

// isolate cuts a node off from the others and returns those.
func (s *scripted) isolate(node int) []int {
	var others []int
	for _, other := range s.servers.Nodes() {
		if other.ID() != node {
			others = append(others, other.ID())
			s.servers.network.Cut(node, other.ID())
			s.servers.network.Cut(other.ID(), node)
		}
	}
	return others
}

// A leader that is cut off keeps taking writes, and the others elect a new
// leader that does not have them. It returns whether the steps went as the
// script needs them to; if not, the history says nothing either way.
func ackEarlyScript(s *scripted, unsafe bool) bool {
	leader, _ := s.leaderAmong(1, 2, 3)
	if s.at(leader, opSet, "1").Outcome != outcomeOK {
		return false
	}
	others := s.isolate(leader)
	// In the unsafe mode this write is acknowledged although only the old
	// leader has it. Otherwise it gets no answer.
	lost := s.at(leader, opSet, "2")
	_, read := s.leaderAmong(others...)
	s.servers.network.HealAll()
	if unsafe {
		return lost.Outcome == outcomeOK && read.Reply == "$1"
	}
	return lost.Outcome == outcomeUnknown
}

// A leader that is cut off answers a read from what it has, after the
// others have elected a new leader and that one has taken a write.
func staleReadScript(s *scripted, unsafe bool) bool {
	leader, _ := s.leaderAmong(1, 2, 3)
	if s.at(leader, opSet, "1").Outcome != outcomeOK {
		return false
	}
	others := s.isolate(leader)
	successor, _ := s.leaderAmong(others...)
	if s.at(successor, opSet, "2").Outcome != outcomeOK {
		return false
	}
	// In the unsafe mode the old leader still answers, with the old value.
	// Otherwise it finds that it cannot reach a majority and stays silent.
	stale := s.at(leader, opGet, "")
	s.servers.network.HealAll()
	if unsafe {
		return stale.Outcome == outcomeOK && stale.Reply == "$1"
	}
	return stale.Outcome == outcomeUnknown
}

// Each unsafe mode of the fake produces a history that the checker rejects,
// and the same steps against the safe fake produce one that it accepts.
func TestUnsafeFakeIsRejected(t *testing.T) {
	cases := []struct {
		mode   string
		script func(*scripted, bool) bool
	}{
		{unsafeAckEarly, ackEarlyScript},
		{unsafeStaleRead, staleReadScript},
	}
	for _, c := range cases {
		for _, unsafe := range []bool{true, false} {
			name, want := c.mode+"-safe", porcupine.Ok
			var nodeOptions []string
			if unsafe {
				name, want = c.mode+"-unsafe", porcupine.Illegal
				nodeOptions = []string{"--unsafe", c.mode}
			}
			t.Run(name, func(t *testing.T) {
				// A leader change at the wrong moment (the machine may be
				// busy) spoils the script; it is then played again.
				for attempt := 1; ; attempt++ {
					s := startScripted(t, name, nodeOptions...)
					played := c.script(s, unsafe)
					ops := s.history.Ops()
					s.servers.Close()
					if !played {
						if attempt == 5 {
							t.Fatalf("the script did not play out in %d attempts; last history: %+v", attempt, ops)
						}
						continue
					}
					verdict := checkHistory(ops, checkOptions{timeout: time.Minute})
					if verdict.Result != want {
						t.Fatalf("the checker says %v, want %v; history: %+v", verdict.Result, want, ops)
					}
					if unsafe && !reflect.DeepEqual(verdict.IllegalKeys, []string{s.key}) {
						t.Fatalf("keys named: %v, want %v", verdict.IllegalKeys, s.key)
					}
					return
				}
			})
		}
	}
}
