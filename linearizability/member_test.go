package main

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func TestParseMembers(t *testing.T) {
	table, err := parseMembers("*$epoch=5 highest_id=4 leader=2 " +
		"$id=1 addr=127.0.0.1:7000 role=voter shards=2/2 connected=1 behind=0 " +
		"$id=2 addr=127.0.0.1:7010 role=voter shards=2/2 connected=1 behind=0 " +
		"$id=4 addr=127.0.0.1:7030 role=learner shards=1/2 connected=0 behind=5210 later=1")
	if err != nil {
		t.Fatal(err)
	}
	if table.epoch != 5 || table.highest != 4 || table.leader != 2 || len(table.members) != 3 {
		t.Fatalf("table: %+v", table)
	}
	if got := table.roles(); got != "1=voter 2=voter 4=learner" {
		t.Fatalf("roles: %q", got)
	}
	want := memberLine{id: 4, addr: "127.0.0.1:7030", role: "learner", in: 1, of: 2, behind: 5210}
	if line := table.line(4); line == nil || *line != want {
		t.Fatalf("line of node 4: %+v, want %+v", line, want)
	}
	if table.line(3) != nil {
		t.Fatal("a line for node 3, which is no member")
	}
	// A node that does not lead does not say how far the others are.
	table, err = parseMembers("*$epoch=0 highest_id=3 leader=0 $id=1 addr=127.0.0.1:7000 role=voter shards=2/2 connected=1")
	if err != nil || table.line(1).behind != -1 || !table.line(1).connected {
		t.Fatalf("table: %+v, %v", table, err)
	}
	for _, reply := range []string{"-ERR unknown command 'MEMBER'", "+OK", "*$epoch=1 $addr=127.0.0.1:1", "*$id=1 role=voter"} {
		if table, err := parseMembers(reply); err == nil {
			t.Fatalf("%q was read as %+v", reply, table)
		}
	}
}

// A reply that is no error from a node after its removal was acknowledged is
// a problem, whatever it says; one before that time, an error, and no reply
// are none.
func TestCheckRemoved(t *testing.T) {
	removed := map[int]int64{3: 1000}
	ok := []Op{
		{Client: 0, Node: 1, Kind: opSet, Key: "k", Arg: "1", Call: 100, Return: 200, Outcome: outcomeOK, Reply: "+OK"},
		{Client: 1, Node: 3, Kind: opGet, Key: "k", Call: 900, Return: 1100, Outcome: outcomeOK, Reply: "$1"},
		{Client: 2, Node: 3, Kind: opGet, Key: "k", Call: 1200, Return: 1300, Outcome: outcomeFail, Reply: "-READONLY"},
		{Client: 3, Node: 3, Kind: opSet, Key: "k", Arg: "2", Call: 1200, Return: 1300, Outcome: outcomeUnknown, Error: "EOF"},
		{Client: 4, Node: 1, Kind: opGet, Key: "k", Call: 1400, Return: 1500, Outcome: outcomeOK, Reply: "$1"},
	}
	if problems := checkRemoved(ok, removed); len(problems) != 0 {
		t.Fatalf("problems: %v", problems)
	}
	if problems := checkRemoved(ok, nil); len(problems) != 0 {
		t.Fatalf("problems without a removal: %v", problems)
	}
	served := append(ok, Op{Client: 5, Node: 3, Kind: opGet, Key: "k", Call: 1600, Return: 1700, Outcome: outcomeOK, Reply: "$1"})
	problems := checkRemoved(served, removed)
	if len(problems) != 1 || !strings.Contains(problems[0], "node 3") || !strings.Contains(problems[0], "client 5") {
		t.Fatalf("problems: %v", problems)
	}
	// The read is one that a single register explains, so only this check
	// finds it.
	verdict := checkHistory(served, checkOptions{timeout: time.Minute, removed: removed})
	if verdict.Result != porcupine.Illegal || len(verdict.IllegalKeys) != 0 || len(verdict.Problems) != 1 {
		t.Fatalf("verdict: %+v", verdict)
	}
	if verdict := checkHistory(served, checkOptions{timeout: time.Minute}); verdict.Result != porcupine.Ok {
		t.Fatalf("verdict without the removal: %+v", verdict)
	}
	// The removals of a history file are those of its faults.
	faults := []Fault{{Nemesis: "membership", Action: "inject", At: 5}, {Nemesis: "membership", Action: "step", At: 1000, Removed: 3}}
	if got := removals(faults); len(got) != 1 || got[3] != 1000 {
		t.Fatalf("removals: %v", got)
	}
}

// The network tells the node that dials from the handshake, and a handshake
// it does not know makes the run unusable.
func TestNetworkHandshake(t *testing.T) {
	if node, err := helloNode(newHello(7)); err != nil || node != 7 {
		t.Fatalf("node %d, %v", node, err)
	}
	other := newHello(7)
	other[8] = helloVersion + 1
	bad := append([]byte("NOTAPEER"), make([]byte, helloLen-8)...)
	for _, hello := range [][]byte{other, bad, newHello(0)} {
		if node, err := helloNode(hello); err == nil {
			t.Fatalf("%q was read as node %d", hello[:12], node)
		}
	}

	network, _ := startEchoNetwork(t, 2, 1)
	c := connect(t, network, 1, 2, 0)
	c.send(t, "known")
	c.expect(t, "2.0:known", arrives)
	// A connection that ends before it has said who it is, is a node that
	// was ended; nothing is wrong with the network.
	short, err := net.DialTimeout("tcp", localAddr(network.Port(2)), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = short.Write([]byte("SCDB"))
	short.Close()
	time.Sleep(silence)
	if err := network.Unusable(); err != nil {
		t.Fatal(err)
	}
	raw, err := net.DialTimeout("tcp", localAddr(network.Port(2)), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := raw.Write(other); err != nil {
		t.Fatal(err)
	}
	_ = raw.SetReadDeadline(time.Now().Add(arrives))
	if _, err := raw.Read(make([]byte, 1)); err == nil {
		t.Fatal("a connection with an unknown handshake was carried")
	}
	if err := network.Unusable(); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("version %d", helloVersion+1)) {
		t.Fatalf("the network after an unknown handshake: %v", err)
	}
}

// member sends one MEMBER command to a node and returns the reply, or what
// went wrong in brackets.
func (s *scripted) member(node int, args ...string) string {
	reply, err := memberDo(s.servers.node(node).addr, memberTimeout, args...)
	if err != nil {
		return "(" + err.Error() + ")"
	}
	return reply
}

// expect sends a MEMBER command to a node until the reply begins as wanted:
// a leader that was just elected, or has just changed the members, asks for
// a moment first.
func (s *scripted) expect(node int, want string, args ...string) {
	s.t.Helper()
	var reply string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if reply = s.member(node, args...); strings.HasPrefix(reply, want) {
			return
		}
	}
	s.t.Fatalf("MEMBER %s at node %d: %q, want %q", strings.Join(args, " "), node, reply, want)
}

// leader waits for a node that leads and is none of the given ones.
func (s *scripted) leader(not ...int) int {
	s.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		leader := findLeader(s.servers.Endpoints(), 300*time.Millisecond)
		found := leader != 0
		for _, id := range not {
			found = found && leader != id
		}
		if found {
			return leader
		}
	}
	s.t.Fatal("no node leads")
	return 0
}

// ended waits for a node's process to end by itself.
func (s *scripted) ended(node int) bool {
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if _, stopped := s.servers.node(node).running(); stopped {
			return true
		}
	}
	return false
}

// missed waits until the leader lists the node as one that does not answer.
func (s *scripted) missed(leader, node int) {
	s.t.Helper()
	var last string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		table, err := askMembers(s.servers.node(leader).addr, memberTimeout)
		if err == nil && table.leader == leader {
			if line := table.line(node); line != nil && !line.connected {
				return
			}
		}
		last = fmt.Sprintf("%+v, %v", table, err)
	}
	s.t.Fatalf("node %d still counts node %d as one that answers: %s", leader, node, last)
}

// handedOver waits until another node than the given one leads, and returns
// it. The leader was asked to hand over; the election that follows may be
// won by the same node again, which is then asked again.
func (s *scripted) handedOver(from int) int {
	s.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		switch leader := findLeader(s.servers.Endpoints(), 300*time.Millisecond); leader {
		case 0:
		case from:
			s.member(from, "REMOVE", strconv.Itoa(from))
		default:
			return leader
		}
	}
	s.t.Fatalf("no node but node %d leads", from)
	return 0
}

func (s *scripted) agree() {
	s.t.Helper()
	if err := checkMembers(s.servers, time.Now().Add(10*time.Second)); err != nil {
		s.t.Fatal(err)
	}
}

// The stand-in answers the MEMBER commands as the server's table of
// commands says: the replies, the refusals, and +OK for a command that is
// sent again.
func TestFakeMemberCommands(t *testing.T) {
	s := startScripted(t, "member-commands")
	servers := s.servers
	leader := s.leader()
	var followers []int
	for _, id := range servers.voters() {
		if id != leader {
			followers = append(followers, id)
		}
	}
	table, err := askMembers(servers.node(leader).addr, memberTimeout)
	if err != nil || table.roles() != "1=voter 2=voter 3=voter" || table.epoch != 0 || table.highest != 3 || table.leader != leader {
		t.Fatalf("the members at the start: %+v, %v", table, err)
	}
	s.agree()

	// Adding a node.
	added, err := servers.Join()
	if err != nil {
		t.Fatal(err)
	}
	four := strconv.Itoa(added.id)
	s.expect(followers[0], "-READONLY", "ADD", four, added.peerAddr)
	s.expect(leader, "-ERR node 2 is a member at another address", "ADD", "2", "127.0.0.1:1")
	s.expect(leader, "-ERR the address is that of node 2", "ADD", four, servers.node(2).peerAddr)
	s.expect(leader, "+OK", "ADD", four, added.peerAddr)
	s.expect(leader, "+OK", "ADD", four, added.peerAddr)
	s.expect(leader, "-ERR node 4 is a member at another address", "ADD", four, "127.0.0.1:1")
	s.expect(leader, "-ERR there is a learner already (node 4): promote or remove it first", "ADD", "5", "127.0.0.1:1")
	// It has not been started, so it is behind.
	s.expect(leader, "-ERR node 4 is not caught up: shard 0 is ", "PROMOTE", four)
	s.expect(leader, "-ERR node 9 is not a learner", "PROMOTE", "9")
	if err := added.Start(); err != nil {
		t.Fatal(err)
	}
	servers.SetRole(added.id, roleLearner)
	s.agree()
	if line := s.member(added.id, "LIST"); !strings.Contains(line, "id=4 addr="+added.peerAddr+" role=learner shards=2/2") {
		t.Fatalf("the learner lists %q", line)
	}
	s.expect(leader, "+OK", "PROMOTE", four)
	s.expect(leader, "+OK", "PROMOTE", four)
	servers.SetRole(added.id, roleVoter)
	s.agree()

	// Removing a voter that does not lead: it ends by itself, and its
	// number is used up.
	gone := followers[0]
	servers.node(gone).leave()
	s.expect(followers[1], "-READONLY", "REMOVE", strconv.Itoa(gone))
	s.expect(leader, "+OK", "REMOVE", strconv.Itoa(gone))
	s.expect(leader, "+OK", "REMOVE", strconv.Itoa(gone))
	servers.Remove(gone, s.history.AddRemoval(gone))
	if !s.ended(gone) {
		t.Fatalf("node %d was removed and still runs", gone)
	}
	if said := servers.node(gone).lastLine(); !strings.Contains(said, "is no longer a member of cluster 1: it was removed (members: ") {
		t.Fatalf("node %d ended with %q", gone, said)
	}
	s.expect(leader, "-ERR node id "+strconv.Itoa(gone)+" has been used in this cluster; ids are never reused. The lowest free id is 5", "ADD", strconv.Itoa(gone), "127.0.0.1:1")
	s.expect(leader, "-ERR node 9 is not a member", "REMOVE", "9")
	s.agree()

	// With one of the three voters down, another one cannot be taken out.
	if err := servers.node(followers[1]).Kill(); err != nil {
		t.Fatal(err)
	}
	// The leader counts it among those that answer until it has missed it
	// for a while, and would remove the other one.
	s.missed(leader, followers[1])
	s.expect(leader, "-ERR removing node 4 would leave 2 voters of which 1 answers: the cluster would stop", "REMOVE", four)
	if err := servers.node(followers[1]).Start(); err != nil {
		t.Fatal(err)
	}

	// The leader does not remove itself: it hands leadership over, and the
	// node that leads then removes it.
	s.expect(leader, "-TRYAGAIN node "+strconv.Itoa(leader)+" is handing leadership to node ", "REMOVE", strconv.Itoa(leader))
	next := s.handedOver(leader)
	servers.node(leader).leave()
	s.expect(next, "+OK", "REMOVE", strconv.Itoa(leader))
	servers.Remove(leader, s.history.AddRemoval(leader))
	if !s.ended(leader) {
		t.Fatalf("node %d, which led, was removed and still runs", leader)
	}
	s.agree()
	if ended, running, err := checkRemovedNodes(servers, s.load); err != nil || ended != 2 || running != 0 {
		t.Fatalf("removed nodes: %d ended, %d run, %v", ended, running, err)
	}
	if err := servers.Gone(); err != nil {
		t.Fatal(err)
	}
	if err := servers.network.Unusable(); err != nil {
		t.Fatal(err)
	}
}

// removeLeader has the leader removed and returns its number, or why that
// did not come about.
func removeLeader(s *scripted) (int, string) {
	leader, _ := s.leaderAmong(1, 2, 3)
	if op := s.at(leader, opSet, "1"); op.Outcome != outcomeOK {
		return 0, unexpected("the first write", op)
	}
	s.servers.node(leader).leave()
	order := []int{leader}
	for _, id := range s.servers.voters() {
		if id != leader {
			order = append(order, id)
		}
	}
	for deadline, i := time.Now().Add(10*time.Second), 0; ; i++ {
		reply := s.member(order[i%len(order)], "REMOVE", strconv.Itoa(leader))
		if reply == "+OK" {
			break
		}
		if time.Now().After(deadline) {
			return 0, "no node removed the leader; the last one said " + reply
		}
		time.Sleep(20 * time.Millisecond)
	}
	s.servers.Remove(leader, s.history.AddRemoval(leader))
	return leader, ""
}

// A leader that is removed and goes on answering reads from what it holds,
// after the others have elected a leader and that one has taken a write.
func removedServesScript(s *scripted, unsafe bool) string {
	removed, spoiled := removeLeader(s)
	if spoiled != "" {
		return spoiled
	}
	successor, _ := s.leaderAmong(s.servers.voters()...)
	if op := s.at(successor, opSet, "2"); op.Outcome != outcomeOK {
		return unexpected("the write at the new leader", op)
	}
	node := endpoint{removed, s.servers.node(removed).addr}
	if !unsafe {
		// The node has ended, and there is nobody to ask.
		if !s.ended(removed) {
			return "the removed node still runs"
		}
		if op, asked := s.load.probe(node, s.key); asked {
			return unexpected("the read at the removed node, which has ended,", op)
		}
		return ""
	}
	// The removal may have been acknowledged by the new leader, before the
	// old one has heard of it. Until it has, it refuses reads.
	var stale Op
	asked := false
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if stale, asked = s.load.probe(node, s.key); asked && stale.Outcome == outcomeOK {
			break
		}
	}
	if !asked {
		return "the removed node takes no connection"
	}
	if stale.Outcome != outcomeOK || stale.Reply != "$1" {
		return unexpected("the read at the removed node", stale)
	}
	return ""
}

// A stand-in whose removed nodes go on serving reads is caught, by the read
// that a single register cannot explain and by the check for replies of a
// node that is no member; the same steps against the safe stand-in pass.
func TestRemovedNodeThatServesIsRejected(t *testing.T) {
	for _, unsafe := range []bool{true, false} {
		name, want := "removed-serves-safe", porcupine.Ok
		var nodeOptions []string
		if unsafe {
			name, want = "removed-serves-unsafe", porcupine.Illegal
			nodeOptions = []string{"--unsafe", unsafeRemovedServes}
		}
		t.Run(name, func(t *testing.T) {
			for attempt := 1; ; attempt++ {
				s := startScripted(t, name, nodeOptions...)
				spoiled := removedServesScript(s, unsafe)
				ops := s.history.Ops()
				removed := s.servers.Removed()
				_, running, nodesErr := checkRemovedNodes(s.servers, s.load)
				s.servers.Close()
				if spoiled != "" {
					t.Logf("attempt %d: %s", attempt, spoiled)
					if attempt == 5 {
						t.Fatalf("the script did not play out in %d attempts; last history: %+v", attempt, ops)
					}
					continue
				}
				verdict := checkHistory(ops, checkOptions{timeout: time.Minute, removed: removed})
				if verdict.Result != want {
					t.Fatalf("the checker says %v, want %v; history: %+v", verdict.Result, want, ops)
				}
				if !unsafe {
					if nodesErr != nil || running != 0 {
						t.Fatalf("removed nodes of the safe stand-in: %d run, %v", running, nodesErr)
					}
					return
				}
				if len(verdict.IllegalKeys) != 1 || len(verdict.Problems) == 0 || !strings.Contains(verdict.Problems[0], "a node that was removed served a client") {
					t.Fatalf("keys %v, problems %v", verdict.IllegalKeys, verdict.Problems)
				}
				if !errors.Is(nodesErr, errMembership) || running != 1 {
					t.Fatalf("removed nodes of the unsafe stand-in: %d run, %v", running, nodesErr)
				}
				return
			}
		})
	}
}

// A stand-in whose nodes keep the members they started with is caught by
// the comparison of what the members list after a change.
func TestStaleMembersAreRejected(t *testing.T) {
	for _, unsafe := range []bool{true, false} {
		name := "stale-members-safe"
		var nodeOptions []string
		if unsafe {
			name = "stale-members-unsafe"
			nodeOptions = []string{"--unsafe", unsafeStaleMembers}
		}
		t.Run(name, func(t *testing.T) {
			s := startScripted(t, name, nodeOptions...)
			added, err := s.servers.Join()
			if err != nil {
				t.Fatal(err)
			}
			for deadline := time.Now().Add(10 * time.Second); s.member(s.leader(), "ADD", strconv.Itoa(added.id), added.peerAddr) != "+OK"; time.Sleep(20 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the node was not added")
				}
			}
			if err := added.Start(); err != nil {
				t.Fatal(err)
			}
			s.servers.SetRole(added.id, roleLearner)
			// The safe stand-in gets the time it needs. The unsafe one never
			// agrees, and is waited for long enough to have done so.
			patience := 10 * time.Second
			if unsafe {
				patience = 3 * time.Second
			}
			err = checkMembers(s.servers, time.Now().Add(patience))
			if unsafe && (!errors.Is(err, errMembership) || !strings.Contains(err.Error(), "lists the members 1=voter 2=voter 3=voter, and the commands that were acknowledged make them 1=voter 2=voter 3=voter 4=learner")) {
				t.Fatalf("the members of the unsafe stand-in: %v", err)
			}
			if !unsafe && err != nil {
				t.Fatal(err)
			}
		})
	}
}

// The safe stand-in stays linearizable while its members change, alone and
// with nodes killed, stopped and cut off while the commands are under way;
// afterwards the members agree, and the nodes that were removed have ended.
func TestSafeFakeUnderMembershipChanges(t *testing.T) {
	cases := []struct {
		nemeses  string
		workload string
	}{
		{"membership", workloadRegister},
		{"membership,kill", workloadCounter},
		{"membership,partition", workloadMultiKey},
		{"membership,kill,partition,pause", workloadRegister},
	}
	for _, c := range cases {
		t.Run(c.nemeses, func(t *testing.T) {
			// Which fault comes next is drawn from the seed. A run in which
			// the members changed less than twice says little, and is made
			// again with another seed.
			for attempt := 1; ; attempt++ {
				o := fakeOptions(t, "members-"+strings.ReplaceAll(c.nemeses, ",", "+"), 3)
				o.nemeses = c.nemeses
				o.workload = c.workload
				o.duration = 2 * o.duration
				if strings.Contains(c.nemeses, ",") {
					o.duration = 3 * o.duration / 2
				}
				o.faultEvery, o.faultFor = 400*time.Millisecond, 300*time.Millisecond
				if c.workload == workloadMultiKey {
					o.keys = 5
				}
				if status := run(o); status != exitOK {
					t.Fatalf("exit status %d, want %d; see %s", status, exitOK, o.out)
				}
				_, ops, faults, err := readHistory(o.out + "/history.jsonl")
				if err != nil {
					t.Fatal(err)
				}
				steps, answered, beyond := 0, 0, 0
				for _, fault := range faults {
					if fault.Nemesis == "membership" && fault.Action == "inject" {
						steps++
					}
				}
				for _, op := range ops {
					if op.Outcome == outcomeOK {
						answered++
						if op.Node > 3 {
							beyond++
						}
					}
				}
				if answered < 100 {
					t.Fatalf("%d operations answered; see %s", answered, o.out)
				}
				if steps < 2 {
					if attempt == 4 {
						t.Fatalf("%d changes of the members in each of %d runs; see %s", steps, attempt, o.out)
					}
					continue
				}
				t.Logf("%d steps of the nemesis, %d operations answered, %d of them by nodes that were added, %d removals", steps, answered, beyond, len(removals(faults)))
				return
			}
		})
	}
}
