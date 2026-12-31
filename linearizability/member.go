package main

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The members of a cluster are changed by commands to the node that leads:
//
//	MEMBER LIST               what the node that is asked has applied
//	MEMBER ADD id host:port   a new node, as a learner
//	MEMBER PROMOTE id         a learner becomes a voter
//	MEMBER REMOVE id          a member leaves, for good: its number is never
//	                          used again
//
// The three that change something answer +OK once the change is applied in
// every shard, and +OK again when they are sent again. A node that does not
// lead answers -READONLY, and -TRYAGAIN is the answer while another change is
// under way and of a leader that is asked to remove itself, which hands
// leadership over first. A command without a reply may have done its work or
// not; it is sent again.

// errMembership means that a change of the members did not go as the
// commands promise: a command was refused that had to be accepted or
// accepted that had to be refused, or the nodes do not agree on the members
// afterwards.
var errMembership = errors.New("a change of the members went wrong")

// memberLine is what a node says about one member.
type memberLine struct {
	id   int
	addr string
	role string
	// The member has this role in `in` of the `of` shards of the node that
	// was asked.
	in, of int
	// Whether the node that was asked has a connection to the member.
	connected bool
	// How far the member's log is behind the leader's; -1 if the node that
	// was asked does not say, which only the leader does.
	behind int64
}

// memberTable is the reply to MEMBER LIST.
type memberTable struct {
	// The number of changes applied so far, the highest number a node of
	// the cluster ever had, and the node that leads as the node that was
	// asked knows it; 0 for none.
	epoch   int64
	highest int
	leader  int
	members []memberLine
}

func (t memberTable) line(id int) *memberLine {
	for i := range t.members {
		if t.members[i].id == id {
			return &t.members[i]
		}
	}
	return nil
}

// roles is the members and what they are, in the order of their numbers:
// `1=voter 2=voter 4=learner`.
func (t memberTable) roles() string {
	lines := append([]memberLine(nil), t.members...)
	sort.Slice(lines, func(i, j int) bool { return lines[i].id < lines[j].id })
	parts := make([]string, len(lines))
	for i, line := range lines {
		parts[i] = fmt.Sprintf("%d=%s", line.id, line.role)
	}
	return strings.Join(parts, " ")
}

// parseMembers reads the reply to MEMBER LIST in the text form of history.go:
// an array of lines, the first `epoch=5 highest_id=4 leader=2`, then one per
// member, `id=4 addr=127.0.0.1:7030 role=learner shards=2/2 connected=1
// behind=0`. Fields it does not know are passed over.
func parseMembers(reply string) (memberTable, error) {
	table := memberTable{}
	if !strings.HasPrefix(reply, "*$") {
		return table, fmt.Errorf("MEMBER LIST answered with %s", reply)
	}
	for i, text := range strings.Split(reply[2:], " $") {
		line := memberLine{behind: -1}
		for _, field := range strings.Fields(text) {
			name, value, _ := strings.Cut(field, "=")
			number, _ := strconv.ParseInt(value, 10, 64)
			switch name {
			case "epoch":
				table.epoch = number
			case "highest_id":
				table.highest = int(number)
			case "leader":
				table.leader = int(number)
			case "id":
				line.id = int(number)
			case "addr":
				line.addr = value
			case "role":
				line.role = value
			case "shards":
				in, of, _ := strings.Cut(value, "/")
				line.in, _ = strconv.Atoi(in)
				line.of, _ = strconv.Atoi(of)
			case "connected":
				line.connected = value == "1"
			case "behind":
				line.behind = number
			}
		}
		switch {
		case i == 0 && line.id == 0:
		case i == 0 || line.id == 0 || line.role == "":
			return table, fmt.Errorf("MEMBER LIST: line %d is %q", i+1, text)
		default:
			table.members = append(table.members, line)
		}
	}
	return table, nil
}

// memberDo sends one MEMBER command to the node at addr.
func memberDo(addr string, timeout time.Duration, args ...string) (string, error) {
	c, err := dial(addr, timeout)
	if err != nil {
		return "", err
	}
	defer c.close()
	return c.do(timeout, append([]string{"MEMBER"}, args...)...)
}

// askMembers asks the node at addr for the members as it has them.
func askMembers(addr string, timeout time.Duration) (memberTable, error) {
	reply, err := memberDo(addr, timeout, "LIST")
	if err != nil {
		return memberTable{}, err
	}
	if strings.HasPrefix(reply, "-") {
		return memberTable{}, errors.New("MEMBER LIST answered with " + reply)
	}
	return parseMembers(reply)
}

// How long one MEMBER command may take to be answered. The reply comes when
// the change is applied in every shard, which takes a few round trips.
const memberTimeout = 3 * time.Second

// memberNemesis changes the members of the cluster while the clients run,
// one step for every fault. What the step is follows from where the cluster
// stands and from the seed:
//
//   - with a learner: the learner is promoted once the leader lists it as a
//     learner in every shard and connected, or, now and then, removed;
//   - with a voter more than the cluster began with: a voter is removed, the
//     leader one time in three;
//   - with a voter less: a node with a number that no node has had is added
//     as a learner (MEMBER ADD) and started with `--cluster-state join`, one
//     time in four started first and added then;
//   - otherwise one of: a node is added; a voter that does not lead is
//     removed; the leader is removed; a voter is ended, its data directory
//     emptied and the node removed, to be replaced under a new number by the
//     steps above; a removal that would leave a set of voters of which no
//     majority answers is asked for and must be refused; a node that was
//     removed is started again and must not serve.
//
// So the cluster moves between one voter less and one voter more than it
// began with, and a removal the nemesis expects to be done leaves a majority
// of the voters running.
//
// Of the commands, one in five goes first to a node that does not lead, and
// one in five is sent once more after it was answered +OK, which must give
// +OK again. When the run has `kill`, `pause` or `partition` nemeses as
// well, one command in three is sent while a node is ended and started
// again, stopped for a while, or cut off: the command may get no reply or a
// refusal that passes, and is sent again until it is answered +OK.
type memberNemesis struct {
	faultTargets
	// The number of voters the cluster began with.
	size int
	// Nodes whose data directory was emptied.
	wiped  map[int]bool
	counts memberCounts
}

// memberCounts is what the nemesis did in a run.
type memberCounts struct {
	added, promoted, removed  int
	leaders, disks            int
	again, silent, disturbed  int
	refusals, restarted, quit int
}

func (*memberNemesis) Name() string { return "membership" }

func (n *memberNemesis) Heal() error { return nil }

// Summary says what the nemesis did, for the output of the run.
func (n *memberNemesis) Summary() string {
	c := n.counts
	return fmt.Sprintf("%d members added, %d promoted, %d removed (%d of them the leader, %d after losing their data), %d commands sent again after +OK, %d attempts without a reply, %d commands sent under another fault, %d removals refused as asked, %d removed nodes started again (%d of them ended by themselves)",
		c.added, c.promoted, c.removed, c.leaders, c.disks, c.again, c.silent, c.disturbed, c.refusals, c.restarted, c.quit)
}

func (n *memberNemesis) learner() int {
	for _, node := range n.cluster.members() {
		if n.cluster.Role(node.id) == roleLearner {
			return node.id
		}
	}
	return 0
}

// leader returns the number of the member that leads, or 0.
func (n *memberNemesis) leader() int {
	return findLeader(n.cluster.Endpoints(), 300*time.Millisecond)
}

func (n *memberNemesis) Inject() (string, error) {
	voters := n.cluster.voters()
	learner := n.learner()
	switch {
	case learner != 0 && n.rng.Intn(8) == 0:
		return n.remove(learner, "the learner")
	case learner != 0:
		return n.promote(learner)
	case len(voters) > n.size:
		return n.removeVoter(n.rng.Intn(3) == 0)
	case len(voters) < n.size:
		return n.add()
	}
	switch draw := n.rng.Intn(100); {
	case draw < 30:
		return n.add()
	case draw < 50:
		return n.removeVoter(false)
	case draw < 65:
		return n.removeVoter(true)
	case draw < 85:
		return n.loseData()
	case draw < 92 && len(voters)%2 == 1:
		return n.refusal()
	case len(n.cluster.Removed()) > 0:
		return n.restartRemoved()
	}
	return n.add()
}

// add adds a node under a new number and starts it.
func (n *memberNemesis) add() (string, error) {
	node, err := n.cluster.Join()
	if err != nil {
		return "", err
	}
	what := fmt.Sprintf("node %d added at %s as a learner and started with --cluster-state join", node.id, node.peerAddr)
	// The order an operator is told is to add the node and then to start
	// it. A node that is started before it is added has to wait.
	early := n.rng.Intn(4) == 0
	if early {
		what = fmt.Sprintf("node %d started with --cluster-state join and then added at %s as a learner", node.id, node.peerAddr)
		if err := node.Start(); err != nil {
			return what, err
		}
	}
	sent, err := n.send(node.id, "ADD", strconv.Itoa(node.id), node.peerAddr)
	if err != nil {
		return what + ": " + sent, err
	}
	if !early {
		if err := node.Start(); err != nil {
			return what + ": " + sent, err
		}
	}
	n.cluster.SetRole(node.id, roleLearner)
	n.counts.added++
	return what + ": " + sent, nil
}

// promote makes the learner a voter once the leader says that it has it in
// every shard and is connected to it. How far behind a learner may be, the
// server decides: a refusal for being behind is one that passes.
func (n *memberNemesis) promote(id int) (string, error) {
	what := fmt.Sprintf("node %d promoted", id)
	var last string
	for deadline := time.Now().Add(n.recovery); ; time.Sleep(50 * time.Millisecond) {
		if leader := n.cluster.node(n.leader()); leader != nil {
			table, err := askMembers(leader.addr, memberTimeout)
			switch line := table.line(id); {
			case err != nil:
				last = err.Error()
			case line == nil:
				last = fmt.Sprintf("node %d does not list it (%s)", leader.id, table.roles())
			case line.role == roleLearner && line.of > 0 && line.in == line.of && line.connected:
				what += fmt.Sprintf(" (node %d had it as a learner in %d of %d shards, connected, behind by %d)", leader.id, line.in, line.of, line.behind)
				sent, err := n.send(0, "PROMOTE", strconv.Itoa(id))
				if err != nil {
					return what + ": " + sent, err
				}
				n.cluster.SetRole(id, roleVoter)
				n.counts.promoted++
				return what + ": " + sent, nil
			default:
				last = fmt.Sprintf("node %d has it as %+v", leader.id, *line)
			}
		} else {
			last = "no node leads"
		}
		if time.Now().After(deadline) {
			return what, fmt.Errorf("%w: node %d was not a learner in every shard and connected to the leader within %v of the last fault (last: %s)", errNoProgress, id, n.recovery, last)
		}
	}
}

// removeVoter removes the leader, or a voter that does not lead.
func (n *memberNemesis) removeVoter(leader bool) (string, error) {
	leads := n.leader()
	var others []int
	for _, id := range n.cluster.voters() {
		if id != leads {
			others = append(others, id)
		}
	}
	if leader && leads != 0 {
		n.counts.leaders++
		return n.remove(leads, "the leader")
	}
	return n.remove(others[n.rng.Intn(len(others))], "a voter that does not lead")
}

// remove removes a member. From the first time the command is sent the
// node may end by itself; from the time the command is answered the node
// must not serve.
func (n *memberNemesis) remove(id int, what string) (string, error) {
	what = fmt.Sprintf("node %d removed (%s)", id, what)
	n.cluster.node(id).leave()
	sent, err := n.send(id, "REMOVE", strconv.Itoa(id))
	if err != nil {
		return what + ": " + sent, err
	}
	n.cluster.Remove(id, n.history.AddRemoval(id))
	n.counts.removed++
	return what + ": " + sent, nil
}

// loseData ends a voter, empties its data directory and removes the node:
// what an operator does with a node that lost its disk. The node is replaced
// by the steps that follow, under a new number.
func (n *memberNemesis) loseData() (string, error) {
	voters := n.cluster.voters()
	id := voters[n.rng.Intn(len(voters))]
	node := n.cluster.node(id)
	what := fmt.Sprintf("node %d ended and its data directory emptied", id)
	if err := node.Kill(); err != nil {
		return what, err
	}
	if err := os.RemoveAll(node.data); err != nil {
		return what, err
	}
	if err := os.Mkdir(node.data, 0o755); err != nil {
		return what, err
	}
	n.wiped[id] = true
	n.counts.disks++
	removed, err := n.remove(id, "it lost its data")
	return what + "; " + removed, err
}

// refusal asks for a removal that the cluster must refuse: with enough
// voters down, taking another one out would leave a set of voters of which
// no majority answers, and the cluster could not go on. The nodes are
// started again afterwards.
func (n *memberNemesis) refusal() (string, error) {
	leads := n.leader()
	var others []int
	for _, id := range n.cluster.voters() {
		if id != leads {
			others = append(others, id)
		}
	}
	if leads == 0 || len(others) < 2 {
		return n.add()
	}
	n.rng.Shuffle(len(others), func(i, j int) { others[i], others[j] = others[j], others[i] })
	// With k of the others down, removing one more leaves len(others)
	// voters of which len(others)-k answer.
	k := (len(others) + 1) / 2
	down, id := others[:k], others[k]
	left, answer := len(others), len(others)-k
	what := fmt.Sprintf("nodes %v ended, then the removal of node %d asked for, which would leave %d voters of which %d answer", sorted(down), id, left, answer)
	for _, victim := range down {
		if err := n.cluster.node(victim).Kill(); err != nil {
			return what, err
		}
	}
	// The leader has to have noticed.
	time.Sleep(n.electionTimeout + time.Second)
	var reply string
	for deadline := time.Now().Add(n.recovery); ; time.Sleep(50 * time.Millisecond) {
		target := n.cluster.node(n.leader())
		if target != nil {
			var err error
			if reply, err = memberDo(target.addr, memberTimeout, "REMOVE", strconv.Itoa(id)); err != nil {
				reply = err.Error()
			} else if reply == "+OK" || (strings.HasPrefix(reply, "-ERR") && !unknownCommand(reply)) {
				break
			} else if unknownCommand(reply) {
				return what, errors.New("the server does not know the command: " + reply)
			}
		}
		if time.Now().After(deadline) {
			return what, fmt.Errorf("%w: the removal was neither done nor refused within %v (last: %s)", errNoProgress, n.recovery, reply)
		}
	}
	what += ": " + reply
	if !strings.Contains(reply, "would") {
		return what, fmt.Errorf("%w: with nodes %v down, MEMBER REMOVE %d would leave %d voters of which %d answer, and it was answered %s", errMembership, sorted(down), id, left, answer, reply)
	}
	n.counts.refusals++
	for _, victim := range down {
		if err := n.cluster.node(victim).Start(); err != nil {
			return what, err
		}
	}
	return what, nil
}

// restartRemoved starts a node again that was removed: on its data directory
// as it was left, or, if that was emptied, as a node that joins under the old
// number. Its number is used up, so the members must not take it back: it
// ends by itself, or it stays up and refuses. Whether it serves is seen by
// the reads that every removed node is asked for during the run.
func (n *memberNemesis) restartRemoved() (string, error) {
	var ids []int
	for id := range n.cluster.Removed() {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	id := ids[n.rng.Intn(len(ids))]
	node := n.cluster.node(id)
	state, on := "existing", "its data directory"
	if n.wiped[id] {
		state, on = "join", "its emptied data directory"
	}
	what := fmt.Sprintf("node %d, which was removed, started again on %s with --cluster-state %s", id, on, state)
	if running, _ := node.running(); running {
		what += " (it was still running)"
	}
	if err := node.Kill(); err != nil {
		return what, err
	}
	n.counts.restarted++
	started := time.Now()
	ended, said, err := node.runAs(state, min(n.recovery, 2*n.electionTimeout+time.Second))
	if err != nil {
		return what, err
	}
	if ended {
		n.counts.quit++
		return fmt.Sprintf("%s: it ended by itself after %v (%s)", what, time.Since(started).Round(time.Millisecond), said), nil
	}
	return fmt.Sprintf("%s: it still runs after %v", what, time.Since(started).Round(time.Millisecond)), nil
}

// send sends a command that changes the members until it is answered +OK,
// with what the seed adds: a first attempt at a node that does not lead, a
// fault of another kind while the command is under way, and the command once
// more after it was answered. `spare` is a node that the other fault leaves
// alone.
func (n *memberNemesis) send(spare int, args ...string) (string, error) {
	first := 0
	if n.rng.Intn(5) == 0 {
		leads := n.leader()
		var others []endpoint
		for _, node := range n.cluster.Endpoints() {
			if node.id != leads {
				others = append(others, node)
			}
		}
		if len(others) > 0 {
			first = others[n.rng.Intn(len(others))].id
		}
	}
	var disturb func() error
	var how string
	if len(n.companions) > 0 && n.rng.Intn(3) == 0 {
		disturb, how = n.disturbance(spare)
	}
	again := n.rng.Intn(5) == 0

	detail, err := n.change(first, disturb, args...)
	if how != "" {
		n.counts.disturbed++
		detail = "while " + how + ": " + detail
	}
	if err != nil || !again {
		return detail, err
	}
	n.counts.again++
	second, err := n.change(0, nil, args...)
	if err != nil {
		err = fmt.Errorf("the command sent again after it was answered +OK: %w", err)
	}
	return detail + "; sent again: " + second, err
}

// disturbance is a fault of one of the other kinds the run has, to be done
// while a command is under way: it begins a moment after it is called and
// ends healed. The random choices are made here, by the caller's goroutine.
func (n *memberNemesis) disturbance(spare int) (func() error, string) {
	kinds := make([]string, 0, len(n.companions))
	for kind := range n.companions {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	kind := kinds[n.rng.Intn(len(kinds))]

	var candidates []*processNode
	leads := n.leader()
	for _, node := range n.cluster.members() {
		if running, _ := node.running(); running && node.id != spare {
			candidates = append(candidates, node)
		}
	}
	if len(candidates) == 0 {
		return nil, ""
	}
	victim := candidates[n.rng.Intn(len(candidates))]
	if leader := n.cluster.node(leads); leader != nil && leads != spare && n.rng.Intn(2) == 0 {
		victim = leader
	}
	before := time.Duration(n.rng.Intn(100)) * time.Millisecond
	length := time.Duration(100+n.rng.Intn(500)) * time.Millisecond

	switch kind {
	case "kill":
		return func() error {
			time.Sleep(before)
			if err := victim.Kill(); err != nil {
				return err
			}
			time.Sleep(length)
			return victim.Start()
		}, fmt.Sprintf("node %d is ended and started again after %v", victim.id, length)
	case "pause":
		// Long enough for the others to elect another leader.
		length += n.electionTimeout
		return func() error {
			time.Sleep(before)
			if err := victim.Pause(); err != nil {
				return err
			}
			time.Sleep(length)
			return victim.Resume()
		}, fmt.Sprintf("node %d is stopped for %v", victim.id, length)
	}
	length += n.electionTimeout
	var links [][2]int
	for _, other := range n.cluster.members() {
		if other.id != victim.id {
			links = append(links, [2]int{victim.id, other.id}, [2]int{other.id, victim.id})
		}
	}
	broken := n.rng.Intn(2) == 0
	how := "held"
	if broken {
		how = "broken"
	}
	return func() error {
		time.Sleep(before)
		for _, link := range links {
			if broken {
				n.network.Drop(link[0], link[1])
			} else {
				n.network.Cut(link[0], link[1])
			}
		}
		time.Sleep(length)
		for _, link := range links {
			n.network.Heal(link[0], link[1])
		}
		return nil
	}, fmt.Sprintf("node %d is cut off from the others for %v (%s)", victim.id, length, how)
}

func unknownCommand(reply string) bool {
	return strings.Contains(reply, "unknown command") || strings.Contains(reply, "unknown subcommand")
}

// change sends a command that changes the members until a node answers +OK,
// and says how that went. The first attempt goes to the node `first` if that
// is given, every other one to the node that leads, or to one node after the
// other while none is named. Sent again are a command without a reply and
// one that was refused in a way that passes: by a node that does not lead,
// while another change or a hand-over of leadership is under way, for a
// learner that is behind, and for a set of voters of which too few answer at
// the moment. Any other refusal is one the command table does not have for
// a command that this test sends. The time allowed begins anew when the
// fault that runs beside the command (`disturb`) has ended.
func (n *memberNemesis) change(first int, disturb func() error, args ...string) (string, error) {
	command := "MEMBER " + strings.Join(args, " ")
	var disturbed chan error
	if disturb != nil {
		disturbed = make(chan error, 1)
		go func() { disturbed <- disturb() }()
	}
	// Whatever becomes of the command, the other fault ends healed.
	settle := func(detail string, err error) (string, error) {
		if disturbed != nil {
			err = errors.Join(err, <-disturbed)
		}
		return detail, err
	}

	var replies []string
	seen := map[string]bool{}
	silent := 0
	record := func(node int, reply string) {
		if len(reply) > 100 {
			reply = reply[:100] + "..."
		}
		// A reply is listed once per node, however often it comes.
		if text := fmt.Sprintf("node %d: %s", node, reply); !seen[text] && len(replies) < 12 {
			seen[text] = true
			replies = append(replies, text)
		}
	}
	summary := func(attempts int) string {
		return fmt.Sprintf("%s, %d attempts, %d without a reply; %s", command, attempts, silent, strings.Join(replies, "; "))
	}

	deadline := time.Now().Add(n.recovery)
	for attempt := 1; ; attempt++ {
		if disturbed != nil {
			select {
			case err := <-disturbed:
				disturbed = nil
				if err != nil {
					return summary(attempt - 1), err
				}
			default:
			}
			deadline = time.Now().Add(n.recovery)
		}
		if time.Now().After(deadline) {
			return settle(summary(attempt-1), fmt.Errorf("%w: %s was not answered +OK within %v", errNoProgress, command, n.recovery))
		}
		nodes := n.cluster.Endpoints()
		target := nodes[attempt%len(nodes)]
		leads := 0
		if attempt > 1 || first == 0 {
			leads = findLeader(nodes, 300*time.Millisecond)
		}
		for _, node := range nodes {
			if (attempt == 1 && node.id == first) || (leads != 0 && node.id == leads) {
				target = node
			}
		}
		reply, err := memberDo(target.addr, memberTimeout, args...)
		switch {
		case err != nil:
			silent++
			n.counts.silent++
			record(target.id, "no reply ("+err.Error()+")")
		case reply == "+OK":
			record(target.id, reply)
			return settle(summary(attempt), nil)
		case unknownCommand(reply):
			return settle(summary(attempt), errors.New("the server does not know the command: "+reply))
		case strings.HasPrefix(reply, "-READONLY"), strings.HasPrefix(reply, "-TRYAGAIN"),
			strings.Contains(reply, "not caught up"), strings.Contains(reply, "would leave"):
			record(target.id, reply)
		default:
			record(target.id, reply)
			return settle(summary(attempt), fmt.Errorf("%w: %s was answered %s by node %d", errMembership, command, reply, target.id))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// checkMembers waits until every member lists the same members with the
// same roles, each in every shard, under the same epoch: those that follow
// from the commands that were acknowledged. It also looks at the addresses:
// a node that has another address for a member than the one the test handed
// out reaches that member around the test's network, and the faults of the
// run did not do what the history says.
func checkMembers(c *cluster, deadline time.Time) error {
	var want []string
	for _, node := range c.members() {
		want = append(want, fmt.Sprintf("%d=%s", node.id, c.Role(node.id)))
	}
	for ; ; time.Sleep(100 * time.Millisecond) {
		problem := ""
		var first *memberTable
		firstNode := 0
		for _, node := range c.members() {
			table, err := askMembers(node.addr, memberTimeout)
			if err != nil {
				problem = fmt.Sprintf("node %d: %v", node.id, err)
				break
			}
			if got := table.roles(); got != strings.Join(want, " ") {
				problem = fmt.Sprintf("node %d lists the members %s, and the commands that were acknowledged make them %s", node.id, got, strings.Join(want, " "))
			}
			for _, line := range table.members {
				if member := c.node(line.id); member != nil && line.addr != "" && line.addr != member.peerAddr {
					return fmt.Errorf("node %d has node %d at %s, and the test's network has it at %s: the nodes do not talk through the test's network", node.id, line.id, line.addr, member.peerAddr)
				}
				if problem == "" && (line.of == 0 || line.in != line.of) {
					problem = fmt.Sprintf("node %d has node %d as a %s in %d of %d shards", node.id, line.id, line.role, line.in, line.of)
				}
			}
			if first == nil {
				first, firstNode = &table, node.id
			} else if problem == "" && (table.epoch != first.epoch || table.highest != first.highest) {
				problem = fmt.Sprintf("node %d is at epoch %d with %d as the highest number, node %d at epoch %d with %d", node.id, table.epoch, table.highest, firstNode, first.epoch, first.highest)
			}
			if problem != "" {
				break
			}
		}
		if problem == "" {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w: the members do not agree on who they are: %s", errMembership, problem)
		}
	}
}

// checkRemovedNodes looks at every node that was removed: it has ended, or
// it refuses clients. It asks each that still runs for one more read, as an
// operation of the history, and returns how many had ended by themselves
// and how many still ran.
func checkRemovedNodes(c *cluster, w *workload) (ended, running int, err error) {
	var problems []string
	for id := range c.Removed() {
		node := c.node(id)
		up, stopped := node.running()
		switch {
		case stopped:
			ended++
		case up:
			running++
			if op, asked := w.probe(endpoint{id, node.addr}, w.keys[0]); asked && op.Outcome == outcomeOK {
				problems = append(problems, fmt.Sprintf("node %d was removed, still runs and answered a read with %s", id, op.Reply))
			}
		}
	}
	if len(problems) > 0 {
		sort.Strings(problems)
		return ended, running, fmt.Errorf("%w: %s", errMembership, strings.Join(problems, "; "))
	}
	return ended, running, nil
}
