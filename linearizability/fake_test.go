package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// A stand-in for a replicated server, small enough to read in one sitting,
// that the tests run as real processes: the test binary starts itself with
// `fake-node` as its first argument (see TestMain).
//
// It takes the options a node of a cluster is started with and behaves to
// clients as such a node does: one node, the leader, answers; the others
// answer -READONLY, and a node that is trying to become the leader answers
// -TRYAGAIN. Between the nodes it is a much reduced Raft. There is no log:
// the keys are few, so the leader sends its whole state with a version
// (term, index) instead of entries, and a follower takes any state that is
// newer than its own. Elections are Raft's, with the version in the place of
// the last log position. Term, vote and state are written to the data
// directory before they are acted on, so a node may be killed at any time.
//
// The leader answers a client only after a majority has confirmed a round
// that began after the command arrived: for a write that means the write is
// on a majority, for a read that the node was still the leader.
//
// The members can change, by the server's MEMBER commands with the replies
// and refusals of the server. The table of the members (who is a voter, who
// a learner, at which address, the highest number there ever was, and the
// number of changes so far) is part of the state the leader sends, under the
// same version. One member changes at a time, and the next change waits
// until a majority of the voters of the table has confirmed the last one, as
// does the first change of a new leader until its first state is confirmed.
// A majority is one of the voters of the table a node holds. A learner
// takes the state and neither votes nor counts. A node that is started with
// `--cluster-state join` has no table and takes the first it is sent. A
// node that finds itself in no table, under a number the table has seen,
// was removed and ends; nodes do not listen to a node they have removed,
// and tell it so. A leader that is asked to remove itself asks another
// voter to stand for election and answers -TRYAGAIN.
//
// `--unsafe` removes one safeguard, which the checks have to notice:
//
//	--unsafe ack-early       a write is acknowledged as soon as the leader
//	                         has it
//	--unsafe stale-read      a read is answered without confirming leadership
//	--unsafe removed-serves  a node that was removed does not end and answers
//	                         reads from what it holds; a leader that is asked
//	                         to remove itself does so without handing over
//	--unsafe stale-members   a node that has a table keeps it whatever the
//	                         leader sends

const (
	unsafeAckEarly      = "ack-early"
	unsafeStaleRead     = "stale-read"
	unsafeRemovedServes = "removed-serves"
	unsafeStaleMembers  = "stale-members"

	fakeHeartbeat = 50 * time.Millisecond
	// How long a round may wait for a majority before the client is left
	// without an answer.
	fakeRoundTimeout = 2 * time.Second
	// A member that was not heard from for this long does not answer.
	fakeSilence = 6 * fakeHeartbeat
	// A learner this many writes behind is not promoted.
	fakeBacklog = 64
)

// An election starts after this long without word from a leader.
func fakeElectionTimeout() time.Duration {
	return 400*time.Millisecond + time.Duration(rand.Int63n(int64(400*time.Millisecond)))
}

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "fake-node" {
		if err := fakeMain(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "fake node:", err)
			os.Exit(2)
		}
		return
	}
	os.Exit(m.Run())
}

// fakeNodeArgs is the -node-args that makes the test binary a fake node.
const fakeNodeArgs = "fake-node " + defaultNodeArgs

type fakeVersion struct {
	Term  int64 `json:"term"`
	Index int64 `json:"index"`
}

func (v fakeVersion) less(other fakeVersion) bool {
	return v.Term < other.Term || (v.Term == other.Term && v.Index < other.Index)
}

// fakeMember is one member of the cluster in the table.
type fakeMember struct {
	Addr  string `json:"addr"`
	Voter bool   `json:"voter"`
}

// fakeTable is the members of the cluster. It is part of the state that the
// leader sends, so it has the state's version.
type fakeTable struct {
	// The number of changes so far, and the highest number a member ever
	// had: a number at or below it that is not in the table was removed.
	Epoch   int64              `json:"epoch"`
	Highest int                `json:"highest"`
	Members map[int]fakeMember `json:"members"`
}

func (t fakeTable) copy() fakeTable {
	members := make(map[int]fakeMember, len(t.Members))
	for id, member := range t.Members {
		members[id] = member
	}
	return fakeTable{Epoch: t.Epoch, Highest: t.Highest, Members: members}
}

func (t fakeTable) voters() int {
	count := 0
	for _, member := range t.Members {
		if member.Voter {
			count++
		}
	}
	return count
}

// removed reports whether the node was a member once and is none now.
func (t fakeTable) removed(id int) bool {
	_, member := t.Members[id]
	return !member && id <= t.Highest
}

type fakeMessage struct {
	// "append": the leader's state, also its heartbeat. "ack": the answer.
	// "vote": a candidate asks for a vote. "grant": the answer. "takeover":
	// the leader asks a voter to stand for election now. "join": a node
	// without a table makes itself known. "removed": the answer to a node
	// that is no member any more, with the table that says so.
	Type  string            `json:"type"`
	From  int               `json:"from"`
	Term  int64             `json:"term"`
	Seq   int64             `json:"seq,omitempty"`
	Ver   fakeVersion       `json:"ver"`
	Data  map[string]string `json:"data,omitempty"`
	Table *fakeTable        `json:"table,omitempty"`
	OK    bool              `json:"ok,omitempty"`
}

// fakeDurable is what a node must not forget.
type fakeDurable struct {
	Term     int64             `json:"term"`
	VotedFor int               `json:"voted_for"`
	Ver      fakeVersion       `json:"ver"`
	Data     map[string]string `json:"data"`
	Table    fakeTable         `json:"table"`
}

const (
	fakeFollower = iota
	fakeCandidate
	fakeLeader
)

type fakeNode struct {
	id        int
	cluster   int
	threads   int
	unsafe    string
	statePath string

	mu   sync.Mutex
	cond *sync.Cond
	fakeDurable
	// The queue of messages for every node this one has sent to, and the
	// addresses it knows nodes by: those of the table, and those it was
	// started with.
	peers map[int]chan fakeMessage
	addrs map[int]string
	role  int
	// The node that this one last took a state from; 0 for none.
	leader int
	// The leader numbers its rounds; acked is the highest round each peer
	// has confirmed in the current term, and conf the round that has to be
	// confirmed before the members may change again.
	seq   int64
	acked map[int]int64
	conf  int64
	// What the leader last heard of each peer: when, and how far it is.
	peerHeard map[int]time.Time
	peerVer   map[int]fakeVersion
	sent      time.Time
	votes     map[int]bool
	heard     time.Time
	patience  time.Duration
	// The node was removed and, unsafely, goes on.
	ghost bool
}

func fakeMain(args []string) error {
	var id, port, threads, cluster int
	var peersArg, listenArg, dataDir, unsafe string
	state := "existing"
	threads = 1
	for i := 0; i < len(args); i += 2 {
		if i+1 >= len(args) {
			return fmt.Errorf("option %s needs a value", args[i])
		}
		value := args[i+1]
		var err error
		switch args[i] {
		case "--node-id":
			id, err = strconv.Atoi(value)
		case "--port":
			port, err = strconv.Atoi(value)
		case "--threads":
			threads, err = strconv.Atoi(value)
		case "--cluster-id":
			cluster, err = strconv.Atoi(value)
		case "--peers":
			peersArg = value
		case "--peer-listen":
			listenArg = value
		case "--data-dir":
			dataDir = value
		case "--cluster-state":
			state = value
			if state != "new" && state != "existing" && state != "join" {
				err = fmt.Errorf("unknown state")
			}
		case "--unsafe":
			unsafe = value
			switch unsafe {
			case unsafeAckEarly, unsafeStaleRead, unsafeRemovedServes, unsafeStaleMembers:
			default:
				err = fmt.Errorf("unknown mode")
			}
		default:
			return fmt.Errorf("unknown option %s", args[i])
		}
		if err != nil {
			return fmt.Errorf("%s %s: %v", args[i], value, err)
		}
	}
	if id < 1 || port == 0 || peersArg == "" || dataDir == "" || threads < 1 {
		return fmt.Errorf("--node-id, --port, --peers and --data-dir are required")
	}

	// As the server: an empty directory is taken for a new cluster or by a
	// node that joins one, and a directory that was taken is the start of
	// neither.
	marker := filepath.Join(dataDir, "node.meta")
	_, err := os.Stat(marker)
	if taken := err == nil; taken != (state == "existing") {
		return fmt.Errorf("--cluster-state %s on a data directory that was taken before: %v", state, taken)
	}

	n := &fakeNode{
		id:        id,
		cluster:   cluster,
		threads:   threads,
		peers:     map[int]chan fakeMessage{},
		addrs:     map[int]string{},
		unsafe:    unsafe,
		statePath: filepath.Join(dataDir, "state.json"),
		acked:     map[int]int64{},
		peerHeard: map[int]time.Time{},
		peerVer:   map[int]fakeVersion{},
		heard:     time.Now(),
		patience:  fakeElectionTimeout(),
	}
	n.cond = sync.NewCond(&n.mu)
	n.Data = map[string]string{}
	n.Table.Members = map[int]fakeMember{}

	// The nodes named at the start: the members of a new cluster, and for
	// any other start addresses to reach nodes at. The node listens on its
	// own entry, or where --peer-listen says.
	listen := listenArg
	for _, entry := range strings.Split(peersArg, ",") {
		name, addr, ok := strings.Cut(entry, "=")
		peer, err := strconv.Atoi(name)
		if !ok || err != nil {
			return fmt.Errorf("--peers: malformed entry %q", entry)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return fmt.Errorf("--peers: %v", err)
		}
		n.addrs[peer] = addr
		if peer == id && listen == "" {
			listen = addr
		}
		if state == "new" {
			n.Table.Members[peer] = fakeMember{Addr: addr, Voter: true}
			n.Table.Highest = max(n.Table.Highest, peer)
		}
	}
	if _, listed := n.addrs[id]; !listed {
		return fmt.Errorf("--peers does not list node %d", id)
	}
	host, portText, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("--peer-listen: %v", err)
	}
	ownPort, err := strconv.Atoi(portText)
	if err != nil {
		return fmt.Errorf("--peer-listen: %v", err)
	}

	if state == "existing" {
		saved, err := os.ReadFile(n.statePath)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(saved, &n.fakeDurable); err != nil {
			return fmt.Errorf("%s: %v", n.statePath, err)
		}
		if n.Table.Members == nil {
			n.Table.Members = map[int]fakeMember{}
		}
		for peer, member := range n.Table.Members {
			n.addrs[peer] = member.Addr
		}
	}

	// Peers are heard on one port per thread, clients on the client port.
	for i := 0; i < threads; i++ {
		listener, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(ownPort+i)))
		if err != nil {
			return err
		}
		go serveListener(listener, n.servePeer)
	}
	listener, err := net.Listen("tcp", localAddr(port))
	if err != nil {
		return err
	}
	// The directory is this node's once the node has its ports, not before:
	// a start that fails on a port that is taken leaves it as it was. What
	// the node begins with is there before the mark that it was taken.
	n.mu.Lock()
	n.persist()
	n.mu.Unlock()
	if err := os.WriteFile(marker, []byte(strconv.Itoa(id)), 0o644); err != nil {
		return err
	}
	go serveListener(listener, n.serveClient)
	fmt.Printf("fake node %d of %d, %d threads, clients on port %d, peers on port %d, state %s, mode %q\n",
		id, len(n.Table.Members), threads, port, ownPort, state, unsafe)

	for range time.Tick(fakeHeartbeat / 2) {
		n.tick()
	}
	return nil
}

func serveListener(listener net.Listener, serve func(net.Conn)) {
	for {
		c, err := listener.Accept()
		if err != nil {
			return
		}
		go func() {
			defer c.Close()
			serve(c)
		}()
	}
}

// sendTo delivers the messages for one peer, over one connection for as
// long as it lasts. A message that cannot be sent is dropped: every message
// is repeated or made up for by a later one.
func (n *fakeNode) sendTo(addr string, queue chan fakeMessage) {
	host, portText, _ := net.SplitHostPort(addr)
	base, _ := strconv.Atoi(portText)
	var c net.Conn
	var enc *json.Encoder
	for m := range queue {
		if c == nil {
			// Any of the peer's ports will do.
			opened, err := net.DialTimeout("tcp", net.JoinHostPort(host, strconv.Itoa(base+rand.Intn(n.threads))), 200*time.Millisecond)
			if err != nil {
				continue
			}
			// A connection begins with the handshake of the server's
			// protocol, as far as the test's network reads it.
			_ = opened.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
			if _, err := opened.Write(newHello(n.id)); err != nil {
				_ = opened.Close()
				continue
			}
			c, enc = opened, json.NewEncoder(opened)
		}
		_ = c.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
		if err := enc.Encode(m); err != nil {
			_ = c.Close()
			c = nil
		}
	}
}

// send queues a message for a peer, at the address the node knows it by.
// Called with the lock held.
func (n *fakeNode) send(peer int, m fakeMessage) {
	m.From = n.id
	queue, open := n.peers[peer]
	if !open {
		addr, known := n.addrs[peer]
		if !known {
			return
		}
		queue = make(chan fakeMessage, 64)
		n.peers[peer] = queue
		go n.sendTo(addr, queue)
	}
	select {
	case queue <- m:
	default:
	}
}

// adopt takes a table that came with a state, and the addresses in it.
// Called with the lock held.
func (n *fakeNode) adopt(table fakeTable) {
	if n.unsafe == unsafeStaleMembers && len(n.Table.Members) > 0 {
		return
	}
	n.Table = table.copy()
	for peer, member := range n.Table.Members {
		if _, known := n.addrs[peer]; !known {
			n.addrs[peer] = member.Addr
		}
	}
}

// gone ends a node that finds itself removed. Called with the lock held.
func (n *fakeNode) gone(table fakeTable) {
	if n.unsafe == unsafeRemovedServes {
		n.ghost = true
		n.role = fakeFollower
		n.cond.Broadcast()
		return
	}
	var members []string
	for id := 1; id <= table.Highest; id++ {
		if _, member := table.Members[id]; member {
			members = append(members, strconv.Itoa(id))
		}
	}
	fmt.Printf("node %d is no longer a member of cluster %d: it was removed (members: %s). The server stops; its data directory is of no further use\n",
		n.id, n.cluster, strings.Join(members, ", "))
	os.Exit(0)
}

// persist writes what must not be forgotten. Called with the lock held, and
// before anything that depends on it leaves the node.
func (n *fakeNode) persist() {
	encoded, err := json.Marshal(n.fakeDurable)
	if err == nil {
		err = os.WriteFile(n.statePath+".tmp", encoded, 0o644)
	}
	if err == nil {
		err = os.Rename(n.statePath+".tmp", n.statePath)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "fake node: cannot save state:", err)
		os.Exit(2)
	}
}

// broadcast starts a round: the leader sends its state to every member. It
// returns the round's number. Called with the lock held.
func (n *fakeNode) broadcast() int64 {
	n.seq++
	n.sent = time.Now()
	for peer := range n.Table.Members {
		if peer == n.id {
			continue
		}
		data := make(map[string]string, len(n.Data))
		for key, value := range n.Data {
			data[key] = value
		}
		table := n.Table.copy()
		n.send(peer, fakeMessage{Type: "append", Term: n.Term, Seq: n.seq, Ver: n.Ver, Data: data, Table: &table})
	}
	return n.seq
}

// confirmed reports whether a majority of the voters, the leader included,
// has confirmed the round or a later one. Called with the lock held.
func (n *fakeNode) confirmed(seq int64) bool {
	count := 0
	for peer, member := range n.Table.Members {
		if member.Voter && (peer == n.id || n.acked[peer] >= seq) {
			count++
		}
	}
	return count > n.Table.voters()/2
}

// answers reports whether the leader has heard from the member of late.
// Called with the lock held.
func (n *fakeNode) answers(peer int) bool {
	return peer == n.id || time.Since(n.peerHeard[peer]) < fakeSilence
}

// campaign makes the node stand for election. Called with the lock held.
func (n *fakeNode) campaign() {
	n.Term++
	n.VotedFor = n.id
	n.role = fakeCandidate
	n.leader = 0
	n.votes = map[int]bool{}
	n.heard = time.Now()
	n.patience = fakeElectionTimeout()
	n.persist()
	n.cond.Broadcast()
	if n.elected() {
		return
	}
	for peer := range n.Table.Members {
		if peer != n.id {
			n.send(peer, fakeMessage{Type: "vote", Term: n.Term, Ver: n.Ver})
		}
	}
}

// elected makes a candidate the leader if a majority of the voters has
// voted for it, and reports whether it did. Called with the lock held.
func (n *fakeNode) elected() bool {
	count := 1
	for peer := range n.votes {
		if n.Table.Members[peer].Voter {
			count++
		}
	}
	if count <= n.Table.voters()/2 {
		return false
	}
	// The first state of the term is the old one under a new version, and
	// nothing is answered, nor a member changed, before a majority has it.
	n.role = fakeLeader
	n.leader = n.id
	n.Ver = fakeVersion{Term: n.Term, Index: n.Ver.Index + 1}
	n.acked = map[int]int64{}
	n.peerHeard = map[int]time.Time{}
	n.peerVer = map[int]fakeVersion{}
	n.persist()
	n.conf = n.broadcast()
	n.cond.Broadcast()
	return true
}

func (n *fakeNode) tick() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ghost {
		return
	}
	if n.role == fakeLeader {
		if time.Since(n.sent) >= fakeHeartbeat {
			n.broadcast()
		}
		return
	}
	if len(n.Table.Members) == 0 {
		// A node that joins has nothing to stand on. It makes itself known
		// to the nodes it was told of: one of them leads and sends the
		// state, or they tell it that its number is used up.
		if time.Since(n.sent) >= 4*fakeHeartbeat {
			n.sent = time.Now()
			for peer := range n.addrs {
				if peer != n.id {
					n.send(peer, fakeMessage{Type: "join"})
				}
			}
		}
		return
	}
	if time.Since(n.heard) < n.patience || !n.Table.Members[n.id].Voter {
		return
	}
	// No leader in sight: stand for election.
	n.campaign()
}

func (n *fakeNode) servePeer(c net.Conn) {
	if _, err := io.ReadFull(c, make([]byte, helloLen)); err != nil {
		return
	}
	dec := json.NewDecoder(c)
	for {
		var m fakeMessage
		if err := dec.Decode(&m); err != nil {
			return
		}
		n.handle(m)
	}
}

func (n *fakeNode) handle(m fakeMessage) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ghost {
		return
	}
	if m.Type == "removed" {
		// Only a table that is later than this node's own and has seen its
		// number says that the node was removed.
		if m.Table != nil && m.Table.Epoch > n.Table.Epoch && m.Table.removed(n.id) {
			n.gone(*m.Table)
		}
		return
	}
	if n.Table.removed(m.From) {
		// A node that was removed is told so and not listened to.
		table := n.Table.copy()
		n.send(m.From, fakeMessage{Type: "removed", Table: &table})
		return
	}
	if _, member := n.Table.Members[m.From]; m.Type == "join" || (!member && len(n.Table.Members) > 0 && m.Type != "append") {
		// A node that may be added one day, or that this node has not
		// heard was added. Its leader's state says so in time.
		return
	}
	changed := false
	if m.Term > n.Term {
		// Someone is ahead: whatever this node was doing is over.
		n.Term = m.Term
		n.VotedFor = 0
		n.role = fakeFollower
		n.leader = 0
		changed = true
		n.cond.Broadcast()
	}
	var reply *fakeMessage
	switch m.Type {
	case "append":
		if m.Term < n.Term {
			// A leader of the past. The answer carries the term that
			// tells it so.
			reply = &fakeMessage{Type: "ack", Term: n.Term, Seq: m.Seq}
			break
		}
		if n.role == fakeCandidate {
			n.role = fakeFollower
			n.cond.Broadcast()
		}
		n.heard = time.Now()
		n.leader = m.From
		// A leader's states only grow within its term, and those of a
		// later term are newer than anything from before, so "newer" is
		// all there is to check. An older one is a message that arrived
		// late.
		if n.Ver.less(m.Ver) {
			n.Ver = m.Ver
			n.Data = m.Data
			if n.Data == nil {
				n.Data = map[string]string{}
			}
			if m.Table != nil {
				n.adopt(*m.Table)
			}
			changed = true
		}
		reply = &fakeMessage{Type: "ack", Term: n.Term, Seq: m.Seq, Ver: n.Ver, OK: true}
	case "ack":
		if m.OK && n.role == fakeLeader && m.Term == n.Term {
			n.peerHeard[m.From] = time.Now()
			n.peerVer[m.From] = m.Ver
			if m.Seq > n.acked[m.From] {
				n.acked[m.From] = m.Seq
				n.cond.Broadcast()
			}
		}
	case "vote":
		// One vote per term, and only for a candidate that has at least
		// what this node has.
		grant := m.Term == n.Term && (n.VotedFor == 0 || n.VotedFor == m.From) && !m.Ver.less(n.Ver)
		if grant {
			n.VotedFor = m.From
			n.heard = time.Now()
			changed = true
		}
		reply = &fakeMessage{Type: "grant", Term: n.Term, OK: grant}
	case "grant":
		if m.OK && n.role == fakeCandidate && m.Term == n.Term {
			n.votes[m.From] = true
			if n.elected() {
				return
			}
		}
	case "takeover":
		// The leader wants to go: stand for election without waiting.
		if m.Term == n.Term && n.role == fakeFollower && n.Table.Members[n.id].Voter {
			n.campaign()
			return
		}
	}
	if changed {
		n.persist()
	}
	if n.Table.removed(n.id) {
		// The state this node just took has a table without it.
		n.gone(n.Table)
		return
	}
	if reply != nil {
		n.send(m.From, *reply)
	}
}

func (n *fakeNode) serveClient(c net.Conn) {
	r := bufio.NewReader(c)
	for {
		args, err := readFakeCommand(r)
		if err != nil {
			return
		}
		reply, answered := n.execute(args)
		if !answered {
			// The outcome is open, and so the client gets no answer.
			return
		}
		if _, err := io.WriteString(c, reply); err != nil {
			return
		}
	}
}

// readFakeCommand reads one command: an array of bulk strings.
func readFakeCommand(r *bufio.Reader) ([]string, error) {
	count, err := readFakeLength(r, '*')
	if err != nil {
		return nil, err
	}
	args := make([]string, count)
	for i := range args {
		length, err := readFakeLength(r, '$')
		if err != nil {
			return nil, err
		}
		body := make([]byte, length+2)
		if _, err := io.ReadFull(r, body); err != nil {
			return nil, err
		}
		args[i] = string(body[:length])
	}
	return args, nil
}

func readFakeLength(r *bufio.Reader, kind byte) (int, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return 0, err
	}
	if len(line) < 4 || line[0] != kind {
		return 0, fmt.Errorf("malformed request line %q", line)
	}
	length, err := strconv.Atoi(strings.TrimSuffix(line[1:], "\r\n"))
	if err != nil || length < 1 || length > 1<<20 {
		return 0, fmt.Errorf("malformed request line %q", line)
	}
	return length, nil
}

// execute runs one command. It returns the reply, or false if the client
// must not get one because the command's fate is open.
func (n *fakeNode) execute(args []string) (string, bool) {
	name := strings.ToUpper(args[0])
	if name == "PING" && len(args) == 1 {
		return "+PONG\r\n", true
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if name == "INFO" {
		// As much of the replication section as the harness reads. A node
		// that does not lead names no leader.
		role, leader := "slave", 0
		if n.role == fakeLeader {
			role, leader = "master", n.id
		}
		text := fmt.Sprintf("# Replication\r\nrole:%s\r\nnode_id:%d\r\nleader_node_id:%d\r\n", role, n.id, leader)
		return fmt.Sprintf("$%d\r\n%s\r\n", len(text), text), true
	}
	if name == "MEMBER" && len(args) == 2 && strings.ToUpper(args[1]) == "LIST" {
		return n.memberList(), true
	}
	if n.ghost {
		// Unsafe: a node that was removed answers reads from what it held.
		if value, present := n.Data[args[len(args)-1]]; name == "GET" && len(args) == 2 && present {
			return fmt.Sprintf("$%d\r\n%s\r\n", len(value), value), true
		} else if name == "GET" && len(args) == 2 {
			return "$-1\r\n", true
		}
		return "-READONLY this node does not serve clients\r\n", true
	}
	switch n.role {
	case fakeFollower:
		return "-READONLY this node does not serve clients\r\n", true
	case fakeCandidate:
		return "-TRYAGAIN the leader is changing\r\n", true
	}
	if name == "MEMBER" {
		return n.member(args[1:])
	}

	var reply string
	write := true
	switch {
	case name == "GET" && len(args) == 2:
		write = false
		if value, present := n.Data[args[1]]; present {
			reply = fmt.Sprintf("$%d\r\n%s\r\n", len(value), value)
		} else {
			reply = "$-1\r\n"
		}
	case name == "SET" && len(args) == 3:
		n.Data[args[1]] = args[2]
		reply = "+OK\r\n"
	case name == "SET" && len(args) == 4 && strings.ToUpper(args[3]) == "NX":
		if _, present := n.Data[args[1]]; present {
			reply = "$-1\r\n"
		} else {
			n.Data[args[1]] = args[2]
			reply = "+OK\r\n"
		}
	case name == "INCR" && len(args) == 2:
		number := int64(0)
		if value, present := n.Data[args[1]]; present {
			var err error
			if number, err = strconv.ParseInt(value, 10, 64); err != nil {
				return "-ERR value is not an integer or out of range\r\n", true
			}
		}
		number++
		n.Data[args[1]] = strconv.FormatInt(number, 10)
		reply = fmt.Sprintf(":%d\r\n", number)
	case name == "DEL" && len(args) >= 2:
		removed := 0
		for _, key := range args[1:] {
			if _, present := n.Data[key]; present {
				delete(n.Data, key)
				removed++
			}
		}
		reply = fmt.Sprintf(":%d\r\n", removed)
	case name == "MGET" && len(args) >= 2:
		write = false
		reply = fmt.Sprintf("*%d\r\n", len(args)-1)
		for _, key := range args[1:] {
			if value, present := n.Data[key]; present {
				reply += fmt.Sprintf("$%d\r\n%s\r\n", len(value), value)
			} else {
				reply += "$-1\r\n"
			}
		}
	case name == "MSET" && len(args) >= 3 && len(args)%2 == 1:
		for i := 1; i < len(args); i += 2 {
			n.Data[args[i]] = args[i+1]
		}
		reply = "+OK\r\n"
	default:
		return "-ERR unknown command or wrong number of arguments\r\n", true
	}
	if write {
		n.Ver.Index++
		n.persist()
	}

	// The two ways of answering too soon.
	if write && n.unsafe == unsafeAckEarly {
		n.broadcast()
		return reply, true
	}
	if !write && n.unsafe == unsafeStaleRead {
		return reply, true
	}

	return n.await(reply)
}

// await holds a reply back until it may go out, and returns false if it may
// not. The reply is what the state says now. It may go out once a majority
// has confirmed a round that starts now: the state is then on a majority,
// and this node was still the leader when the command came. Called with the
// lock held, which it gives up while it waits.
func (n *fakeNode) await(reply string) (string, bool) {
	term := n.Term
	seq := n.broadcast()
	deadline := time.Now().Add(fakeRoundTimeout)
	wake := time.AfterFunc(fakeRoundTimeout, func() {
		n.mu.Lock()
		n.cond.Broadcast()
		n.mu.Unlock()
	})
	defer wake.Stop()
	for {
		if n.role != fakeLeader || n.Term != term || !time.Now().Before(deadline) {
			return "", false
		}
		if n.confirmed(seq) {
			return reply, true
		}
		n.cond.Wait()
	}
}

// memberList is the reply to MEMBER LIST: what this node has, whatever it
// is to the cluster. The stand-in has one group, which it calls as many
// shards as it has threads.
func (n *fakeNode) memberList() string {
	leader := n.leader
	if n.role != fakeLeader && time.Since(n.heard) > fakeSilence {
		leader = 0
	}
	lines := []string{fmt.Sprintf("epoch=%d highest_id=%d leader=%d", n.Table.Epoch, n.Table.Highest, leader)}
	for id := 1; id <= n.Table.Highest; id++ {
		member, present := n.Table.Members[id]
		if !present {
			continue
		}
		role := "learner"
		if member.Voter {
			role = "voter"
		}
		connected := id == n.id || (id == leader && n.role != fakeLeader)
		if n.role == fakeLeader {
			connected = n.answers(id)
		}
		line := fmt.Sprintf("id=%d addr=%s role=%s shards=%d/%d connected=%d", id, member.Addr, role, n.threads, n.threads, map[bool]int{true: 1}[connected])
		if n.role == fakeLeader {
			line += fmt.Sprintf(" behind=%d", n.behind(id))
		}
		lines = append(lines, line)
	}
	reply := fmt.Sprintf("*%d\r\n", len(lines))
	for _, line := range lines {
		reply += fmt.Sprintf("$%d\r\n%s\r\n", len(line), line)
	}
	return reply
}

// behind is how many writes the member has not confirmed. Called with the
// lock held, on the leader.
func (n *fakeNode) behind(peer int) int64 {
	if has := n.peerVer[peer]; peer == n.id || has == n.Ver {
		return 0
	} else if has.Term == n.Ver.Term {
		return n.Ver.Index - has.Index
	}
	return n.Ver.Index
}

// member runs MEMBER ADD, PROMOTE and REMOVE on the leader, with the replies
// and the refusals of the server. Called with the lock held.
func (n *fakeNode) member(args []string) (string, bool) {
	if len(args) < 2 {
		return "-ERR unknown subcommand or wrong number of arguments for MEMBER\r\n", true
	}
	id, err := strconv.Atoi(args[1])
	if err != nil || id < 1 {
		return "-ERR the node id is not a positive number\r\n", true
	}
	// One change at a time, and none before the leader's first state is on
	// a majority.
	if !n.confirmed(n.conf) {
		return fmt.Sprintf("-TRYAGAIN a change of the members is in progress (epoch %d, 0 of %d shards)\r\n", n.Table.Epoch, n.threads), true
	}
	member, present := n.Table.Members[id]
	change := n.Table.copy()
	switch sub := strings.ToUpper(args[0]); {
	case sub == "ADD" && len(args) == 3:
		addr := args[2]
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return "-ERR the address is not host:port\r\n", true
		}
		if present && member.Addr == addr {
			return n.await("+OK\r\n")
		}
		if present {
			return fmt.Sprintf("-ERR node %d is a member at another address\r\n", id), true
		}
		if id <= n.Table.Highest {
			return fmt.Sprintf("-ERR node id %d has been used in this cluster; ids are never reused. The lowest free id is %d\r\n", id, n.Table.Highest+1), true
		}
		for other := 1; other <= n.Table.Highest; other++ {
			if has, present := n.Table.Members[other]; present && has.Addr == addr {
				return fmt.Sprintf("-ERR the address is that of node %d\r\n", other), true
			}
		}
		for other := 1; other <= n.Table.Highest; other++ {
			if has, present := n.Table.Members[other]; present && !has.Voter {
				return fmt.Sprintf("-ERR there is a learner already (node %d): promote or remove it first\r\n", other), true
			}
		}
		change.Members[id] = fakeMember{Addr: addr}
		change.Highest = id
		n.addrs[id] = addr
	case sub == "PROMOTE" && len(args) == 2:
		if present && member.Voter {
			return n.await("+OK\r\n")
		}
		if !present {
			return fmt.Sprintf("-ERR node %d is not a learner\r\n", id), true
		}
		if behind := n.behind(id); !n.answers(id) || behind > fakeBacklog {
			return fmt.Sprintf("-ERR node %d is not caught up: shard 0 is %d entries behind\r\n", id, behind), true
		}
		change.Members[id] = fakeMember{Addr: member.Addr, Voter: true}
	case sub == "REMOVE" && len(args) == 2:
		if !present && id <= n.Table.Highest {
			return n.await("+OK\r\n")
		}
		if !present {
			return fmt.Sprintf("-ERR node %d is not a member\r\n", id), true
		}
		delete(change.Members, id)
		if member.Voter {
			// The voters that would be left, and those of them that answer.
			answer, successor := 0, 0
			for other, has := range change.Members {
				if has.Voter && n.answers(other) {
					answer++
					if other != n.id && n.behind(other) <= n.behind(successor) {
						successor = other
					}
				}
			}
			if left := change.voters(); answer <= left/2 {
				return fmt.Sprintf("-ERR removing node %d would leave %d voters of which %d answers: the cluster would stop\r\n", id, left, answer), true
			}
			if id == n.id && n.unsafe != unsafeRemovedServes {
				// The leader does not remove itself: another voter is to
				// lead, and removes it.
				n.send(successor, fakeMessage{Type: "takeover", Term: n.Term})
				return fmt.Sprintf("-TRYAGAIN node %d is handing leadership to node %d; send the command there\r\n", n.id, successor), true
			}
		}
	default:
		return "-ERR unknown subcommand or wrong number of arguments for MEMBER\r\n", true
	}

	// The change takes effect here, and is answered when a majority of the
	// voters it leaves has it.
	change.Epoch++
	n.Table = change
	n.Ver.Index++
	n.persist()
	if _, member := n.Table.Members[id]; !member {
		table := n.Table.copy()
		n.send(id, fakeMessage{Type: "removed", Table: &table})
	}
	term := n.Term
	n.conf = n.broadcast()
	deadline := time.Now().Add(fakeRoundTimeout)
	wake := time.AfterFunc(fakeRoundTimeout, func() {
		n.mu.Lock()
		n.cond.Broadcast()
		n.mu.Unlock()
	})
	defer wake.Stop()
	for {
		if n.Term != term || !time.Now().Before(deadline) || (n.role != fakeLeader && !n.ghost) {
			return "", false
		}
		if n.confirmed(n.conf) {
			if id == n.id {
				// Unsafe: the leader has removed itself and goes on.
				n.gone(n.Table)
			}
			return "+OK\r\n", true
		}
		n.cond.Wait()
	}
}
