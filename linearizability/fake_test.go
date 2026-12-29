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
// on a majority, for a read that the node was still the leader. `--unsafe`
// removes one of the two, which the checker has to notice:
//
//	--unsafe ack-early    a write is acknowledged as soon as the leader has it
//	--unsafe stale-read   a read is answered without confirming leadership

const (
	unsafeAckEarly  = "ack-early"
	unsafeStaleRead = "stale-read"

	fakeHeartbeat = 50 * time.Millisecond
	// How long a round may wait for a majority before the client is left
	// without an answer.
	fakeRoundTimeout = 2 * time.Second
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

type fakeMessage struct {
	// "append": the leader's state, also its heartbeat. "ack": the answer.
	// "vote": a candidate asks for a vote. "grant": the answer.
	Type string            `json:"type"`
	From int               `json:"from"`
	Term int64             `json:"term"`
	Seq  int64             `json:"seq,omitempty"`
	Ver  fakeVersion       `json:"ver"`
	Data map[string]string `json:"data,omitempty"`
	OK   bool              `json:"ok,omitempty"`
}

// fakeDurable is what a node must not forget.
type fakeDurable struct {
	Term     int64             `json:"term"`
	VotedFor int               `json:"voted_for"`
	Ver      fakeVersion       `json:"ver"`
	Data     map[string]string `json:"data"`
}

const (
	fakeFollower = iota
	fakeCandidate
	fakeLeader
)

type fakeNode struct {
	id        int
	peers     map[int]chan fakeMessage
	size      int // nodes in the cluster
	unsafe    string
	statePath string

	mu   sync.Mutex
	cond *sync.Cond
	fakeDurable
	role int
	// The leader numbers its rounds; acked is the highest round each peer
	// has confirmed in the current term.
	seq      int64
	acked    map[int]int64
	sent     time.Time
	votes    map[int]bool
	heard    time.Time
	patience time.Duration
}

func fakeMain(args []string) error {
	var id, port, threads int
	var peersArg, dataDir, unsafe string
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
			_, err = strconv.Atoi(value)
		case "--peers":
			peersArg = value
		case "--data-dir":
			dataDir = value
		case "--cluster-state":
			state = value
			if state != "new" && state != "existing" {
				err = fmt.Errorf("unknown state")
			}
		case "--unsafe":
			unsafe = value
			if unsafe != unsafeAckEarly && unsafe != unsafeStaleRead {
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

	// As the server: an empty directory is taken for a new cluster only,
	// and a directory that was taken is not the start of one.
	marker := filepath.Join(dataDir, "node.meta")
	_, err := os.Stat(marker)
	if taken := err == nil; taken != (state == "existing") {
		return fmt.Errorf("--cluster-state %s on a data directory that was taken before: %v", state, taken)
	}

	n := &fakeNode{
		id:        id,
		peers:     map[int]chan fakeMessage{},
		unsafe:    unsafe,
		statePath: filepath.Join(dataDir, "state.json"),
		acked:     map[int]int64{},
		heard:     time.Now(),
		patience:  fakeElectionTimeout(),
	}
	n.cond = sync.NewCond(&n.mu)
	n.Data = map[string]string{}
	if saved, err := os.ReadFile(n.statePath); err == nil {
		if err := json.Unmarshal(saved, &n.fakeDurable); err != nil {
			return fmt.Errorf("%s: %v", n.statePath, err)
		}
	} else if !os.IsNotExist(err) {
		return err
	}

	ownPort := 0
	for _, entry := range strings.Split(peersArg, ",") {
		name, addr, ok := strings.Cut(entry, "=")
		peer, err := strconv.Atoi(name)
		if !ok || err != nil {
			return fmt.Errorf("--peers: malformed entry %q", entry)
		}
		host, portText, err := net.SplitHostPort(addr)
		if err != nil {
			return fmt.Errorf("--peers: %v", err)
		}
		base, err := strconv.Atoi(portText)
		if err != nil {
			return fmt.Errorf("--peers: %v", err)
		}
		n.size++
		if peer == id {
			ownPort = base
			continue
		}
		queue := make(chan fakeMessage, 64)
		n.peers[peer] = queue
		go n.sendTo(host, base, threads, queue)
	}
	if ownPort == 0 {
		return fmt.Errorf("--peers does not list node %d", id)
	}

	// Peers are heard on one port per thread, clients on the client port.
	for i := 0; i < threads; i++ {
		listener, err := net.Listen("tcp", localAddr(ownPort+i))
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
	// a start that fails on a port that is taken leaves it as it was.
	if err := os.WriteFile(marker, []byte(strconv.Itoa(id)), 0o644); err != nil {
		return err
	}
	go serveListener(listener, n.serveClient)
	fmt.Printf("fake node %d of %d, %d threads, clients on port %d, peers on port %d, mode %q\n",
		id, n.size, threads, port, ownPort, unsafe)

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
func (n *fakeNode) sendTo(host string, base, threads int, queue chan fakeMessage) {
	var c net.Conn
	var enc *json.Encoder
	for m := range queue {
		if c == nil {
			// Any of the peer's ports will do.
			addr := net.JoinHostPort(host, strconv.Itoa(base+rand.Intn(threads)))
			opened, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
			if err != nil {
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

// send queues a message for a peer. Called with the lock held.
func (n *fakeNode) send(peer int, m fakeMessage) {
	m.From = n.id
	select {
	case n.peers[peer] <- m:
	default:
	}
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

// broadcast starts a round: the leader sends its state to every peer. It
// returns the round's number. Called with the lock held.
func (n *fakeNode) broadcast() int64 {
	n.seq++
	n.sent = time.Now()
	for peer := range n.peers {
		data := make(map[string]string, len(n.Data))
		for key, value := range n.Data {
			data[key] = value
		}
		n.send(peer, fakeMessage{Type: "append", Term: n.Term, Seq: n.seq, Ver: n.Ver, Data: data})
	}
	return n.seq
}

// confirmed reports whether a majority, the leader included, has confirmed
// the round or a later one. Called with the lock held.
func (n *fakeNode) confirmed(seq int64) bool {
	count := 1
	for _, acked := range n.acked {
		if acked >= seq {
			count++
		}
	}
	return count > n.size/2
}

func (n *fakeNode) tick() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role == fakeLeader {
		if time.Since(n.sent) >= fakeHeartbeat {
			n.broadcast()
		}
		return
	}
	if time.Since(n.heard) < n.patience {
		return
	}
	// No leader in sight: stand for election.
	n.Term++
	n.VotedFor = n.id
	n.role = fakeCandidate
	n.votes = map[int]bool{}
	n.heard = time.Now()
	n.patience = fakeElectionTimeout()
	n.persist()
	n.cond.Broadcast()
	for peer := range n.peers {
		n.send(peer, fakeMessage{Type: "vote", Term: n.Term, Ver: n.Ver})
	}
}

func (n *fakeNode) servePeer(c net.Conn) {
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
	if _, known := n.peers[m.From]; !known {
		return
	}
	changed := false
	if m.Term > n.Term {
		// Someone is ahead: whatever this node was doing is over.
		n.Term = m.Term
		n.VotedFor = 0
		n.role = fakeFollower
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
			changed = true
		}
		reply = &fakeMessage{Type: "ack", Term: n.Term, Seq: m.Seq, OK: true}
	case "ack":
		if m.OK && n.role == fakeLeader && m.Term == n.Term && m.Seq > n.acked[m.From] {
			n.acked[m.From] = m.Seq
			n.cond.Broadcast()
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
			if len(n.votes)+1 > n.size/2 {
				// Elected. The first state of the term is the old one
				// under a new version, and nothing is answered before a
				// majority has it.
				n.role = fakeLeader
				n.Ver = fakeVersion{Term: n.Term, Index: n.Ver.Index + 1}
				n.acked = map[int]int64{}
				n.persist()
				n.broadcast()
				n.cond.Broadcast()
				return
			}
		}
	}
	if changed {
		n.persist()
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
	switch n.role {
	case fakeFollower:
		return "-READONLY this node does not serve clients\r\n", true
	case fakeCandidate:
		return "-TRYAGAIN the leader is changing\r\n", true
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

	// The reply is what the state says now. It may go out once a majority
	// has confirmed a round that starts now: the state is then on a
	// majority, and this node was still the leader when the command came.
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
