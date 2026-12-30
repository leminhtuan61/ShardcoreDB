package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// The arguments a node of a cluster is started with, before the ones given
// after `--` on the command line. The placeholders are filled in per node:
//
//	{id}         the node's number, from 1
//	{port}       the port for clients
//	{peers}      every member as <id>=<host>:<port>, separated by commas,
//	             with the first of the ports at which the other nodes reach
//	             it. The ports belong to the harness (see Network), and the
//	             list is the same on every node
//	{listen}     <host>:<port> with the first of the ports the node itself
//	             listens on for its peers
//	{own-peers}  as {peers}, but with the node's own entry naming the port
//	             it listens on: for a server that listens on its own entry
//	             of the list and has no option for it
//	{cluster}    the cluster's number, the same for every node
//	{data}       the node's own data directory
//	{threads}    the number of threads, the same for every node; a node
//	             listens for peers on that many consecutive ports
//	{state}      `new` at the first start of a node the cluster begins with
//	             and `join` at that of a node added later, each on an empty
//	             data directory, and `existing` at every later start
const defaultNodeArgs = "--port {port} --node-id {id} --peers {peers} --peer-listen {listen} --cluster-id {cluster} --data-dir {data} --threads {threads} --cluster-state {state}"

// What a node is to the cluster, as far as the test knows from the commands
// that were acknowledged.
const (
	roleVoter   = "voter"
	roleLearner = "learner"
	// Removed, or never added.
	roleNone = ""
)

// cluster is the servers under test: one for a standalone run, several with a
// Network between them otherwise. The nodes of a cluster can change during a
// run: `nodes` holds every node there ever was, under numbers that are never
// used twice, and `roles` which of them are members now.
type cluster struct {
	network *Network
	options options

	mu    sync.Mutex
	nodes []*processNode
	roles map[int]string
	// The numbers of the nodes that were members and are no more, with the
	// time of the history at which the removal was acknowledged.
	removed map[int]int64
	// The ports that were promised to nodes. A node that is not running
	// does not hold its ports, and must find them free when it starts.
	promised map[int]bool
}

// endpoint is a node as a client sees it.
type endpoint struct {
	id   int
	addr string
}

// newStandalone prepares a single server on a free local port, started with
// the given arguments and `--port`.
func newStandalone(o options) (*cluster, error) {
	port, listeners, err := reservePorts(1)
	if err != nil {
		return nil, err
	}
	// Restarts need a port that is known in advance, so it is picked here
	// instead of by the server.
	closeListeners(listeners)
	args := append(append([]string(nil), o.serverArgs...), "--port", strconv.Itoa(port))
	node, err := newProcessNode(1, o.bin, args, localAddr(port), filepath.Join(o.out, "server.log"), o.recovery)
	if err != nil {
		return nil, err
	}
	return &cluster{nodes: []*processNode{node}, roles: map[int]string{1: roleVoter}, removed: map[int]int64{}}, nil
}

// newCluster prepares o.nodes servers that reach each other through a
// Network. Every node gets a directory `node-<id>` under the output directory
// with its log and an empty data directory.
func newCluster(o options) (*cluster, error) {
	c := &cluster{network: newNetwork(o.nodeThreads), options: o, roles: map[int]string{}, removed: map[int]int64{}, promised: map[int]bool{}}
	for id := 1; id <= o.nodes; id++ {
		if _, err := c.reserve(roleVoter); err != nil {
			c.Close()
			return nil, err
		}
	}
	// Every node the cluster begins with knows all of them.
	for _, node := range c.nodes {
		c.fill(node)
	}
	return c, nil
}

// reserve makes the next node: its number, its ports, its place in the
// Network and its directory. Its arguments are filled in later, when it is
// known which nodes it is to be told of.
func (c *cluster) reserve(role string) (*processNode, error) {
	o := c.options
	// The ports of the node stay reserved until those of the network are
	// chosen, so that no port is handed out twice.
	clientPort, clientListeners, err := reserveOther(1, c.promised)
	if err != nil {
		return nil, err
	}
	defer closeListeners(clientListeners)
	peerPort, peerListeners, err := reserveOther(o.nodeThreads, c.promised)
	if err != nil {
		return nil, err
	}
	defer closeListeners(peerListeners)
	c.promised[clientPort] = true
	for i := 0; i < o.nodeThreads; i++ {
		c.promised[peerPort+i] = true
	}

	c.mu.Lock()
	id := len(c.nodes) + 1
	c.mu.Unlock()
	if err := c.network.Add(id, peerPort, c.promised); err != nil {
		return nil, err
	}
	dir := filepath.Join(o.out, "node-"+strconv.Itoa(id))
	data := filepath.Join(dir, "data")
	// What an earlier run left behind would be taken for this cluster's
	// own past.
	if err := os.RemoveAll(data); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(data, 0o755); err != nil {
		return nil, err
	}
	node, err := newProcessNode(id, o.bin, nil, localAddr(clientPort), filepath.Join(dir, "server.log"), o.recovery)
	if err != nil {
		return nil, err
	}
	node.data = data
	node.listen = localAddr(peerPort)
	node.peerAddr = localAddr(c.network.Port(id))
	c.mu.Lock()
	c.nodes = append(c.nodes, node)
	c.roles[id] = role
	c.mu.Unlock()
	return node, nil
}

// fill sets the arguments of a node that has not been started yet. Its
// peers are the members of the moment and the node itself.
func (c *cluster) fill(node *processNode) {
	o := c.options
	var peers, ownPeers []string
	for _, member := range c.all() {
		if member.id != node.id && c.Role(member.id) == roleNone {
			continue
		}
		peers = append(peers, fmt.Sprintf("%d=%s", member.id, member.peerAddr))
		if member.id == node.id {
			ownPeers = append(ownPeers, fmt.Sprintf("%d=%s", member.id, member.listen))
		} else {
			ownPeers = append(ownPeers, fmt.Sprintf("%d=%s", member.id, member.peerAddr))
		}
	}
	fill := strings.NewReplacer(
		"{id}", strconv.Itoa(node.id),
		"{port}", node.addr[strings.LastIndexByte(node.addr, ':')+1:],
		"{peers}", strings.Join(peers, ","),
		"{own-peers}", strings.Join(ownPeers, ","),
		"{listen}", node.listen,
		"{cluster}", strconv.Itoa(o.clusterID),
		"{data}", node.data,
		"{threads}", strconv.Itoa(o.nodeThreads),
	)
	template := append(strings.Fields(o.nodeArgs), o.serverArgs...)
	node.args = make([]string, len(template))
	for i, arg := range template {
		node.args[i] = fill.Replace(arg)
	}
}

// Join prepares a node that is to be added to the cluster under a number
// that no node has had: its first start is one with `--cluster-state join`.
// It is no member until SetRole says so, and it is not started.
func (c *cluster) Join() (*processNode, error) {
	node, err := c.reserve(roleNone)
	if err != nil {
		return nil, err
	}
	node.first = "join"
	c.fill(node)
	return node, nil
}

// all returns every node there ever was.
func (c *cluster) all() []*processNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*processNode(nil), c.nodes...)
}

// node returns the node with the number.
func (c *cluster) node(id int) *processNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	if id < 1 || id > len(c.nodes) {
		return nil
	}
	return c.nodes[id-1]
}

// Role says what the node is to the cluster.
func (c *cluster) Role(id int) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.roles[id]
}

// SetRole records what a node has become by a command that was
// acknowledged.
func (c *cluster) SetRole(id int, role string) {
	c.mu.Lock()
	c.roles[id] = role
	c.mu.Unlock()
}

// Remove records that the removal of a node was acknowledged at the given
// time of the history. The node is no member from here on: clients, faults
// and the wait for the cluster leave it alone.
func (c *cluster) Remove(id int, at int64) {
	c.mu.Lock()
	c.roles[id] = roleNone
	c.removed[id] = at
	c.mu.Unlock()
}

// Removed returns the nodes that were removed, and when.
func (c *cluster) Removed() map[int]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	removed := make(map[int]int64, len(c.removed))
	for id, at := range c.removed {
		removed[id] = at
	}
	return removed
}

// members returns the nodes that are members now, in the order of their
// numbers.
func (c *cluster) members() []*processNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	var members []*processNode
	for _, node := range c.nodes {
		if c.roles[node.id] != roleNone {
			members = append(members, node)
		}
	}
	return members
}

// voters returns the numbers of the members that vote.
func (c *cluster) voters() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var voters []int
	for _, node := range c.nodes {
		if c.roles[node.id] == roleVoter {
			voters = append(voters, node.id)
		}
	}
	return voters
}

// Start starts every member and returns once all of them answer PING.
func (c *cluster) Start() error {
	members := c.members()
	errs := make([]error, len(members))
	var started sync.WaitGroup
	for i, node := range members {
		started.Add(1)
		go func() {
			defer started.Done()
			errs[i] = node.Start()
		}()
	}
	started.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// Close ends every node and the network between them.
func (c *cluster) Close() {
	for _, node := range c.all() {
		node.Close()
	}
	if c.network != nil {
		c.network.Close()
	}
}

// Gone returns an error for every node that has ended without the test
// ending it. A node that was removed from the cluster ends by itself.
func (c *cluster) Gone() error {
	var errs []error
	for _, node := range c.all() {
		errs = append(errs, node.gone())
	}
	return errors.Join(errs...)
}

// Nodes returns the members of the moment as the nemeses see them.
func (c *cluster) Nodes() []Node {
	members := c.members()
	nodes := make([]Node, len(members))
	for i, node := range members {
		nodes[i] = node
	}
	return nodes
}

// Endpoints returns the members of the moment as the clients see them.
func (c *cluster) Endpoints() []endpoint {
	members := c.members()
	endpoints := make([]endpoint, len(members))
	for i, node := range members {
		endpoints[i] = endpoint{node.id, node.addr}
	}
	return endpoints
}

// Addrs returns the client address of every member, in the order of their
// numbers.
func (c *cluster) Addrs() []string {
	var addrs []string
	for _, node := range c.members() {
		addrs = append(addrs, node.addr)
	}
	return addrs
}
