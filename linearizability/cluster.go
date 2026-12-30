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
//	{id}        the node's number, from 1
//	{port}      the port for clients
//	{peers}     every node as <id>=<host>:<port>, separated by commas: the
//	            node itself with the first of its own peer ports, the others
//	            with the first of the ports at which this node reaches them
//	            (which belong to the harness, see Network)
//	{cluster}   the cluster's number, the same for every node
//	{data}      the node's own data directory
//	{threads}   the number of threads, the same for every node; a node
//	            listens for peers on that many consecutive ports
//	{state}     `new` at the node's first start, on its empty data
//	            directory, and `existing` at every later one
const defaultNodeArgs = "--port {port} --node-id {id} --peers {peers} --cluster-id {cluster} --data-dir {data} --threads {threads} --cluster-state {state}"

// cluster is the servers under test: one for a standalone run, several with a
// Network between them otherwise.
type cluster struct {
	nodes   []*processNode
	network *Network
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
	return &cluster{nodes: []*processNode{node}}, nil
}

// newCluster prepares o.nodes servers that reach each other through a
// Network. Every node gets a directory `node-<id>` under the output directory
// with its log and an empty data directory.
func newCluster(o options) (*cluster, error) {
	ids := make([]int, o.nodes)
	for i := range ids {
		ids[i] = i + 1
	}

	// The ports of the nodes themselves stay reserved until those of the
	// network are chosen, so that no port is handed out twice.
	clientPorts, peerPorts := map[int]int{}, map[int]int{}
	var held []interface{ Close() error }
	release := func() {
		for _, listener := range held {
			_ = listener.Close()
		}
		held = nil
	}
	defer release()
	for _, id := range ids {
		port, listeners, err := reservePorts(1)
		if err != nil {
			return nil, err
		}
		clientPorts[id] = port
		for _, listener := range listeners {
			held = append(held, listener)
		}
		port, listeners, err = reservePorts(o.nodeThreads)
		if err != nil {
			return nil, err
		}
		peerPorts[id] = port
		for _, listener := range listeners {
			held = append(held, listener)
		}
	}
	network, err := newNetwork(ids, o.nodeThreads, peerPorts)
	if err != nil {
		return nil, err
	}
	c := &cluster{network: network}

	template := append(strings.Fields(o.nodeArgs), o.serverArgs...)
	for _, id := range ids {
		dir := filepath.Join(o.out, "node-"+strconv.Itoa(id))
		data := filepath.Join(dir, "data")
		// What an earlier run left behind would be taken for this
		// cluster's own past.
		if err := os.RemoveAll(data); err != nil {
			c.Close()
			return nil, err
		}
		if err := os.MkdirAll(data, 0o755); err != nil {
			c.Close()
			return nil, err
		}
		peers := make([]string, len(ids))
		for i, peer := range ids {
			port := peerPorts[peer]
			if peer != id {
				port = network.Port(id, peer)
			}
			peers[i] = fmt.Sprintf("%d=%s", peer, localAddr(port))
		}
		fill := strings.NewReplacer(
			"{id}", strconv.Itoa(id),
			"{port}", strconv.Itoa(clientPorts[id]),
			"{peers}", strings.Join(peers, ","),
			"{cluster}", strconv.Itoa(o.clusterID),
			"{data}", data,
			"{threads}", strconv.Itoa(o.nodeThreads),
		)
		args := make([]string, len(template))
		for i, arg := range template {
			args[i] = fill.Replace(arg)
		}
		node, err := newProcessNode(id, o.bin, args, localAddr(clientPorts[id]), filepath.Join(dir, "server.log"), o.recovery)
		if err != nil {
			c.Close()
			return nil, err
		}
		node.data = data
		c.nodes = append(c.nodes, node)
	}
	return c, nil
}

// Start starts every node and returns once all of them answer PING.
func (c *cluster) Start() error {
	errs := make([]error, len(c.nodes))
	var started sync.WaitGroup
	for i, node := range c.nodes {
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
	for _, node := range c.nodes {
		node.Close()
	}
	if c.network != nil {
		c.network.Close()
	}
}

// Gone returns an error for every node that has ended without the test
// ending it.
func (c *cluster) Gone() error {
	var errs []error
	for _, node := range c.nodes {
		errs = append(errs, node.gone())
	}
	return errors.Join(errs...)
}

// Nodes returns the nodes as the nemeses see them.
func (c *cluster) Nodes() []Node {
	nodes := make([]Node, len(c.nodes))
	for i, node := range c.nodes {
		nodes[i] = node
	}
	return nodes
}

// Addrs returns the client address of every node, in the order of their
// numbers.
func (c *cluster) Addrs() []string {
	addrs := make([]string, len(c.nodes))
	for i, node := range c.nodes {
		addrs[i] = node.Addr()
	}
	return addrs
}
