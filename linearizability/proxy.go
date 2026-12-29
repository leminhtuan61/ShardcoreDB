package main

import (
	"fmt"
	"math/rand"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Network stands between the nodes of a cluster. Every node is told to reach
// each of its peers at a port of the Network, which forwards to the peer's
// real port, so the harness can disturb the traffic of every directed link
// without any privilege:
//
//   - Cut holds the traffic back. Connections stay open and nothing arrives,
//     as if every packet were lost; what was sent is delivered when the link
//     heals, as TCP would retransmit it. A connection attempt during a cut
//     hangs and fails when the link heals.
//   - Drop breaks the link: the connections between the two nodes are closed,
//     what was in flight is lost, and new connections are closed at once.
//   - Delay delivers everything late by at least the given time, and each
//     piece by a random time up to the jitter on top of it. Order is kept, as
//     TCP keeps it.
//   - Heal ends all three.
//
// A link has a direction. The traffic from node a to node b is everything a
// sends to b, whichever of the two opened the connection: the requests on a
// connection that a opened and the replies on one that b opened.
type Network struct {
	ids     []int
	threads int
	// The first of the real peer ports of every node.
	targets map[int]int
	// The first of the ports at which `from` reaches `to`.
	bases     map[[2]int]int
	links     map[[2]int]*link
	listeners []net.Listener

	mu     sync.Mutex
	conns  map[*proxyConn]struct{}
	closed bool
}

const (
	linkOpen = iota
	linkCut
	linkDrop
)

// link is the state of the traffic in one direction between two nodes.
type link struct {
	mu    sync.Mutex
	mode  int
	delay time.Duration
	// Every piece of traffic is late by the delay and a random part of the
	// jitter.
	jitter time.Duration
	// Closed and replaced whenever the state changes.
	changed chan struct{}
	// Bytes delivered so far.
	bytes atomic.Int64
}

func (l *link) set(mode int, delay, jitter time.Duration) {
	l.mu.Lock()
	l.mode, l.delay, l.jitter = mode, delay, jitter
	close(l.changed)
	l.changed = make(chan struct{})
	l.mu.Unlock()
}

func (l *link) state() (int, time.Duration, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.mode, l.delay, l.changed
}

// timing returns the link's delay and jitter.
func (l *link) timing() (time.Duration, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.delay, l.jitter
}

// pass waits while the link is cut. It returns how late the next piece of
// traffic is to be, and false if the link is broken or the connection is
// gone.
func (l *link) pass(done <-chan struct{}) (time.Duration, bool) {
	for {
		mode, delay, changed := l.state()
		switch mode {
		case linkOpen:
			if _, jitter := l.timing(); jitter > 0 {
				delay += time.Duration(rand.Int63n(int64(jitter) + 1))
			}
			return delay, true
		case linkDrop:
			return 0, false
		}
		select {
		case <-changed:
		case <-done:
			return 0, false
		}
	}
}

// proxyConn is one connection between two nodes: the half that `from` opened
// to the Network and the half the Network opened to `to`.
type proxyConn struct {
	from, to int
	client   net.Conn
	done     chan struct{}

	mu     sync.Mutex
	server net.Conn
	closed bool
}

func (c *proxyConn) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	close(c.done)
	_ = c.client.Close()
	if c.server != nil {
		_ = c.server.Close()
	}
}

// attach adds the second half. It reports false, and closes that half, if
// the connection was closed in the meantime.
func (c *proxyConn) attach(server net.Conn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		_ = server.Close()
		return false
	}
	c.server = server
	return true
}

func localAddr(port int) string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
}

// The ports of the nodes and of the Network are taken from this range, at
// random. It lies below the ports that Linux and macOS hand out to outgoing
// connections: a node that is killed must find its ports free when it is
// started again, and a port from the system's own range can be the source
// port of somebody's connection by then.
const (
	firstPort = 10000
	lastPort  = 32000
)

// reservePorts finds `count` consecutive free local ports and returns the
// first one together with listeners that hold all of them.
func reservePorts(count int) (int, []net.Listener, error) {
	var lastErr error
	for attempt := 0; attempt < 200; attempt++ {
		base := firstPort + rand.Intn(lastPort-firstPort-count)
		var listeners []net.Listener
		var err error
		for i := 0; i < count && err == nil; i++ {
			var next net.Listener
			if next, err = net.Listen("tcp", localAddr(base+i)); err == nil {
				listeners = append(listeners, next)
			}
		}
		if err == nil {
			return base, listeners, nil
		}
		lastErr = err
		closeListeners(listeners)
	}
	return 0, nil, fmt.Errorf("no %d consecutive free ports: %w", count, lastErr)
}

func closeListeners(listeners []net.Listener) {
	for _, listener := range listeners {
		_ = listener.Close()
	}
}

// newNetwork opens the ports for every ordered pair of nodes. Node `to`
// listens for its peers on `threads` consecutive ports starting at
// targets[to]; the port with the same offset from Port(from, to) leads there.
func newNetwork(ids []int, threads int, targets map[int]int) (*Network, error) {
	n := &Network{
		ids:     append([]int(nil), ids...),
		threads: threads,
		targets: targets,
		bases:   map[[2]int]int{},
		links:   map[[2]int]*link{},
		conns:   map[*proxyConn]struct{}{},
	}
	for _, from := range ids {
		for _, to := range ids {
			if from == to {
				continue
			}
			n.links[[2]int{from, to}] = &link{changed: make(chan struct{})}
			base, listeners, err := reservePorts(threads)
			if err != nil {
				n.Close()
				return nil, err
			}
			n.bases[[2]int{from, to}] = base
			n.listeners = append(n.listeners, listeners...)
		}
	}
	// Connections are taken only now that the maps above no longer change.
	next := 0
	for _, from := range ids {
		for _, to := range ids {
			if from == to {
				continue
			}
			for offset := 0; offset < threads; offset++ {
				go n.accept(n.listeners[next], from, to, offset)
				next++
			}
		}
	}
	return n, nil
}

// Port is the first of the ports at which node `from` reaches node `to`.
func (n *Network) Port(from, to int) int {
	return n.bases[[2]int{from, to}]
}

func (n *Network) link(from, to int) *link {
	l := n.links[[2]int{from, to}]
	if l == nil {
		panic(fmt.Sprintf("no link from node %d to node %d", from, to))
	}
	return l
}

// Cut holds back the traffic from one node to another until Heal.
func (n *Network) Cut(from, to int) {
	l := n.link(from, to)
	delay, jitter := l.timing()
	l.set(linkCut, delay, jitter)
}

// Drop breaks the link from one node to another until Heal, and with it
// every connection between the two.
func (n *Network) Drop(from, to int) {
	l := n.link(from, to)
	delay, jitter := l.timing()
	l.set(linkDrop, delay, jitter)
	n.mu.Lock()
	var broken []*proxyConn
	for c := range n.conns {
		if (c.from == from && c.to == to) || (c.from == to && c.to == from) {
			broken = append(broken, c)
		}
	}
	n.mu.Unlock()
	for _, c := range broken {
		c.close()
	}
}

// Delay makes the traffic from one node to another arrive late by at least
// the given time, and each piece of it by a random time up to `jitter` more,
// until Heal. It does not end a Cut or a Drop.
func (n *Network) Delay(from, to int, delay, jitter time.Duration) {
	l := n.link(from, to)
	mode, _, _ := l.state()
	l.set(mode, delay, jitter)
}

// Heal lets the traffic from one node to another pass again, undelayed.
func (n *Network) Heal(from, to int) {
	n.link(from, to).set(linkOpen, 0, 0)
}

// HealAll heals every link.
func (n *Network) HealAll() {
	for _, l := range n.links {
		l.set(linkOpen, 0, 0)
	}
}

// Delivered is the number of bytes that have arrived over the link from one
// node to another.
func (n *Network) Delivered(from, to int) int64 {
	return n.link(from, to).bytes.Load()
}

// Close closes every port and every connection.
func (n *Network) Close() {
	n.mu.Lock()
	n.closed = true
	conns := make([]*proxyConn, 0, len(n.conns))
	for c := range n.conns {
		conns = append(conns, c)
	}
	n.mu.Unlock()
	closeListeners(n.listeners)
	for _, c := range conns {
		c.close()
	}
}

func (n *Network) accept(listener net.Listener, from, to, offset int) {
	for {
		client, err := listener.Accept()
		if err != nil {
			return
		}
		c := &proxyConn{from: from, to: to, client: client, done: make(chan struct{})}
		n.mu.Lock()
		if n.closed {
			n.mu.Unlock()
			_ = client.Close()
			return
		}
		n.conns[c] = struct{}{}
		n.mu.Unlock()
		go func() {
			n.serve(c, offset)
			c.close()
			n.mu.Lock()
			delete(n.conns, c)
			n.mu.Unlock()
		}()
	}
}

// serve carries one connection until either side or a fault ends it.
func (n *Network) serve(c *proxyConn, offset int) {
	forward, backward := n.link(c.from, c.to), n.link(c.to, c.from)

	// A connection needs both directions to come about. If one of them is
	// cut, the attempt hangs, and it has failed by the time the link heals.
	forwardMode, _, forwardChanged := forward.state()
	backwardMode, _, backwardChanged := backward.state()
	if forwardMode == linkDrop || backwardMode == linkDrop {
		return
	}
	if forwardMode == linkCut || backwardMode == linkCut {
		select {
		case <-forwardChanged:
		case <-backwardChanged:
		case <-c.done:
		}
		return
	}

	server, err := net.DialTimeout("tcp", localAddr(n.targets[c.to]+offset), time.Second)
	if err != nil {
		// The node is down.
		return
	}
	if !c.attach(server) {
		return
	}

	go func() {
		pipe(c, c.client, server, forward)
		c.close()
	}()
	pipe(c, server, c.client, backward)
}

// pipe carries what src sends to dst, as the link allows.
func pipe(c *proxyConn, src, dst net.Conn, l *link) {
	buf := make([]byte, 32*1024)
	for {
		count, err := src.Read(buf)
		if count > 0 {
			arrived := time.Now()
			delay, ok := l.pass(c.done)
			if !ok {
				return
			}
			if wait := time.Until(arrived.Add(delay)); delay > 0 && wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-c.done:
					timer.Stop()
					return
				}
			}
			if _, err := dst.Write(buf[:count]); err != nil {
				return
			}
			l.bytes.Add(int64(count))
		}
		if err != nil {
			return
		}
	}
}
