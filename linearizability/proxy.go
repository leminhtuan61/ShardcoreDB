package main

import (
	"encoding/binary"
	"fmt"
	"io"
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
// without any privilege. A node has one address in the Network, the same for
// every node that dials it: a cluster whose members change hands the address
// of a new member to all the others. Which node a connection comes from, the
// Network reads from the handshake the dialling node begins with (see
// helloNode).
//
// What it does to a link:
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
	threads int

	mu sync.Mutex
	// The first of the real peer ports of every node.
	targets map[int]int
	// The first of the ports at which the other nodes reach a node.
	bases map[int]int
	// The links, each made when it is first asked for.
	links     map[[2]int]*link
	listeners []net.Listener
	conns     map[*proxyConn]struct{}
	closed    bool
	// The first handshake that the Network could not read, if any.
	unknown string
}

// A connection between two nodes begins with 64 bytes in which the dialling
// node says who it is: the magic number of the protocol in the first 8, the
// version of the protocol in the next 4, and the node's number in bytes 32 to
// 40, integers little-endian. The Network reads no more of the protocol than
// that, and passes the bytes on as they are. A handshake with another magic
// number or version is one the Network cannot tell the node from: the
// connection is closed, and the run is of no use (see Unusable).
const (
	helloLen     = 64
	helloVersion = 2
)

var helloMagic = []byte("SCDBPEER")

// How long a node may take to send its handshake after it has connected.
const helloTimeout = 10 * time.Second

// helloNode returns the number of the node that sent the handshake, or what
// is wrong with the handshake.
func helloNode(hello []byte) (int, error) {
	if len(hello) < helloLen || string(hello[:len(helloMagic)]) != string(helloMagic) {
		return 0, fmt.Errorf("a connection between nodes began with %q, not with %q", hello[:min(len(hello), len(helloMagic))], helloMagic)
	}
	if version := binary.LittleEndian.Uint32(hello[8:12]); version != helloVersion {
		return 0, fmt.Errorf("a connection between nodes began with a handshake of version %d; the test knows version %d", version, helloVersion)
	}
	node := binary.LittleEndian.Uint64(hello[32:40])
	if node == 0 || node > 1<<31 {
		return 0, fmt.Errorf("a connection between nodes began with a handshake of node %d", node)
	}
	return int(node), nil
}

// newHello is a handshake that names the node and nothing else, which is
// all the Network reads of it.
func newHello(node int) []byte {
	hello := make([]byte, helloLen)
	copy(hello, helloMagic)
	binary.LittleEndian.PutUint32(hello[8:12], helloVersion)
	binary.LittleEndian.PutUint64(hello[32:40], uint64(node))
	return hello
}

// Unusable returns an error if a node began a connection in a way the
// Network does not know. It could not tell which link the connection
// belongs to, so the faults of the run did not do what the history says.
func (n *Network) Unusable() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.unknown == "" {
		return nil
	}
	return fmt.Errorf("the network between the nodes cannot be used: %s", n.unknown)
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
// to the Network and the half the Network opened to `to`. `from` is 0 until
// the handshake has said who dialled; it is written with the Network's lock
// held.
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

// reserveOther is reservePorts for ports of which none is in `avoid`.
func reserveOther(count int, avoid map[int]bool) (int, []net.Listener, error) {
	for attempt := 0; ; attempt++ {
		base, listeners, err := reservePorts(count)
		if err != nil {
			return 0, nil, err
		}
		clash := false
		for i := 0; i < count; i++ {
			clash = clash || avoid[base+i]
		}
		if !clash {
			return base, listeners, nil
		}
		closeListeners(listeners)
		if attempt == 50 {
			return 0, nil, fmt.Errorf("no %d consecutive free ports that no node was promised", count)
		}
	}
}

func closeListeners(listeners []net.Listener) {
	for _, listener := range listeners {
		_ = listener.Close()
	}
}

// newNetwork is a Network without nodes, for nodes that listen for their
// peers on `threads` consecutive ports each.
func newNetwork(threads int) *Network {
	return &Network{
		threads: threads,
		targets: map[int]int{},
		bases:   map[int]int{},
		links:   map[[2]int]*link{},
		conns:   map[*proxyConn]struct{}{},
	}
}

// Add opens the ports at which the other nodes reach node `id`, which
// listens for its peers on the ports starting at `target`: the port with the
// same offset from Port(id) leads there. A node keeps its ports for as long
// as the Network lasts, also when it is no longer a member of the cluster.
// None of the ports in `avoid` is taken: they are promised to nodes that may
// not be running at the moment.
func (n *Network) Add(id, target int, avoid map[int]bool) error {
	base, listeners, err := reserveOther(n.threads, avoid)
	if err != nil {
		return err
	}
	n.mu.Lock()
	if _, known := n.bases[id]; known || n.closed {
		n.mu.Unlock()
		closeListeners(listeners)
		return fmt.Errorf("node %d cannot be added to the network: it is there already, or the network is closed", id)
	}
	n.targets[id], n.bases[id] = target, base
	n.listeners = append(n.listeners, listeners...)
	n.mu.Unlock()
	for offset, listener := range listeners {
		go n.accept(listener, id, offset)
	}
	return nil
}

// Port is the first of the ports at which the other nodes reach node `to`.
func (n *Network) Port(to int) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.bases[to]
}

// link is the state of the traffic from one node to another.
func (n *Network) link(from, to int) *link {
	n.mu.Lock()
	defer n.mu.Unlock()
	key := [2]int{from, to}
	l := n.links[key]
	if l == nil {
		l = &link{changed: make(chan struct{})}
		n.links[key] = l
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
	n.mu.Lock()
	links := make([]*link, 0, len(n.links))
	for _, l := range n.links {
		links = append(links, l)
	}
	n.mu.Unlock()
	for _, l := range links {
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
	listeners := n.listeners
	n.mu.Unlock()
	closeListeners(listeners)
	for _, c := range conns {
		c.close()
	}
}

func (n *Network) accept(listener net.Listener, to, offset int) {
	for {
		client, err := listener.Accept()
		if err != nil {
			return
		}
		c := &proxyConn{to: to, client: client, done: make(chan struct{})}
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
	// Who is calling. What a node sends before that is said belongs to no
	// link; a connection that does not begin with a handshake is not one of
	// a node.
	hello := make([]byte, helloLen)
	_ = c.client.SetReadDeadline(time.Now().Add(helloTimeout))
	if _, err := io.ReadFull(c.client, hello); err != nil {
		return
	}
	_ = c.client.SetReadDeadline(time.Time{})
	from, err := helloNode(hello)
	if err == nil && from == c.to {
		err = fmt.Errorf("node %d dialled itself", from)
	}
	n.mu.Lock()
	if err != nil {
		if n.unknown == "" {
			n.unknown = fmt.Sprintf("%v (on a port of node %d)", err, c.to)
		}
		n.mu.Unlock()
		return
	}
	c.from = from
	target := n.targets[c.to]
	n.mu.Unlock()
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

	server, err := net.DialTimeout("tcp", localAddr(target+offset), time.Second)
	if err != nil {
		// The node is down.
		return
	}
	if !c.attach(server) {
		return
	}

	go func() {
		// The handshake is the first thing the link carries.
		if delay, ok := forward.pass(c.done); ok {
			if delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-c.done:
					timer.Stop()
					return
				}
			}
			if _, err := server.Write(hello); err == nil {
				forward.bytes.Add(helloLen)
				pipe(c, c.client, server, forward)
			}
		}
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
