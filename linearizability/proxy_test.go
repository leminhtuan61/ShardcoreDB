package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// echoNode stands for a node's peer ports: it answers every line with the
// same line, prefixed by its number and the port's offset, and reports what
// it received.
type echoNode struct {
	id        int
	base      int
	listeners []net.Listener
	received  chan string
}

func startEchoNode(t *testing.T, id, threads int) *echoNode {
	t.Helper()
	base, listeners, err := reservePorts(threads)
	if err != nil {
		t.Fatal(err)
	}
	node := &echoNode{id: id, base: base, listeners: listeners, received: make(chan string, 100)}
	t.Cleanup(func() { closeListeners(listeners) })
	for offset, listener := range listeners {
		go func() {
			for {
				c, err := listener.Accept()
				if err != nil {
					return
				}
				go func() {
					defer c.Close()
					// The handshake of the node that dialled comes first.
					if _, err := io.ReadFull(c, make([]byte, helloLen)); err != nil {
						return
					}
					lines := bufio.NewScanner(c)
					for lines.Scan() {
						node.received <- lines.Text()
						fmt.Fprintf(c, "%d.%d:%s\n", id, offset, lines.Text())
					}
				}()
			}
		}()
	}
	return node
}

// got reports whether the node receives the line within the time.
func (e *echoNode) got(line string, within time.Duration) bool {
	timeout := time.After(within)
	for {
		select {
		case received := <-e.received:
			if received == line {
				return true
			}
		case <-timeout:
			return false
		}
	}
}

func startEchoNetwork(t *testing.T, nodes, threads int) (*Network, map[int]*echoNode) {
	t.Helper()
	echoes := map[int]*echoNode{}
	network := newNetwork(threads)
	t.Cleanup(network.Close)
	for id := 1; id <= nodes; id++ {
		echoes[id] = startEchoNode(t, id, threads)
		if err := network.Add(id, echoes[id].base, nil); err != nil {
			t.Fatal(err)
		}
	}
	return network, echoes
}

// peerConn is a connection as node `from` would open it to node `to`.
type peerConn struct {
	net.Conn
	r *bufio.Reader
}

func connect(t *testing.T, network *Network, from, to, offset int) *peerConn {
	t.Helper()
	c, err := net.DialTimeout("tcp", localAddr(network.Port(to)+offset), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if _, err := c.Write(newHello(from)); err != nil {
		t.Fatal(err)
	}
	return &peerConn{Conn: c, r: bufio.NewReader(c)}
}

func (c *peerConn) send(t *testing.T, line string) {
	t.Helper()
	_ = c.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err := fmt.Fprintln(c, line); err != nil {
		t.Fatal(err)
	}
}

// What a read within a time ends with.
const (
	readSilent = "(nothing)"
	readClosed = "(closed)"
)

// receive returns the next line, or that there was none within the time, or
// that the connection is closed.
func (c *peerConn) receive(within time.Duration) string {
	_ = c.SetReadDeadline(time.Now().Add(within))
	line, err := c.r.ReadString('\n')
	switch {
	case err == nil:
		return strings.TrimSuffix(line, "\n")
	case errors.Is(err, os.ErrDeadlineExceeded):
		return readSilent
	}
	return readClosed
}

func (c *peerConn) expect(t *testing.T, want string, within time.Duration) {
	t.Helper()
	if got := c.receive(within); got != want {
		t.Fatalf("received %q, want %q", got, want)
	}
}

// Long enough for what must arrive, and for seeing that nothing does.
const (
	arrives = 5 * time.Second
	silence = 300 * time.Millisecond
)

// Every port of the network leads to the same port of the right node.
func TestNetworkForwards(t *testing.T) {
	network, _ := startEchoNetwork(t, 3, 2)
	for from := 1; from <= 3; from++ {
		for to := 1; to <= 3; to++ {
			if from == to {
				continue
			}
			for offset := 0; offset < 2; offset++ {
				c := connect(t, network, from, to, offset)
				c.send(t, "hello")
				c.expect(t, fmt.Sprintf("%d.%d:hello", to, offset), arrives)
			}
			if network.Delivered(from, to) == 0 || network.Delivered(to, from) == 0 {
				t.Fatalf("nothing counted between %d and %d", from, to)
			}
		}
	}
}

// A cut link holds its traffic back, in its direction only and on every
// connection between the two nodes, and delivers it when it heals.
func TestNetworkCutAndHeal(t *testing.T) {
	network, echoes := startEchoNetwork(t, 3, 1)
	out := connect(t, network, 1, 2, 0)  // opened by node 1
	back := connect(t, network, 2, 1, 0) // opened by node 2
	other := connect(t, network, 1, 3, 0)
	out.send(t, "before")
	out.expect(t, "2.0:before", arrives)
	back.send(t, "before")
	back.expect(t, "1.0:before", arrives)
	echoes[1].got("before", arrives)
	echoes[2].got("before", arrives)

	network.Cut(1, 2)
	delivered := network.Delivered(1, 2)
	// What node 1 sends does not reach node 2.
	out.send(t, "held")
	out.expect(t, readSilent, silence)
	if echoes[2].got("held", silence) {
		t.Fatal("a request crossed a cut link")
	}
	// What node 2 sends reaches node 1, but the reply is traffic from 1 to
	// 2 and does not come back.
	back.send(t, "one-way")
	if !echoes[1].got("one-way", arrives) {
		t.Fatal("a request did not cross the link that is not cut")
	}
	back.expect(t, readSilent, silence)
	if network.Delivered(1, 2) != delivered {
		t.Fatal("bytes were delivered over a cut link")
	}
	// Other links are not affected.
	other.send(t, "elsewhere")
	other.expect(t, "3.0:elsewhere", arrives)

	network.Heal(1, 2)
	out.expect(t, "2.0:held", arrives)
	back.expect(t, "1.0:one-way", arrives)
	out.send(t, "after")
	out.expect(t, "2.0:after", arrives)
}

// A connection cannot come about while either direction is cut: the attempt
// hangs, nothing it sends arrives, and it has failed when the link heals.
func TestNetworkConnectDuringCut(t *testing.T) {
	for _, cut := range [][2]int{{1, 2}, {2, 1}} {
		network, echoes := startEchoNetwork(t, 2, 1)
		network.Cut(cut[0], cut[1])
		c := connect(t, network, 1, 2, 0)
		c.send(t, "early")
		c.expect(t, readSilent, silence)
		network.Heal(cut[0], cut[1])
		c.expect(t, readClosed, arrives)
		if echoes[2].got("early", silence) {
			t.Fatalf("cut %v: a connection made during the cut delivered data", cut)
		}
		again := connect(t, network, 1, 2, 0)
		again.send(t, "late")
		again.expect(t, "2.0:late", arrives)
	}
}

// A broken link closes the connections between its two nodes, whoever
// opened them, and refuses new ones until it heals.
func TestNetworkDropAndHeal(t *testing.T) {
	network, echoes := startEchoNetwork(t, 3, 1)
	out := connect(t, network, 1, 2, 0)
	back := connect(t, network, 2, 1, 0)
	other := connect(t, network, 3, 2, 0)
	for _, c := range []*peerConn{out, back, other} {
		c.send(t, "before")
	}
	out.expect(t, "2.0:before", arrives)
	back.expect(t, "1.0:before", arrives)
	other.expect(t, "2.0:before", arrives)

	network.Drop(1, 2)
	out.expect(t, readClosed, arrives)
	back.expect(t, readClosed, arrives)
	for _, pair := range [][2]int{{1, 2}, {2, 1}} {
		refused := connect(t, network, pair[0], pair[1], 0)
		refused.expect(t, readClosed, arrives)
	}
	other.send(t, "elsewhere")
	other.expect(t, "2.0:elsewhere", arrives)

	network.Heal(1, 2)
	again := connect(t, network, 1, 2, 0)
	again.send(t, "after")
	again.expect(t, "2.0:after", arrives)
	if !echoes[2].got("after", arrives) {
		t.Fatal("the request after the heal did not arrive")
	}
}

// A delay holds every byte for at least its time, per direction.
func TestNetworkDelay(t *testing.T) {
	network, _ := startEchoNetwork(t, 2, 1)
	c := connect(t, network, 1, 2, 0)
	roundTrip := func(line string) time.Duration {
		started := time.Now()
		c.send(t, line)
		c.expect(t, "2.0:"+line, arrives)
		return time.Since(started)
	}
	roundTrip("warm-up")

	const delay = 200 * time.Millisecond
	network.Delay(1, 2, delay, 0)
	if took := roundTrip("one way"); took < delay {
		t.Fatalf("a round trip with one delayed direction took %v, want at least %v", took, delay)
	}
	network.Delay(2, 1, delay, 0)
	if took := roundTrip("both ways"); took < 2*delay {
		t.Fatalf("a round trip with both directions delayed took %v, want at least %v", took, 2*delay)
	}
	network.HealAll()
	if took := roundTrip("healed"); took >= 2*delay {
		t.Fatalf("a round trip after the heal took %v", took)
	}

	// With jitter every piece is late by the delay and a part of the
	// jitter, which differs from piece to piece, and the order is kept.
	const jitter = 150 * time.Millisecond
	network.Delay(1, 2, delay/4, jitter)
	least, most := time.Hour, time.Duration(0)
	for i := 0; i < 12; i++ {
		took := roundTrip("jitter " + strconv.Itoa(i))
		least, most = min(least, took), max(most, took)
	}
	if least < delay/4 || most-least < jitter/10 {
		t.Fatalf("round trips with jitter took between %v and %v, want at least %v and apart", least, most, delay/4)
	}
}

// A connection to a node that is not running is closed, as a refused one
// would be.
func TestNetworkNodeDown(t *testing.T) {
	network, echoes := startEchoNetwork(t, 2, 1)
	closeListeners(echoes[2].listeners)
	c := connect(t, network, 1, 2, 0)
	c.expect(t, readClosed, arrives)
}
