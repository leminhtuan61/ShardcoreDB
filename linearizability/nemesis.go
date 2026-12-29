package main

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"
)

// A Nemesis disturbs the system under test. Inject starts one fault and
// returns what it hit; Heal ends it. The two are called in turns, starting
// with Inject, and never concurrently. After Heal the system is expected to
// work again.
type Nemesis interface {
	Name() string
	Inject() (detail string, err error)
	Heal() error
}

// A nemesis whose faults need a length of their own has Length, which is
// given the length that was drawn for the fault and returns the one to use.
type lengthChooser interface {
	Length(drawn time.Duration) time.Duration
}

// faultTargets is what the nemeses act on.
type faultTargets struct {
	nodes []Node
	// The links between the nodes; nil for a single server.
	network *Network
	rng     *rand.Rand
	// Records something a fault does between its start and its end.
	note func(nemesis, detail string)
	// How long the nodes wait for word from a leader before they elect
	// another, at most.
	electionTimeout time.Duration
	// The farthest a node's clock is moved from the real one.
	clockSkew time.Duration
}

func (t faultTargets) pickNode() Node {
	return t.nodes[t.rng.Intn(len(t.nodes))]
}

// pickLeader returns the node that the cluster names as the one that serves
// clients, and a description of it. If the nodes name none, which is so
// during an election, it is a node picked at random.
func (t faultTargets) pickLeader() (Node, string) {
	addrs := make([]string, len(t.nodes))
	for i, node := range t.nodes {
		addrs[i] = node.Addr()
	}
	if leader := findLeader(addrs, 300*time.Millisecond); leader != 0 {
		return t.nodes[leader-1], fmt.Sprintf("node %d (the leader)", leader)
	}
	node := t.pickNode()
	return node, fmt.Sprintf("node %d (no leader was named)", node.ID())
}

func (t faultTargets) ids() []int {
	ids := make([]int, len(t.nodes))
	for i, node := range t.nodes {
		ids[i] = node.ID()
	}
	return ids
}

// killNemesis ends one node with SIGKILL and starts it again.
//
// A server that keeps its data in memory only comes back empty, so writes
// that it acknowledged before the kill are gone and the history is not
// linearizable. That is the expected result for a single server until its
// data survives a restart.
//
// With `leader` set the node is the one that serves clients.
type killNemesis struct {
	faultTargets
	leader bool
	victim Node
}

func (n *killNemesis) Name() string {
	if n.leader {
		return "kill-leader"
	}
	return "kill"
}

func (n *killNemesis) Inject() (string, error) {
	detail := ""
	if n.leader {
		n.victim, detail = n.pickLeader()
	} else {
		n.victim = n.pickNode()
		detail = fmt.Sprintf("node %d", n.victim.ID())
	}
	return detail, n.victim.Kill()
}

func (n *killNemesis) Heal() error { return n.victim.Start() }

// killMajorityNemesis ends a majority of the nodes at once, so that for a
// while no node can serve, and starts them again. Everything that was
// acknowledged has to be there afterwards: it is on the disks of a majority,
// and every majority has a node in common with the one that was ended.
type killMajorityNemesis struct {
	faultTargets
	victims []Node
}

func (*killMajorityNemesis) Name() string { return "kill-majority" }

func (n *killMajorityNemesis) Inject() (string, error) {
	order := n.rng.Perm(len(n.nodes))
	n.victims = nil
	var ids []int
	for _, i := range order[:len(n.nodes)/2+1] {
		n.victims = append(n.victims, n.nodes[i])
		ids = append(ids, n.nodes[i].ID())
	}
	for _, victim := range n.victims {
		if err := victim.Kill(); err != nil {
			return fmt.Sprintf("nodes %v", ids), err
		}
	}
	return fmt.Sprintf("nodes %v", ids), nil
}

func (n *killMajorityNemesis) Heal() error {
	errs := make([]error, len(n.victims))
	var started sync.WaitGroup
	for i, victim := range n.victims {
		started.Add(1)
		go func() {
			defer started.Done()
			errs[i] = victim.Start()
		}()
	}
	started.Wait()
	return errors.Join(errs...)
}

// pauseNemesis stops one node's process with SIGSTOP and continues it with
// SIGCONT. To the others it looks like a node that went silent: connections
// stay open, commands time out, and what was already sent is executed when
// the process runs again.
//
// With `leader` set the node is the one that serves clients, and it stays
// stopped for longer than the others wait before they elect another: it
// wakes up as a leader that has been replaced and does not know it yet.
type pauseNemesis struct {
	faultTargets
	leader bool
	victim Node
}

func (n *pauseNemesis) Name() string {
	if n.leader {
		return "pause-leader"
	}
	return "pause"
}

func (n *pauseNemesis) Inject() (string, error) {
	detail := ""
	if n.leader {
		n.victim, detail = n.pickLeader()
	} else {
		n.victim = n.pickNode()
		detail = fmt.Sprintf("node %d", n.victim.ID())
	}
	return detail, n.victim.Pause()
}

func (n *pauseNemesis) Heal() error { return n.victim.Resume() }

func (n *pauseNemesis) Length(drawn time.Duration) time.Duration {
	if n.leader {
		return n.electionTimeout + drawn
	}
	return drawn
}

// The shapes of a partition.
const (
	// One node cannot talk to any other, in either direction.
	shapeIsolate = "isolate"
	// The nodes fall into two groups that cannot talk to each other. With
	// an odd number of nodes one group is a majority; with an even number
	// neither is.
	shapeSplit = "split"
	// Two groups cannot talk to each other, and one node between them can
	// talk to both.
	shapeBridge = "bridge"
	// One node is cut off in one direction only: either nothing it sends
	// arrives, or nothing arrives at it.
	shapeOneWay = "oneway"
)

var partitionShapes = []string{shapeIsolate, shapeSplit, shapeBridge, shapeOneWay}

// partitionLinks returns the directed links that a partition of the given
// shape cuts among the nodes, and a description of it. The random choices
// (which node, which groups, which direction) come from rng.
func partitionLinks(shape string, ids []int, rng *rand.Rand) ([][2]int, string) {
	order := append([]int(nil), ids...)
	rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	between := func(a, b []int) [][2]int {
		var links [][2]int
		for _, x := range a {
			for _, y := range b {
				links = append(links, [2]int{x, y}, [2]int{y, x})
			}
		}
		return links
	}
	switch shape {
	case shapeIsolate:
		return between(order[:1], order[1:]), fmt.Sprintf("node %d from %v", order[0], sorted(order[1:]))
	case shapeSplit:
		small := len(order) / 2
		return between(order[:small], order[small:]), fmt.Sprintf("%v from %v", sorted(order[:small]), sorted(order[small:]))
	case shapeBridge:
		rest := order[1:]
		half := len(rest) / 2
		return between(rest[:half], rest[half:]),
			fmt.Sprintf("%v from %v, both reach node %d", sorted(rest[:half]), sorted(rest[half:]), order[0])
	case shapeOneWay:
		var links [][2]int
		outbound := rng.Intn(2) == 0
		for _, other := range order[1:] {
			if outbound {
				links = append(links, [2]int{order[0], other})
			} else {
				links = append(links, [2]int{other, order[0]})
			}
		}
		if outbound {
			return links, fmt.Sprintf("nothing node %d sends arrives", order[0])
		}
		return links, fmt.Sprintf("nothing arrives at node %d", order[0])
	}
	panic("unknown partition shape " + shape)
}

func sorted(ids []int) []int {
	out := append([]int(nil), ids...)
	sort.Ints(out)
	return out
}

// partitionNemesis cuts links between the nodes in one of the shapes above.
// Every fault picks anew whether the links hold traffic back, as if packets
// were lost, or break, as if connections were refused (see Network).
type partitionNemesis struct {
	faultTargets
	name string
	// The shapes to pick from.
	shapes []string
}

func (n *partitionNemesis) Name() string { return n.name }

func (n *partitionNemesis) Inject() (string, error) {
	return n.cut(n.shapes[n.rng.Intn(len(n.shapes))]), nil
}

// cut cuts the links of a partition of the given shape and describes it.
func (n *partitionNemesis) cut(shape string) string {
	links, detail := partitionLinks(shape, n.ids(), n.rng)
	return fmt.Sprintf("%s: %s (%s)", shape, detail, n.cutLinks(links))
}

// cutLinks cuts the links, all held or all broken, and says which.
func (t faultTargets) cutLinks(links [][2]int) string {
	how := "held"
	cut := t.network.Cut
	if t.rng.Intn(2) == 0 {
		how, cut = "broken", t.network.Drop
	}
	for _, link := range links {
		cut(link[0], link[1])
	}
	return how
}

func (n *partitionNemesis) Heal() error {
	n.network.HealAll()
	return nil
}

// leaderPartitionNemesis cuts the node that serves clients off from all the
// others, in both directions. The others elect a new leader, and the old one
// has to stop answering without having heard of it.
type leaderPartitionNemesis struct{ faultTargets }

func (*leaderPartitionNemesis) Name() string { return "partition-leader" }

func (n *leaderPartitionNemesis) Inject() (string, error) {
	leader, detail := n.pickLeader()
	var links [][2]int
	for _, other := range n.nodes {
		if other.ID() != leader.ID() {
			links = append(links, [2]int{leader.ID(), other.ID()}, [2]int{other.ID(), leader.ID()})
		}
	}
	return fmt.Sprintf("%s from the others (%s)", detail, n.cutLinks(links)), nil
}

func (n *leaderPartitionNemesis) Heal() error {
	n.network.HealAll()
	return nil
}

// flapNemesis is a network that comes and goes: for the length of the fault,
// which is three times that of the others, it cuts a partition of a random
// shape, heals it after a moment, and cuts the next one a moment later. Half
// of the moments are short, 50 to 300 ms, and half are between 300 ms and
// the time after which the nodes elect a new leader at the latest, so that
// some partitions are over before anybody acts on them and others end in
// the middle of an election. Every partition is recorded in the history as
// a step of the fault.
type flapNemesis struct {
	partitionNemesis
	stop    chan struct{}
	stopped chan struct{}
}

func (*flapNemesis) Name() string { return "partition-flap" }

func (n *flapNemesis) Inject() (string, error) {
	n.stop, n.stopped = make(chan struct{}), make(chan struct{})
	moment := func() time.Duration {
		if n.rng.Intn(2) == 0 {
			return time.Duration(50+n.rng.Intn(251)) * time.Millisecond
		}
		long := max(n.electionTimeout, 400*time.Millisecond)
		return 300*time.Millisecond + time.Duration(n.rng.Int63n(int64(long-300*time.Millisecond)))
	}
	// The first partition is cut here, so that the fault has begun when
	// Inject returns. The random source is used by one goroutine at a time:
	// by this one until the other starts, and by the caller again only
	// after Heal has waited for the other to end.
	first := n.cut(n.shapes[n.rng.Intn(len(n.shapes))])
	go func() {
		defer close(n.stopped)
		for {
			select {
			case <-n.stop:
				return
			case <-time.After(moment()):
			}
			n.network.HealAll()
			select {
			case <-n.stop:
				return
			case <-time.After(moment()):
			}
			n.note(n.Name(), n.cut(n.shapes[n.rng.Intn(len(n.shapes))]))
		}
	}()
	return "flapping, first " + first, nil
}

func (n *flapNemesis) Length(drawn time.Duration) time.Duration { return 3 * drawn }

func (n *flapNemesis) Heal() error {
	close(n.stop)
	<-n.stopped
	n.network.HealAll()
	return nil
}

// delayNemesis makes links between the nodes slow, each direction of each
// pair by its own latency and jitter, in one of three ways:
//
//   - every link is slow by up to 200 ms, with up to 100 ms of jitter: a
//     network that is slow and still faster than the nodes' timeouts;
//   - the links of one node are slow by up to 600 ms with up to 300 ms of
//     jitter: a node that is always a little behind;
//   - one node is heard late by longer than the others wait before they
//     elect a new leader (the timeout to twice the timeout): what it sent
//     arrives when it is long out of date.
type delayNemesis struct{ faultTargets }

func (*delayNemesis) Name() string { return "delay" }

func (n *delayNemesis) Inject() (string, error) {
	ms := func(least, most int) time.Duration {
		return time.Duration(least+n.rng.Intn(most-least+1)) * time.Millisecond
	}
	var parts []string
	slow := func(from, to Node, delay, jitter time.Duration) {
		n.network.Delay(from.ID(), to.ID(), delay, jitter)
		parts = append(parts, fmt.Sprintf("%d>%d %v+%v", from.ID(), to.ID(), delay, jitter))
	}
	var what string
	switch victim := n.pickNode(); n.rng.Intn(3) {
	case 0:
		what = "every link"
		for _, from := range n.nodes {
			for _, to := range n.nodes {
				if from != to {
					slow(from, to, ms(1, 200), ms(0, 100))
				}
			}
		}
	case 1:
		what = fmt.Sprintf("the links of node %d", victim.ID())
		for _, other := range n.nodes {
			if other != victim {
				slow(victim, other, ms(100, 600), ms(0, 300))
				slow(other, victim, ms(100, 600), ms(0, 300))
			}
		}
	default:
		what = fmt.Sprintf("node %d is heard late", victim.ID())
		timeout := int(n.electionTimeout / time.Millisecond)
		for _, other := range n.nodes {
			if other != victim {
				slow(victim, other, ms(timeout, 2*timeout), ms(0, 200))
			}
		}
	}
	return fmt.Sprintf("%s, latency+jitter: %s", what, strings.Join(parts, ", ")), nil
}

func (n *delayNemesis) Heal() error {
	n.network.HealAll()
	return nil
}

// clockSkewNemesis steps the wall clock of one node: forwards or backwards
// by up to the given distance from the real time, and now and then back to
// it. The step stays when the fault ends, so that the nodes' clocks are apart
// while other faults make the leader change; a node keeps its offset across a
// restart.
//
// The nodes are processes on the machine the harness runs on and share its
// clock, which the harness must not move (its own timestamps come from it,
// and it has no privilege to). The server therefore has an offset for tests:
// built with its `replication` feature, it adds the number of milliseconds
// in the file named by SHARDCOREDB_TEST_CLOCK_OFFSET_FILE to every reading
// of its wall clock, and reads the file again every few milliseconds. A
// clock that runs fast or slow is not modelled, only steps.
type clockSkewNemesis struct{ faultTargets }

func (*clockSkewNemesis) Name() string { return "clock-skew" }

func (n *clockSkewNemesis) Inject() (string, error) {
	node := n.pickNode()
	if n.rng.Intn(2) == 0 {
		node, _ = n.pickLeader()
	}
	offset := time.Duration(0)
	if n.rng.Intn(4) != 0 {
		offset = time.Duration(n.rng.Int63n(int64(2*n.clockSkew)+1)) - n.clockSkew
		offset = offset.Round(time.Millisecond)
	}
	return fmt.Sprintf("node %d, clock at %+v", node.ID(), offset), node.SetClock(offset)
}

func (n *clockSkewNemesis) Heal() error { return nil }

// nemesisFactories maps the names accepted on the command line to the
// nemeses.
var nemesisFactories = map[string]struct {
	// The smallest number of nodes the nemesis makes sense for.
	nodes int
	// It acts on the links between the nodes.
	network bool
	build   func(faultTargets) Nemesis
}{
	"kill":          {1, false, func(t faultTargets) Nemesis { return &killNemesis{faultTargets: t} }},
	"kill-leader":   {2, false, func(t faultTargets) Nemesis { return &killNemesis{faultTargets: t, leader: true} }},
	"kill-majority": {2, false, func(t faultTargets) Nemesis { return &killMajorityNemesis{faultTargets: t} }},
	"pause":         {1, false, func(t faultTargets) Nemesis { return &pauseNemesis{faultTargets: t} }},
	"pause-leader":  {2, false, func(t faultTargets) Nemesis { return &pauseNemesis{faultTargets: t, leader: true} }},
	"partition": {2, true, func(t faultTargets) Nemesis {
		return &partitionNemesis{faultTargets: t, name: "partition", shapes: shapesFor(t)}
	}},
	"partition-" + shapeIsolate: {2, true, partitionOf(shapeIsolate)},
	"partition-" + shapeSplit:   {2, true, partitionOf(shapeSplit)},
	"partition-" + shapeBridge:  {3, true, partitionOf(shapeBridge)},
	"partition-" + shapeOneWay:  {2, true, partitionOf(shapeOneWay)},
	"partition-leader":          {2, true, func(t faultTargets) Nemesis { return &leaderPartitionNemesis{t} }},
	"partition-flap": {2, true, func(t faultTargets) Nemesis {
		return &flapNemesis{partitionNemesis: partitionNemesis{faultTargets: t, name: "partition-flap", shapes: shapesFor(t)}}
	}},
	"delay":      {2, true, func(t faultTargets) Nemesis { return &delayNemesis{t} }},
	"clock-skew": {2, false, func(t faultTargets) Nemesis { return &clockSkewNemesis{t} }},
}

// shapesFor returns the shapes of a partition that the cluster is large
// enough for.
func shapesFor(t faultTargets) []string {
	if len(t.nodes) >= 3 {
		return partitionShapes
	}
	return []string{shapeIsolate, shapeSplit, shapeOneWay}
}

func partitionOf(shape string) func(faultTargets) Nemesis {
	return func(t faultTargets) Nemesis {
		return &partitionNemesis{faultTargets: t, name: "partition-" + shape, shapes: []string{shape}}
	}
}

func nemesisNames() string {
	names := make([]string, 0, len(nemesisFactories))
	for name := range nemesisFactories {
		names = append(names, name)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// parseNemeses turns a comma-separated list of names into nemeses for the
// targets. "none" or an empty list gives a run without faults.
func parseNemeses(list string, targets faultTargets) ([]Nemesis, error) {
	var nemeses []Nemesis
	for _, name := range strings.Split(list, ",") {
		name = strings.TrimSpace(name)
		if name == "" || name == "none" {
			continue
		}
		factory, ok := nemesisFactories[name]
		if !ok {
			return nil, fmt.Errorf("unknown nemesis %q; the choices are: none, %s", name, nemesisNames())
		}
		if len(targets.nodes) < factory.nodes {
			return nil, fmt.Errorf("nemesis %q needs at least %d nodes (-nodes)", name, factory.nodes)
		}
		nemeses = append(nemeses, factory.build(targets))
	}
	return nemeses, nil
}
