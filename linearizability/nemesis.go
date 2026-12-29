package main

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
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

// errNotImplemented is returned by the nemeses that are only placeholders.
var errNotImplemented = errors.New("not implemented")

// faultTargets is what the nemeses act on.
type faultTargets struct {
	nodes []Node
	// The links between the nodes; nil for a single server.
	network *Network
	rng     *rand.Rand
}

func (t faultTargets) pickNode() Node {
	return t.nodes[t.rng.Intn(len(t.nodes))]
}

// killNemesis ends one node with SIGKILL and starts it again.
//
// A server that keeps its data in memory only comes back empty, so writes
// that it acknowledged before the kill are gone and the history is not
// linearizable. That is the expected result for a single server until its
// data survives a restart.
type killNemesis struct {
	faultTargets
	victim Node
}

func (*killNemesis) Name() string { return "kill" }

func (n *killNemesis) Inject() (string, error) {
	n.victim = n.pickNode()
	return fmt.Sprintf("node %d", n.victim.ID()), n.victim.Kill()
}

func (n *killNemesis) Heal() error { return n.victim.Start() }

// pauseNemesis stops one node's process with SIGSTOP and continues it with
// SIGCONT. To the others it looks like a node that went silent: connections
// stay open, commands time out, and what was already sent is executed when
// the process runs again.
type pauseNemesis struct {
	faultTargets
	victim Node
}

func (*pauseNemesis) Name() string { return "pause" }

func (n *pauseNemesis) Inject() (string, error) {
	n.victim = n.pickNode()
	return fmt.Sprintf("node %d", n.victim.ID()), n.victim.Pause()
}

func (n *pauseNemesis) Heal() error { return n.victim.Resume() }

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
	ids := make([]int, len(n.nodes))
	for i, node := range n.nodes {
		ids[i] = node.ID()
	}
	shape := n.shapes[n.rng.Intn(len(n.shapes))]
	links, detail := partitionLinks(shape, ids, n.rng)
	how := "held"
	cut := n.network.Cut
	if n.rng.Intn(2) == 0 {
		how, cut = "broken", n.network.Drop
	}
	for _, link := range links {
		cut(link[0], link[1])
	}
	return fmt.Sprintf("%s: %s (%s)", shape, detail, how), nil
}

func (n *partitionNemesis) Heal() error {
	n.network.HealAll()
	return nil
}

// delayNemesis makes every link between the nodes slow, each by its own
// amount of up to 200 ms.
type delayNemesis struct{ faultTargets }

func (*delayNemesis) Name() string { return "delay" }

func (n *delayNemesis) Inject() (string, error) {
	for _, from := range n.nodes {
		for _, to := range n.nodes {
			if from != to {
				delay := time.Duration(1+n.rng.Intn(200)) * time.Millisecond
				n.network.Delay(from.ID(), to.ID(), delay)
			}
		}
	}
	return "every link, up to 200ms", nil
}

func (n *delayNemesis) Heal() error {
	n.network.HealAll()
	return nil
}

// clockSkewNemesis is a placeholder for moving a node's wall clock: steps
// forwards and backwards, and a clock that runs fast or slow.
//
// NOT IMPLEMENTED. The nodes are processes on the machine the harness runs
// on, and they share its clock, which the harness must not change (its own
// timestamps come from it, and it has no privilege to). What it takes is a
// clock per node, in one of these ways:
//
//   - start every node under a shim that fakes time (libfaketime through
//     LD_PRELOAD, which reads its offset from a file that can be rewritten
//     while the process runs); a statically linked server, or one that reads
//     the clock through the vDSO without libc, is not affected by it;
//   - run every node in a container or virtual machine with a clock of its
//     own (a time namespace only offsets the monotonic and boot clocks, not
//     the wall clock, so a container alone is not enough);
//   - give the server a test-only option that adds an offset to the wall
//     time it reads, changeable while it runs.
type clockSkewNemesis struct{}

func (clockSkewNemesis) Name() string            { return "clock-skew" }
func (clockSkewNemesis) Inject() (string, error) { return "", errNotImplemented }
func (clockSkewNemesis) Heal() error             { return errNotImplemented }

// nemesisFactories maps the names accepted on the command line to the
// nemeses.
var nemesisFactories = map[string]struct {
	implemented bool
	// The smallest number of nodes the nemesis makes sense for.
	nodes int
	build func(faultTargets) Nemesis
}{
	"kill":  {true, 1, func(t faultTargets) Nemesis { return &killNemesis{faultTargets: t} }},
	"pause": {true, 1, func(t faultTargets) Nemesis { return &pauseNemesis{faultTargets: t} }},
	"partition": {true, 2, func(t faultTargets) Nemesis {
		shapes := []string{shapeIsolate, shapeSplit, shapeOneWay}
		if len(t.nodes) >= 3 {
			shapes = partitionShapes
		}
		return &partitionNemesis{faultTargets: t, name: "partition", shapes: shapes}
	}},
	"partition-" + shapeIsolate: {true, 2, partitionOf(shapeIsolate)},
	"partition-" + shapeSplit:   {true, 2, partitionOf(shapeSplit)},
	"partition-" + shapeBridge:  {true, 3, partitionOf(shapeBridge)},
	"partition-" + shapeOneWay:  {true, 2, partitionOf(shapeOneWay)},
	"delay":                     {true, 2, func(t faultTargets) Nemesis { return &delayNemesis{t} }},
	"clock-skew":                {false, 1, func(faultTargets) Nemesis { return clockSkewNemesis{} }},
}

func partitionOf(shape string) func(faultTargets) Nemesis {
	return func(t faultTargets) Nemesis {
		return &partitionNemesis{faultTargets: t, name: "partition-" + shape, shapes: []string{shape}}
	}
}

func nemesisNames() string {
	names := make([]string, 0, len(nemesisFactories))
	for name, factory := range nemesisFactories {
		if !factory.implemented {
			name += " (not implemented)"
		}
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
		if !factory.implemented {
			return nil, fmt.Errorf("nemesis %q: %w", name, errNotImplemented)
		}
		if len(targets.nodes) < factory.nodes {
			return nil, fmt.Errorf("nemesis %q needs at least %d nodes (-nodes)", name, factory.nodes)
		}
		nemeses = append(nemeses, factory.build(targets))
	}
	return nemeses, nil
}
