package main

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// A Nemesis disturbs the system under test. Inject starts one fault and Heal
// ends it; the two are called in turns, starting with Inject, and never
// concurrently. After Heal the system is expected to work again.
type Nemesis interface {
	Name() string
	Inject() error
	Heal() error
}

// errNotImplemented is returned by the nemeses that are only placeholders.
var errNotImplemented = errors.New("not implemented")

// killNemesis ends the server with SIGKILL and starts it again.
//
// A server that keeps its data in memory only comes back empty, so writes
// that were acknowledged before the kill are gone and the history is not
// linearizable. That is the expected result until the data survives a
// restart.
type killNemesis struct{ node Node }

func (killNemesis) Name() string    { return "kill" }
func (n killNemesis) Inject() error { return n.node.Kill() }
func (n killNemesis) Heal() error   { return n.node.Start() }

// pauseNemesis stops the server process with SIGSTOP and continues it with
// SIGCONT. To clients it looks like a server that went silent: connections
// stay open, commands time out, and the ones already sent are executed when
// the process runs again.
type pauseNemesis struct{ node Node }

func (pauseNemesis) Name() string    { return "pause" }
func (n pauseNemesis) Inject() error { return n.node.Pause() }
func (n pauseNemesis) Heal() error   { return n.node.Resume() }

// partitionNemesis is a placeholder for cutting the network between servers
// (majority and minority, one-way, single links).
//
// NOT IMPLEMENTED: there is only one server, so there is no link to cut.
type partitionNemesis struct{}

func (partitionNemesis) Name() string  { return "partition" }
func (partitionNemesis) Inject() error { return errNotImplemented }
func (partitionNemesis) Heal() error   { return errNotImplemented }

// clockSkewNemesis is a placeholder for moving a server's wall clock: steps
// forwards and backwards, and a clock that runs fast or slow.
//
// NOT IMPLEMENTED: it needs a way to change the time one server process sees
// without changing the clock of the machine the harness runs on.
type clockSkewNemesis struct{}

func (clockSkewNemesis) Name() string  { return "clock-skew" }
func (clockSkewNemesis) Inject() error { return errNotImplemented }
func (clockSkewNemesis) Heal() error   { return errNotImplemented }

// nemesisFactories maps the names accepted on the command line to the
// nemeses. The value says whether the nemesis is implemented.
var nemesisFactories = map[string]struct {
	implemented bool
	build       func(Node) Nemesis
}{
	"kill":       {true, func(node Node) Nemesis { return killNemesis{node} }},
	"pause":      {true, func(node Node) Nemesis { return pauseNemesis{node} }},
	"partition":  {false, func(Node) Nemesis { return partitionNemesis{} }},
	"clock-skew": {false, func(Node) Nemesis { return clockSkewNemesis{} }},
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
// node. "none" or an empty list gives a run without faults.
func parseNemeses(list string, node Node) ([]Nemesis, error) {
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
		nemeses = append(nemeses, factory.build(node))
	}
	return nemeses, nil
}
