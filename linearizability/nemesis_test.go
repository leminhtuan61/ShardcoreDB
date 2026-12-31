package main

import (
	"math/rand"
	"testing"
)

func TestParseNemeses(t *testing.T) {
	for list, want := range map[string][]string{
		"":            nil,
		"none":        nil,
		"pause":       {"pause"},
		"kill, pause": {"kill", "pause"},
	} {
		nemeses, err := parseNemeses(list, faultTargets{nodes: make([]Node, 1)})
		if err != nil {
			t.Fatalf("%q: %v", list, err)
		}
		var names []string
		for _, nemesis := range nemeses {
			names = append(names, nemesis.Name())
		}
		if len(names) != len(want) {
			t.Fatalf("%q: got %v, want %v", list, names, want)
		}
		for i := range names {
			if names[i] != want[i] {
				t.Fatalf("%q: got %v, want %v", list, names, want)
			}
		}
	}
	if _, err := parseNemeses("flood", faultTargets{nodes: make([]Node, 3)}); err == nil {
		t.Fatal("an unknown nemesis was accepted")
	}
	// A partition needs links, and a bridge a node in the middle.
	for name, nodes := range map[string]int{
		"partition": 1, "delay": 1, "partition-bridge": 2, "partition-leader": 1, "partition-flap": 1,
		"kill-leader": 1, "kill-majority": 1, "pause-leader": 1, "clock-skew": 1,
		"restart-empty": 2, "restart-stale": 2, "membership": 2,
	} {
		if _, err := parseNemeses(name, faultTargets{nodes: make([]Node, nodes)}); err == nil {
			t.Fatalf("%q was accepted for %d nodes", name, nodes)
		}
	}
	all := "partition,partition-bridge,partition-leader,partition-flap,delay,kill-leader,kill-majority,pause-leader,clock-skew,restart-empty,restart-stale,membership"
	nemeses, err := parseNemeses(all, faultTargets{nodes: make([]Node, 3)})
	if err != nil || len(nemeses) != 12 {
		t.Fatalf("nemeses for 3 nodes: %v, %v", nemeses, err)
	}
	// A change of members is told which of the other kinds the run has.
	member := nemeses[11].(*memberNemesis)
	if member.size != 3 || len(member.companions) != 3 || !member.companions["kill"] || !member.companions["pause"] || !member.companions["partition"] {
		t.Fatalf("the membership nemesis: %d voters, with %v", member.size, member.companions)
	}
	alone, err := parseNemeses("membership,delay", faultTargets{nodes: make([]Node, 3)})
	if err != nil || len(alone[0].(*memberNemesis).companions) != 0 {
		t.Fatalf("the membership nemesis without the other kinds: %v, %v", alone, err)
	}
}

// Every shape cuts the links it says it cuts, whatever the random choices.
func TestPartitionLinks(t *testing.T) {
	ids := []int{1, 2, 3, 4, 5}
	for seed := int64(0); seed < 50; seed++ {
		for _, shape := range partitionShapes {
			links, detail := partitionLinks(shape, ids, rand.New(rand.NewSource(seed)))
			cut := map[[2]int]bool{}
			for _, link := range links {
				if link[0] == link[1] || cut[link] {
					t.Fatalf("%s (%s): bad or repeated link %v", shape, detail, link)
				}
				cut[link] = true
			}
			// reach[a] is the set of nodes a can still exchange messages
			// with, in both directions.
			talks := func(a, b int) bool { return a == b || (!cut[[2]int{a, b}] && !cut[[2]int{b, a}]) }
			degree := map[int]int{}
			for _, a := range ids {
				for _, b := range ids {
					if a != b && talks(a, b) {
						degree[a]++
					}
				}
			}
			counts := map[int]int{}
			for _, id := range ids {
				counts[degree[id]]++
			}
			switch shape {
			case shapeIsolate:
				// One node talks to nobody, the rest to each other.
				if counts[0] != 1 || counts[3] != 4 || len(links) != 8 {
					t.Fatalf("%s (%s): degrees %v, %d links", shape, detail, degree, len(links))
				}
			case shapeSplit:
				// Two against three.
				if counts[1] != 2 || counts[2] != 3 || len(links) != 12 {
					t.Fatalf("%s (%s): degrees %v, %d links", shape, detail, degree, len(links))
				}
			case shapeBridge:
				// Two pairs, and one node that talks to all four.
				if counts[2] != 4 || counts[4] != 1 || len(links) != 8 {
					t.Fatalf("%s (%s): degrees %v, %d links", shape, detail, degree, len(links))
				}
			case shapeOneWay:
				// Four links in one direction, all at the same node.
				if len(links) != 4 || counts[0] != 1 {
					t.Fatalf("%s (%s): degrees %v, %d links", shape, detail, degree, len(links))
				}
				for _, link := range links {
					if cut[[2]int{link[1], link[0]}] {
						t.Fatalf("%s (%s): %v is cut in both directions", shape, detail, link)
					}
				}
			}
		}
	}
}

// What a node says about its shards is read from `INFO replication`, and a
// node is only started on an older copy of its data when one node has led
// every shard since and the node has executed entries beyond the copy.
func TestStaleRestartPreconditions(t *testing.T) {
	shard := parseShard("role=leader,serving=1,leader=2,term=7,commit=120,applied=118,peers_connected=2,ready=1,sending=0,loading=0")
	if !shard.leads || shard.term != 7 || shard.commit != 120 || shard.applied != 118 {
		t.Fatalf("shard: %+v", shard)
	}
	follower := parseShard("role=follower,serving=0,leader=2,term=7,commit=120,applied=120")
	if follower.leads {
		t.Fatalf("shard: %+v", follower)
	}

	nodes := []Node{&processNode{id: 1}, &processNode{id: 2}, &processNode{id: 3}}
	leader := &nodeInfo{leads: true, shards: []shardInfo{{leads: true, term: 7}, {leads: true, term: 9}}}
	partly := &nodeInfo{leads: true, shards: []shardInfo{{leads: true, term: 7}, {term: 9}}}
	behind := &nodeInfo{shards: []shardInfo{{term: 7}, {term: 9}}}
	if id, terms := leaderTerms(nodes, []*nodeInfo{behind, leader, nil}); id != 2 || len(terms) != 2 || terms[0] != 7 || terms[1] != 9 {
		t.Fatalf("leader %d in terms %v", id, terms)
	}
	// A node that leads some shards only is in the middle of a change.
	if id, _ := leaderTerms(nodes, []*nodeInfo{behind, partly, behind}); id != 0 {
		t.Fatalf("leader %d, want none", id)
	}
	if id, _ := leaderTerms(nodes, []*nodeInfo{nil, nil, nil}); id != 0 {
		t.Fatalf("leader %d, want none", id)
	}

	copied := []int64{120, 40}
	if beyond(copied, []shardInfo{{applied: 120}, {applied: 40}}) {
		t.Fatal("nothing was executed beyond the copy")
	}
	if !beyond(copied, []shardInfo{{applied: 120}, {applied: 41}}) {
		t.Fatal("the second shard has executed beyond the copy")
	}
}

// An operation whose connection the server closed is told from one that the
// client gave up on.
func TestConnectionClosed(t *testing.T) {
	for text, want := range map[string]bool{
		"EOF": true,
		"read tcp 127.0.0.1:50000->127.0.0.1:10001: read: connection reset by peer": true,
		"write tcp 127.0.0.1:50000->127.0.0.1:10001: write: broken pipe":            true,
		"read tcp 127.0.0.1:50000->127.0.0.1:10001: i/o timeout":                    false,
		"": false,
	} {
		if connectionClosed(text) != want {
			t.Fatalf("%q: closed %v, want %v", text, !want, want)
		}
	}
}
