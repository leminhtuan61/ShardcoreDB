package main

import (
	"bufio"
	"context"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// soakFake is a cluster of three nodes inside the test, as much of one as
// the long run asks: node 1 serves clients, the others refuse them, and
// every node holds a copy of the keys, in two shards, which the leader
// writes to as it executes a command. It can be told to do wrong, which the
// checks of the long run have to notice:
//
//   - `drop`: every so many commands of that name are answered and not
//     executed, on any node;
//   - `skip`: every so many writes are not executed on node 2.
//
// Another node leads when the test says so (handOver).
type soakFake struct {
	mu        sync.Mutex
	leader    int
	nodes     []*soakFakeNode
	listeners []net.Listener
	// How many commands have been executed in every shard.
	applied [2]int64
	drop    string
	every   int
	skip    int
	// Only writes that replace a value are left out, which leaves node 2
	// with as many keys as the others.
	skipOnlyReplacements bool
	writes               map[string]int
	// How much longer every answer takes.
	slower time.Duration
}

type soakFakeNode struct {
	id    int
	addr  string
	conns int
	keys  [2]map[string]soakFakeValue
}

type soakFakeValue struct {
	text string
	// When the value runs out; zero for never.
	until time.Time
}

func newSoakFake(t *testing.T) *soakFake {
	t.Helper()
	f := &soakFake{writes: map[string]int{}, leader: 1}
	for id := 1; id <= 3; id++ {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		node := &soakFakeNode{id: id, addr: listener.Addr().String()}
		node.keys[0], node.keys[1] = map[string]soakFakeValue{}, map[string]soakFakeValue{}
		f.nodes = append(f.nodes, node)
		f.listeners = append(f.listeners, listener)
		go serveListener(listener, func(c net.Conn) { f.serve(node, c) })
	}
	t.Cleanup(func() {
		for _, listener := range f.listeners {
			listener.Close()
		}
	})
	return f
}

func (f *soakFake) endpoints() []endpoint {
	var nodes []endpoint
	for _, node := range f.nodes {
		nodes = append(nodes, endpoint{node.id, node.addr})
	}
	return nodes
}

func soakFakeShard(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % 2)
}

func (f *soakFake) serve(node *soakFakeNode, c net.Conn) {
	defer c.Close()
	f.mu.Lock()
	core := node.conns % 2
	node.conns++
	f.mu.Unlock()
	r := bufio.NewReader(c)
	for {
		args, err := readFakeCommand(r)
		if err != nil {
			return
		}
		reply := f.execute(node, core, args)
		time.Sleep(f.slower)
		if _, err := io.WriteString(c, reply); err != nil {
			return
		}
	}
}

func fakeBulk(text string) string {
	return fmt.Sprintf("$%d\r\n%s\r\n", len(text), text)
}

// handOver makes the node after the leader the leader.
func (f *soakFake) handOver(leader int) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.leader = f.leader%len(f.nodes) + 1
	return f.leader
}

// get returns what the leader holds under the key now.
func (f *soakFake) get(key string) (string, bool) {
	value, present := f.nodes[f.leader-1].keys[soakFakeShard(key)][key]
	if present && !value.until.IsZero() && time.Now().After(value.until) {
		return "", false
	}
	return value.text, present
}

// put writes the key on every node, or removes it with `remove`, as one
// entry of the shard's log.
func (f *soakFake) put(key string, value soakFakeValue, remove bool) {
	shard := soakFakeShard(key)
	f.applied[shard]++
	f.writes["all"]++
	for _, node := range f.nodes {
		if _, present := node.keys[shard][key]; node.id == 2 && f.skip > 0 && f.writes["all"]%f.skip == 0 && (!f.skipOnlyReplacements || (present && !remove)) {
			continue
		}
		if remove {
			delete(node.keys[shard], key)
		} else {
			node.keys[shard][key] = value
		}
	}
}

func (f *soakFake) execute(node *soakFakeNode, core int, args []string) string {
	name := strings.ToUpper(args[0])
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case name == "PING":
		return "+PONG\r\n"
	case name == "INFO" && len(args) == 2 && strings.ToLower(args[1]) == "replication":
		role, served := "slave", 0
		if node.id == f.leader {
			role, served = "master", 2
		}
		text := fmt.Sprintf("# Replication\r\nrole:%s\r\nnode_id:%d\r\nleader_node_id:%d\r\nready:1\r\nshards_served:%d\r\n", role, node.id, f.leader, served)
		for shard, applied := range f.applied {
			shardRole := "follower"
			if node.id == f.leader {
				shardRole = "leader"
			}
			text += fmt.Sprintf("shard_%d:role=%s,term=1,commit=%d,applied=%d\r\n", shard, shardRole, applied, applied)
		}
		return fakeBulk(text)
	case name == "INFO":
		return fakeBulk("# Memory\r\nused_memory:1000\r\n")
	case name == "DEBUG" && len(args) == 2 && strings.ToUpper(args[1]) == "CORE":
		return fmt.Sprintf(":%d\r\n", core)
	case name == "DEBUG" && len(args) == 2 && strings.ToUpper(args[1]) == "KEYS":
		return fmt.Sprintf(":%d\r\n", len(node.keys[core]))
	}
	if node.id != f.leader {
		return "-READONLY this node does not serve clients\r\n"
	}
	// A command that is answered and not executed.
	dropped := false
	if name == f.drop {
		f.writes[name]++
		dropped = f.writes[name]%f.every == 0
	}
	switch {
	case name == "DBSIZE":
		count := 0
		for _, shard := range node.keys {
			for key := range shard {
				if _, present := f.get(key); present {
					count++
				}
			}
		}
		return fmt.Sprintf(":%d\r\n", count)
	case name == "GET" && len(args) == 2:
		if text, present := f.get(args[1]); present {
			return fakeBulk(text)
		}
		return "$-1\r\n"
	case name == "MGET" && len(args) >= 2:
		reply := fmt.Sprintf("*%d\r\n", len(args)-1)
		for _, key := range args[1:] {
			if text, present := f.get(key); present {
				reply += fakeBulk(text)
			} else {
				reply += "$-1\r\n"
			}
		}
		return reply
	case name == "SET" && len(args) >= 3:
		value := soakFakeValue{text: args[2]}
		_, present := f.get(args[1])
		for i := 3; i < len(args); i++ {
			switch strings.ToUpper(args[i]) {
			case "NX":
				if present {
					return "$-1\r\n"
				}
			case "XX":
				if !present {
					return "$-1\r\n"
				}
			case "PX":
				ms, err := strconv.Atoi(args[i+1])
				if err != nil {
					return "-ERR value is not an integer or out of range\r\n"
				}
				value.until = time.Now().Round(0).Add(time.Duration(ms) * time.Millisecond)
				i++
			default:
				return "-ERR syntax error\r\n"
			}
		}
		if !dropped {
			f.put(args[1], value, false)
		}
		return "+OK\r\n"
	case name == "MSET" && len(args) >= 3 && len(args)%2 == 1:
		for i := 1; i < len(args); i += 2 {
			f.put(args[i], soakFakeValue{text: args[i+1]}, false)
		}
		return "+OK\r\n"
	case name == "DEL" && len(args) >= 2:
		removed := 0
		for _, key := range args[1:] {
			if _, present := f.get(key); present {
				removed++
				if !dropped {
					f.put(key, soakFakeValue{}, true)
				}
			}
		}
		return fmt.Sprintf(":%d\r\n", removed)
	case (name == "INCR" || name == "DECR") && len(args) == 2, (name == "INCRBY" || name == "DECRBY") && len(args) == 3:
		delta := int64(1)
		if len(args) == 3 {
			var err error
			if delta, err = strconv.ParseInt(args[2], 10, 64); err != nil {
				return "-ERR value is not an integer or out of range\r\n"
			}
		}
		if strings.HasPrefix(name, "DECR") {
			delta = -delta
		}
		number := int64(0)
		if text, present := f.get(args[1]); present {
			var err error
			if number, err = strconv.ParseInt(text, 10, 64); err != nil {
				return "-ERR value is not an integer or out of range\r\n"
			}
		}
		number += delta
		if !dropped {
			f.put(args[1], soakFakeValue{text: strconv.FormatInt(number, 10)}, false)
		}
		return fmt.Sprintf(":%d\r\n", number)
	}
	return "-ERR unknown command or wrong number of arguments\r\n"
}

// soakOnFake prepares a short long run against the stand-in.
func soakOnFake(t *testing.T, name string, f *soakFake, change func(*soakOptions)) *soak {
	t.Helper()
	out := filepath.Join("results", "test", name)
	if err := os.RemoveAll(out); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatal(err)
	}
	o := options{out: out, nodes: 3, nodeThreads: 2, duration: 3 * time.Second, opTimeout: time.Second, recovery: 5 * time.Second, seed: 7}
	so := soakOptions{
		writers: 4, rate: 3000, keys: 400, period: 2 * time.Second, largeEvery: 10, largeBytes: 4096,
		verifyEvery: time.Second, sampleEvery: 100 * time.Millisecond, warmup: 500 * time.Millisecond, grace: 200 * time.Millisecond,
		handOver: f.handOver,
		inspect: func(id int) (soakSample, bool) {
			return soakSample{node: id, pid: id, rssKB: 50000, fds: 20, threads: 4, walBytes: 1 << 20, walFiles: 2, snapBytes: 1 << 20, snapFiles: 2, usedMemory: 1 << 20}, true
		},
	}
	if change != nil {
		change(&so)
	}
	s, err := newSoak(o, so, f.endpoints, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	return s
}

// A stand-in that does everything right passes, with the windows of the
// linearizability test beside the load.
func TestSoakPassesOnAHealthyCluster(t *testing.T) {
	s := soakOnFake(t, "soak-healthy", newSoakFake(t), func(so *soakOptions) { so.window = time.Second })
	if status := s.run(context.Background()); status != exitOK {
		t.Fatalf("exit status %d; failures: %v", status, s.failed())
	}
	if s.checks < 2 || s.load.answered.Load() < 1000 || s.windowsRun.Load() < 1 {
		t.Fatalf("%d checks, %d commands answered, %d windows", s.checks, s.load.answered.Load(), s.windowsRun.Load())
	}
	// The set of keys grew and shrank, and every kind of key was used.
	kinds := map[byte]int{}
	for _, w := range s.writers {
		for _, k := range w.keys {
			kinds[k.kind]++
		}
	}
	if kinds[soakString] == 0 || kinds[soakCounter] == 0 || kinds[soakVolatile] == 0 {
		t.Fatalf("keys by kind: %v", kinds)
	}
}

// A write that is acknowledged and not executed makes the run fail, be it a
// value, a count or a removal.
func TestSoakFailsOnADroppedWrite(t *testing.T) {
	for _, command := range []string{"SET", "INCRBY", "DEL"} {
		t.Run(command, func(t *testing.T) {
			f := newSoakFake(t)
			f.drop, f.every = command, 40
			s := soakOnFake(t, "soak-drop-"+command, f, nil)
			status := s.run(context.Background())
			failures := strings.Join(s.failed(), "\n")
			if status != exitViolation || !strings.Contains(failures, "acknowledged") {
				t.Fatalf("exit status %d; failures: %s", status, failures)
			}
			t.Log(s.failed()[0])
		})
	}
}

// A node that has not executed what the others have makes the run fail at
// the next pause of the load: by the number of its keys, or, when that is
// the same, by its values once it leads.
func TestSoakFailsWhenANodeDiffers(t *testing.T) {
	f := newSoakFake(t)
	f.skip = 50
	s := soakOnFake(t, "soak-differ", f, nil)
	status := s.run(context.Background())
	failures := strings.Join(s.failed(), "\n")
	if status != exitViolation || !(strings.Contains(failures, "the nodes differ ") && strings.Contains(failures, "node 2") || strings.Contains(failures, "acknowledged")) {
		t.Fatalf("exit status %d; failures: %s", status, failures)
	}
	t.Log(s.failed()[0])
}

// A node whose values differ while it holds as many keys as the others is
// found when it leads: here node 2 has left out writes that replace a value.
func TestSoakFailsWhenTheValuesOfANodeDiffer(t *testing.T) {
	f := newSoakFake(t)
	f.skip = 50
	f.skipOnlyReplacements = true
	s := soakOnFake(t, "soak-differ-values", f, nil)
	status := s.run(context.Background())
	failures := strings.Join(s.failed(), "\n")
	if status != exitViolation || !strings.Contains(failures, "acknowledged") || strings.Contains(failures, "the nodes differ ") {
		t.Fatalf("exit status %d; failures: %s", status, failures)
	}
	t.Log(s.failed()[0])
}

// Memory that grows makes the run fail, by its trend: the same run with
// memory that has levelled off below the same maximum passes.
func TestSoakFailsWhenMemoryGrows(t *testing.T) {
	for _, grows := range []bool{true, false} {
		t.Run(fmt.Sprint("grows=", grows), func(t *testing.T) {
			var mu sync.Mutex
			samples := 0
			s := soakOnFake(t, fmt.Sprint("soak-memory-", grows), newSoakFake(t), func(so *soakOptions) {
				so.inspect = func(id int) (soakSample, bool) {
					mu.Lock()
					defer mu.Unlock()
					samples++
					m := soakSample{node: id, pid: id, rssKB: 400 * 1024, fds: 20, threads: 4, usedMemory: 1 << 20}
					if grows {
						// 18 MiB more with every sample of the three nodes.
						m.rssKB = 100*1024 + int64(samples)*6*1024
					}
					return m, true
				}
			})
			status := s.run(context.Background())
			failures := strings.Join(s.failed(), "\n")
			if grows && (status != exitViolation || !strings.Contains(failures, "resident memory grew")) {
				t.Fatalf("exit status %d; failures: %s", status, failures)
			}
			if !grows && status != exitOK {
				t.Fatalf("exit status %d; failures: %s", status, failures)
			}
		})
	}
}

// The verdict on a series: growth is told from a level and from a pattern
// that repeats, whatever the maximum.
func TestJudge(t *testing.T) {
	series := func(value func(i int) float64) []soakPoint {
		var points []soakPoint
		for i := 0; i < 240; i++ {
			points = append(points, soakPoint{float64(i) * 30, value(i)})
		}
		return points
	}
	for _, c := range []struct {
		name  string
		value func(i int) float64
		grew  bool
	}{
		{"level", func(i int) float64 { return 500 }, false},
		{"noise around a level", func(i int) float64 { return 500 + float64(i*7919%40) }, false},
		{"rises during the warm-up and stays", func(i int) float64 { return min(100+float64(i)*20, 500) }, false},
		{"up and down with the keys", func(i int) float64 { return 300 + 200*float64(i%20)/20 }, false},
		{"a node started again now and then", func(i int) float64 {
			if i%37 < 3 {
				return 50
			}
			return 500
		}, false},
		{"a leak", func(i int) float64 { return 300 + float64(i) }, true},
		{"a leak under a pattern that repeats", func(i int) float64 { return 300 + 100*float64(i%20)/20 + float64(i) }, true},
		{"steps up", func(i int) float64 { return 300 + 60*float64(i/40) }, true},
	} {
		trend := judge(series(c.value), 600, 0.25, 24)
		if trend.open || trend.grew != c.grew {
			t.Errorf("%s: %+v, want grew=%v", c.name, trend, c.grew)
		}
	}
	// With too few samples there is no verdict.
	if trend := judge(series(func(i int) float64 { return float64(i) })[:25], 600, 0.25, 24); !trend.open {
		t.Errorf("5 samples after the warm-up: %+v", trend)
	}
}

// Two clusters that take the load in turns: a cluster that is as fast as
// the new one is not called slow, one that takes longer for every command is.
func TestSoakTakesTurnsWithANewCluster(t *testing.T) {
	for _, c := range []struct {
		name       string
		old, fresh time.Duration
		slower     bool
	}{
		{"both-slow", 20 * time.Millisecond, 20 * time.Millisecond, false},
		{"old-slow", 40 * time.Millisecond, 5 * time.Millisecond, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			oldFake, freshFake := newSoakFake(t), newSoakFake(t)
			oldFake.slower, freshFake.slower = c.old, c.fresh
			s := soakOnFake(t, "soak-turns-"+c.name, oldFake, nil)
			fresh := soakOnFake(t, "soak-turns-"+c.name+"-new", freshFake, nil)
			s.rate.Store(200)
			ctx, stop := context.WithCancel(context.Background())
			clients := s.startAll(ctx)
			result := s.takeTurns(ctx, fresh, soakTurns{fill: 200 * time.Millisecond, lead: 50 * time.Millisecond, turn: 200 * time.Millisecond, pairs: 6})
			// The load of the old one goes on afterwards.
			before := s.load.answered.Load()
			time.Sleep(300 * time.Millisecond)
			if s.load.answered.Load() == before {
				t.Error("the load did not go on")
			}
			stop()
			clients.Wait()
			text, slower, _, open := result.verdict()
			if open || slower != c.slower {
				t.Fatalf("slower=%v, open=%v: %s", slower, open, text)
			}
			if failures := append(s.failed(), fresh.failed()...); len(failures) > 0 {
				t.Fatalf("failures: %v", failures)
			}
			t.Log(text)
		})
	}
}

// A load that became slower fails the run unless a new cluster is as slow.
func TestSoakJudgesTheLoad(t *testing.T) {
	pairs := func(n int, old, fresh, oldRate float64) *soakComparison {
		c := &soakComparison{}
		for i := 0; i < n; i++ {
			c.pairs = append(c.pairs, soakPair{old: soakInterval{p99: old + float64(i%3), perSecond: oldRate}, fresh: soakInterval{p99: fresh + float64(i%3), perSecond: 600}})
		}
		return c
	}
	for _, c := range []struct {
		name     string
		rises    bool
		short    bool
		compared *soakComparison
		failure  string
	}{
		{"steady", false, false, nil, ""},
		{"too short for a trend, the new cluster is faster", false, true, pairs(11, 160, 50, 590), "became slow with time"},
		{"rises, the new cluster does a little more", true, false, pairs(11, 160, 150, 480), ""},
		{"rises, not compared", true, false, nil, "latency rose"},
		{"rises, the new cluster is as slow", true, false, pairs(11, 160, 150, 590), ""},
		{"rises, the new cluster is faster", true, false, pairs(11, 160, 50, 590), "became slow with time"},
		{"rises, the new cluster does more", true, false, pairs(11, 160, 150, 300), "does less than a new one"},
		{"rises, slower by a part of little", true, false, pairs(11, 6, 3, 590), ""},
		{"rises, too few turns", true, false, pairs(4, 160, 150, 590), "latency rose"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := soakOnFake(t, "soak-judge-load", newSoakFake(t), nil)
			for i := 0; i < 60; i++ {
				interval := soakInterval{at: float64(i + 1), perSecond: 600, p99: 50 + float64(i%5)}
				if c.rises {
					interval.p99 += 3 * float64(i)
				}
				s.intervals = append(s.intervals, interval)
			}
			if s.suspect() != c.rises {
				t.Errorf("suspect: %v, want %v", !c.rises, c.rises)
			}
			if c.short {
				s.intervals = s.intervals[:4]
			}
			s.compared = c.compared
			lines := s.judgeLoad()
			failures := strings.Join(s.failed(), "\n")
			if (c.failure == "") != (failures == "") || !strings.Contains(failures, c.failure) {
				t.Errorf("failures %q, want %q; lines %v", failures, c.failure, lines)
			}
		})
	}
}

// What a key may hold, and what a read of it may give.
func TestSoakKey(t *testing.T) {
	now := time.Now()
	const bound = 500 * time.Millisecond
	k := &soakKey{name: "w1:s2", kind: soakString, cur: soakValue{present: true, seq: 3, size: 40}}
	if err := k.observe("$"+soakText(k.name, 3, 40), now, now, bound, false); err != nil {
		t.Fatal(err)
	}
	// An older value, no value, a value cut short and the value of another
	// key are all told.
	for _, reply := range []string{"$" + soakText(k.name, 2, 40), replyNil, "$" + soakText(k.name, 3, 40)[:39], "$" + soakText("w1:s3", 3, 40)} {
		if err := k.observe(reply, now, now, bound, false); err == nil {
			t.Errorf("a read with %s passed", reply)
		}
	}
	// After a write without a reply the key holds the old or the new
	// value, and nothing else; the read that settles it decides.
	k.open = []soakValue{{present: true, seq: 4, size: 12}}
	for _, reply := range []string{"$" + soakText(k.name, 3, 40), "$" + soakText(k.name, 4, 12)} {
		if err := k.observe(reply, now, now, bound, false); err != nil || len(k.open) != 1 {
			t.Errorf("a read with %s: %v, open %v", reply, err, k.open)
		}
	}
	if err := k.observe(replyNil, now, now, bound, false); err == nil {
		t.Error("a missing key passed with a write open")
	}
	if err := k.observe("$"+soakText(k.name, 4, 12), now, now, bound, true); err != nil || len(k.open) != 0 || k.cur.seq != 4 {
		t.Errorf("settled: %v, %+v", err, k)
	}
	if err := k.observe("$"+soakText(k.name, 3, 40), now, now, bound, false); err == nil {
		t.Error("the old value passed after the key was settled on the new one")
	}

	// A counter that is off by one.
	c := &soakKey{name: "w1:c3", kind: soakCounter, cur: soakValue{present: true, seq: 41}}
	if err := c.observe("$41", now, now, bound, false); err != nil {
		t.Fatal(err)
	}
	if err := c.observe("$40", now, now, bound, false); err == nil {
		t.Error("a count that is one short passed")
	}

	// A value with a time to live of 2 s, acknowledged 300 ms after it was
	// sent: there until 1.5 s after it was sent, gone 2.8 s after.
	e := &soakKey{name: "w1:e5", kind: soakVolatile, cur: soakValue{present: true, seq: 1, size: 20, ttl: 2 * time.Second, sent: now, acked: now.Add(300 * time.Millisecond)}}
	text := "$" + soakText(e.name, 1, 20)
	at := func(ms int) time.Time { return now.Add(time.Duration(ms) * time.Millisecond) }
	for _, c := range []struct {
		reply     string
		call, ret int
		passes    bool
	}{
		{text, 400, 410, true},
		{replyNil, 1400, 1410, false},
		{replyNil, 1600, 1610, true},
		{text, 2700, 2710, true},
		{text, 2900, 2910, false},
		{replyNil, 2900, 2910, true},
	} {
		key := *e
		err := key.observe(c.reply, at(c.call), at(c.ret), bound, false)
		if (err == nil) != c.passes {
			t.Errorf("a read with %s at %d ms: %v", shorten(c.reply), c.call, err)
		}
	}
	// How many keys the server may count for it.
	if low, high := e.span(now, bound); low != 0 || high != 1 {
		t.Errorf("span of a value with a time to live: %d to %d", low, high)
	}
	if low, high := k.span(now, bound); low != 1 || high != 1 {
		t.Errorf("span of a value: %d to %d", low, high)
	}
}

// The lines of a server's log: expected, cut, or neither.
func TestSortLines(t *testing.T) {
	listening := "shardcoredb 0.0.0 with 2 threads listening on 127.0.0.1:6379"
	for _, c := range []struct {
		name       string
		lines      []string
		unexpected int
		cut        int
	}{
		{"what a node writes when it starts and runs", []string{
			"shardcoredb: node 1 of cluster 1, one of 3 nodes, with its snapshots and logs in /data: it serves clients once it leads, and answers -READONLY or -TRYAGAIN until then",
			listening,
			"shardcoredb: cluster 1 is not founded yet. That needs all of its first nodes (1, 2, 3) up at the same time, once; this node waits for 2, 3. No shard has a leader before that. If one of them never comes, stop every node, empty the data directory of each and start them with another --peers",
			"shardcoredb: cluster 1 is founded, with the mark 4410d9c1e07f2b68",
			"shardcoredb: shard 1 has caught up with the leader of its group: it holds what that leader has committed, and votes from here on",
			"shardcoredb: shard 1: connected to node 3",
			"shardcoredb: replication: stepped down to follower since quorum is not active",
			"shardcoredb: shard 0: the connection to node 2 is gone (Ended)",
			"shardcoredb: shard 0: the connection to node 2 is gone (Io(104))",
			"shardcoredb: shard 1: node 2 is no longer a member of the shard's group: the connection to it is given up",
			"shardcoredb: the port for clients, 127.0.0.1:6379, was still in use, as happens for a moment after a server that listened there has ended: the start waited 250 ms and listened at try 2",
			"shardcoredb: shard 0: loaded 1203 keys from a snapshot of another node that ends at log entry 88213",
			"shardcoredb: shard 0: loaded 12 keys from the snapshot at log entry 400, executed 31 log entries behind it",
			"shardcoredb: event loop failed: node 2 is no longer a member of cluster 1: it was removed (members: 1, 3, 4). The server stops; its data directory is of no further use",
			"",
		}, 0, 0},
		{"the line of the standard output inside a message", []string{
			"shardcoredb: shard 1: connected to node " + listening,
			"4",
			"shardcoredb: shard 0: connected to node 3",
		}, 0, 1},
		{"a message cut by a kill, and the first line of the next start", []string{
			"shardcoredb: shard shardcoredb: shard 1: connected to node 2",
			"shardcoredb: shard 0: the connection to node 2 is shardcoredb: --peer-listen: the node listens for the other nodes on 127.0.0.1:1 (ports 1 to 2), and they reach it at '1=127.0.0.1:3' of --peers",
		}, 0, 2},
		{"a message the test does not know", []string{"shardcoredb: shard 1: something the test has never seen"}, 1, 0},
		{"a node that lost its data directory and nobody said so", []string{"shardcoredb: cluster 1 was founded before (mark 4410d9c1e07f2b68), and with this node: its data directory was lost. The node is a member that holds nothing. It gives no vote in a shard before it has caught up there"}, 1, 0},
		{"a message that says what went wrong", []string{"shardcoredb: shard 1: cannot write a snapshot: No space left on device"}, 1, 0},
		{"a panic", []string{
			"thread '<unnamed>' panicked at crates/shardcoredb/src/worker.rs:10:5:",
			"index out of bounds: the len is 3 but the index is 7",
			"note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace",
		}, 3, 0},
		{"a panic in front of an expected line", []string{"thread 'x' panicked at src/a.rs:1:1:shardcoredb: shard 0: connected to node 3"}, 1, 0},
		{"an unknown message in front of an expected line", []string{"shardcoredb: shard 1: cannot write a snapshot: shardcoredb: shard 0: connected to node 3"}, 1, 0},
	} {
		unexpected, cut, keep := sortLines(c.lines, true)
		if len(unexpected) != c.unexpected || cut != c.cut || keep != 0 {
			t.Errorf("%s: unexpected %q, %d cut, %d kept", c.name, unexpected, cut, keep)
		}
	}
	// A line whose end may be the next line is kept until that is written.
	if _, _, keep := sortLines([]string{"shardcoredb: shard 1: connected to node " + listening}, false); keep != 1 {
		t.Errorf("%d lines kept", keep)
	}
}

// Time in which the test program stood still does not count against a
// limit.
func TestSoakStallsDoNotCount(t *testing.T) {
	s := soakOnFake(t, "soak-stall", newSoakFake(t), nil)
	begin := s.mark()
	time.Sleep(300 * time.Millisecond)
	if !s.expired(begin, 200*time.Millisecond) {
		t.Fatal("300 ms are not more than 200 ms")
	}
	s.stalled(time.Second)
	if s.expired(begin, 200*time.Millisecond) {
		t.Fatalf("a limit of 200 ms passed after %v of running", s.since(begin))
	}
	// The same for the limits of starts and changes of the members.
	deadline := runNow().Add(-time.Millisecond)
	if !overdue(deadline) {
		t.Fatal("a limit in the past has not passed")
	}
	s.stalled(5 * time.Second)
	if overdue(deadline) {
		t.Fatal("a limit passed by the time of a stall")
	}
	// The servers stood still too: what was sent before is not decided.
	if s.settled(time.Now().Add(-time.Hour)) {
		t.Fatal("a write without a reply counts as decided right after a stall")
	}
}

// A key runs out by the wall clock. After a sleep of the machine that clock
// has moved on and the monotonic one has not: a value that is gone then is
// no failure, and one that is still there is.
func TestSoakClockStep(t *testing.T) {
	sent := time.Now().Round(0)
	value := soakValue{present: true, seq: 1, size: 20, ttl: 14 * time.Second, sent: sent, acked: sent}
	after := sent.Add(time.Hour)
	k := &soakKey{name: "w1:e5", kind: soakVolatile, cur: value}
	if err := k.observe("$"+soakText(k.name, 1, 20), after, after, 500*time.Millisecond, false); err == nil {
		t.Error("a value that outlived its time by the wall clock passed")
	}
	if err := k.observe(replyNil, after, after, 500*time.Millisecond, false); err != nil {
		t.Error(err)
	}
	now := time.Now()
	if step := stepOf(now, now.Add(time.Second)); step != 0 {
		t.Errorf("a clock that did not jump: %v", step)
	}
	// The times the writers note carry no monotonic reading, or the
	// comparisons above would ignore the jump.
	f := newSoakFake(t)
	s := &soakSession{nodes: f.endpoints, timeout: time.Second}
	defer s.drop()
	_, _, call, ret := s.do(context.Background(), "GET", "x")
	if call != call.Round(0) || ret != ret.Round(0) {
		t.Error("the times of a command have a monotonic reading")
	}
}
