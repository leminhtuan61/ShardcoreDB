package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

// conn is one connection that speaks just enough RESP2 for the workload. It
// is written here instead of taken from a client library so that nothing is
// ever retried or sent on another connection behind the test's back: one
// command is written once, and any error after that leaves its outcome
// unknown and the connection unusable.
type conn struct {
	nc net.Conn
	r  *bufio.Reader
}

func dial(addr string, timeout time.Duration) (*conn, error) {
	nc, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	return &conn{nc: nc, r: bufio.NewReader(nc)}, nil
}

func (c *conn) close() {
	_ = c.nc.Close()
}

// do sends one command and reads its reply, both within the timeout. The
// reply comes back in the text form described in history.go. After an error
// the connection must be closed.
func (c *conn) do(timeout time.Duration, args ...string) (string, error) {
	if err := c.nc.SetDeadline(time.Now().Add(timeout)); err != nil {
		return "", err
	}
	request := make([]byte, 0, 64)
	request = append(request, '*')
	request = strconv.AppendInt(request, int64(len(args)), 10)
	request = append(request, '\r', '\n')
	for _, arg := range args {
		request = append(request, '$')
		request = strconv.AppendInt(request, int64(len(arg)), 10)
		request = append(request, '\r', '\n')
		request = append(request, arg...)
		request = append(request, '\r', '\n')
	}
	if _, err := c.nc.Write(request); err != nil {
		return "", err
	}
	return c.readReply()
}

func (c *conn) readReply() (string, error) {
	line, err := c.r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if len(line) < 3 || line[len(line)-2] != '\r' {
		return "", fmt.Errorf("malformed reply line %q", line)
	}
	line = line[:len(line)-2]
	switch line[0] {
	case '+', '-', ':':
		return line, nil
	case '$':
		length, err := strconv.Atoi(line[1:])
		if err != nil || length < -1 {
			return "", fmt.Errorf("malformed bulk length %q", line)
		}
		if length == -1 {
			return replyNil, nil
		}
		body := make([]byte, length+2)
		if _, err := io.ReadFull(c.r, body); err != nil {
			return "", err
		}
		return "$" + string(body[:length]), nil
	case '*':
		count, err := strconv.Atoi(line[1:])
		if err != nil || count < 0 {
			return "", fmt.Errorf("malformed array length %q", line)
		}
		reply := "*"
		for i := 0; i < count; i++ {
			element, err := c.readReply()
			if err != nil {
				return "", err
			}
			if i > 0 {
				reply += " "
			}
			reply += element
		}
		return reply, nil
	}
	return "", fmt.Errorf("unexpected reply type in %q", line)
}

// ping reports whether the server at addr answers PING within the timeout.
func ping(addr string, timeout time.Duration) error {
	c, err := dial(addr, timeout)
	if err != nil {
		return err
	}
	defer c.close()
	reply, err := c.do(timeout, "PING")
	if err != nil {
		return err
	}
	if reply != "+PONG" {
		return errors.New("PING answered with " + reply)
	}
	return nil
}

// nodeInfo is what a node of a cluster says about itself and the cluster in
// the replication section of INFO.
type nodeInfo struct {
	// The node says that it is the one that serves clients.
	leads bool
	// The number of the node that it takes for the leader, or 0.
	leader int
	// What the shards of the node have counted since it started, by the
	// name of the line without `raft_`.
	counters map[string]int64
	// Whether the node says if it is ready, and what it says: every shard
	// knows a leader and holds what was committed when the node started.
	// Only a server that has the field is asked to be ready.
	saysReady, ready bool
	// The number of shards the node serves clients on, or -1 if it does not
	// say.
	served int
	// The figures of every shard, in the order of their numbers.
	shards []shardInfo
}

// shardInfo is what a node says about one of its shards.
type shardInfo struct {
	leads bool
	// The term the shard is in, and how far its log is committed and
	// executed.
	term, commit, applied int64
}

// servesAll reports whether the node says that it is the one that serves
// clients, on every shard it has if it says on how many.
func (i nodeInfo) servesAll() bool {
	return i.leads && (i.served < 0 || i.served == len(i.shards))
}

// leadsAll reports whether the node leads every one of its shards.
func (i nodeInfo) leadsAll() bool {
	for _, shard := range i.shards {
		if !shard.leads {
			return false
		}
	}
	return i.leads && len(i.shards) > 0
}

// parseShard reads the line of one shard: `role=leader,term=3,...`.
func parseShard(line string) shardInfo {
	var shard shardInfo
	for _, field := range strings.Split(line, ",") {
		name, value, _ := strings.Cut(field, "=")
		n, _ := strconv.ParseInt(value, 10, 64)
		switch name {
		case "role":
			shard.leads = value == "leader"
		case "term":
			shard.term = n
		case "commit":
			shard.commit = n
		case "applied":
			shard.applied = n
		}
	}
	return shard
}

// askInfo asks the node at addr what it is.
func askInfo(addr string, timeout time.Duration) (nodeInfo, error) {
	info := nodeInfo{served: -1}
	c, err := dial(addr, timeout)
	if err != nil {
		return info, err
	}
	defer c.close()
	reply, err := c.do(timeout, "INFO", "replication")
	if err != nil {
		return info, err
	}
	if reply == "" || reply[0] != '$' {
		return info, errors.New("INFO answered with " + reply)
	}
	for _, line := range strings.Split(reply[1:], "\n") {
		name, value, found := strings.Cut(strings.TrimSpace(line), ":")
		if !found {
			continue
		}
		switch name {
		case "role":
			info.leads = value == "master"
		case "leader_node_id":
			info.leader, _ = strconv.Atoi(value)
		case "ready":
			info.saysReady, info.ready = true, value == "1"
		case "shards_served":
			if n, err := strconv.Atoi(value); err == nil {
				info.served = n
			}
		default:
			if number, found := strings.CutPrefix(name, "shard_"); found {
				if n, err := strconv.Atoi(number); err == nil && n == len(info.shards) {
					info.shards = append(info.shards, parseShard(value))
				}
				continue
			}
			if counter, found := strings.CutPrefix(name, "raft_"); found {
				if n, err := strconv.ParseInt(value, 10, 64); err == nil {
					if info.counters == nil {
						info.counters = map[string]int64{}
					}
					info.counters[counter] = n
				}
			}
		}
	}
	return info, nil
}

// findLeader asks every node who leads and returns the number of the node
// that most of those that answered name, itself included; 0 if none is named.
// It is the cluster's own opinion at one moment and may be out of date by the
// time it is used.
func findLeader(nodes []endpoint, timeout time.Duration) int {
	votes := map[int]int{}
	known := map[int]bool{}
	for _, node := range nodes {
		known[node.id] = true
	}
	for _, node := range nodes {
		info, err := askInfo(node.addr, timeout)
		if err != nil {
			continue
		}
		if info.leads {
			// A node's word about itself weighs more than what the others
			// have heard.
			votes[node.id] += 2
		} else if known[info.leader] {
			votes[info.leader]++
		}
	}
	leader, most := 0, 0
	for _, node := range nodes {
		if votes[node.id] > most {
			leader, most = node.id, votes[node.id]
		}
	}
	return leader
}

// The counters of the nodes that say how the logs were kept short and how
// nodes that had fallen behind them were caught up: snapshots written with
// the log cut behind them, snapshots sent to another node, and snapshots
// that a node took in, or failed to.
var snapshotCounters = []string{"compactions", "snapshots_sent", "loads_done", "loads_failed"}

// counterWatch adds up counters of the nodes over a run. A node counts from
// zero again when it is restarted, so the nodes are asked twice a second and
// what a node gained between two answers is added; what it counted between
// its last answer and a kill is missed.
type counterWatch struct {
	// The members of the moment.
	nodes func() []endpoint
	stop  chan struct{}
	done  chan struct{}
	last  map[int]map[string]int64
	total map[string]int64
}

func watchCounters(nodes func() []endpoint) *counterWatch {
	w := &counterWatch{
		nodes: nodes, stop: make(chan struct{}), done: make(chan struct{}),
		last: map[int]map[string]int64{}, total: map[string]int64{},
	}
	go func() {
		defer close(w.done)
		for {
			w.sample()
			select {
			case <-w.stop:
				return
			case <-time.After(500 * time.Millisecond):
			}
		}
	}()
	return w
}

func (w *counterWatch) sample() {
	for _, node := range w.nodes() {
		i := node.id
		info, err := askInfo(node.addr, 300*time.Millisecond)
		if err != nil || info.counters == nil {
			continue
		}
		for _, name := range snapshotCounters {
			now, before := info.counters[name], w.last[i][name]
			if now < before {
				// The node has started anew.
				before = 0
			}
			w.total[name] += now - before
		}
		w.last[i] = info.counters
	}
}

// Stop takes a last sample and returns the sums.
func (w *counterWatch) Stop() map[string]int64 {
	close(w.stop)
	<-w.done
	w.sample()
	return w.total
}
