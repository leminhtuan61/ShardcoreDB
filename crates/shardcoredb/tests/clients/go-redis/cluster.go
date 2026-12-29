package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
)

// A client of a cluster of replicated nodes, of which one serves clients at
// a time. It talks to one node and moves on when that node says to: to the
// node that `-READONLY Node <id> leads ...` names, and to the next node when
// the connection fails. After `-TRYAGAIN` it asks the same node again.
type follower struct {
	nodes map[int]*redis.Client
	ids   []int
	// The node the next command goes to.
	at int
	// How often the client went to another node.
	moves int
}

// parseNodes reads `<id>=<value>,...`.
func parseNodes(list string) (map[int]string, []int, error) {
	values, ids := map[int]string{}, []int{}
	for _, entry := range strings.Split(list, ",") {
		id, value, found := strings.Cut(entry, "=")
		number, err := strconv.Atoi(id)
		if !found || err != nil {
			return nil, nil, fmt.Errorf("%q is not <id>=<value>", entry)
		}
		values[number] = value
		ids = append(ids, number)
	}
	return values, ids, nil
}

func newFollower(addrs map[int]string, ids []int, protocol int) *follower {
	f := &follower{nodes: map[int]*redis.Client{}, ids: ids, at: ids[0]}
	for id, addr := range addrs {
		f.nodes[id] = redis.NewClient(&redis.Options{
			Addr:        addr,
			Protocol:    protocol,
			MaxRetries:  -1,
			DialTimeout: time.Second,
			ReadTimeout: 2 * time.Second,
		})
	}
	return f
}

func (f *follower) close() {
	for _, node := range f.nodes {
		_ = node.Close()
	}
}

// leaderIn returns the node that a `-READONLY` reply names.
func leaderIn(message string) (int, bool) {
	rest, found := strings.CutPrefix(message, "READONLY Node ")
	if !found {
		return 0, false
	}
	id, _, _ := strings.Cut(rest, " ")
	number, err := strconv.Atoi(id)
	return number, err == nil
}

// do runs a command on the node that serves clients, following the replies
// of the nodes that do not until one does. A reply that is not about who
// leads, an error reply included, is the result.
func (f *follower) do(ctx context.Context, command func(*redis.Client) error) error {
	for {
		err := command(f.nodes[f.at])
		if err == nil || errors.Is(err, redis.Nil) {
			return err
		}
		if ctx.Err() != nil {
			return fmt.Errorf("no node served the command in time; the last said: %w", err)
		}
		message := err.Error()
		switch leader, named := leaderIn(message); {
		case named:
			if _, known := f.nodes[leader]; !known {
				return fmt.Errorf("a node names a leader that is not in the list: %s", message)
			}
			f.at = leader
			f.moves++
		case strings.HasPrefix(message, "TRYAGAIN "):
			time.Sleep(20 * time.Millisecond)
		case strings.HasPrefix(message, "ERR ") || strings.HasPrefix(message, "WRONGTYPE "):
			return err
		default:
			// The connection failed, or the node took too long: the next
			// one in the list may know more.
			for i, id := range f.ids {
				if id == f.at {
					f.at = f.ids[(i+1)%len(f.ids)]
					break
				}
			}
			f.moves++
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// role asks a node what it is: the `role` and `leader_node_id` of HELLO.
func role(ctx context.Context, node *redis.Client) (string, int64, error) {
	reply, err := node.Do(ctx, "HELLO").Result()
	if err != nil {
		return "", 0, err
	}
	var name string
	var leader int64
	switch fields := reply.(type) {
	case []any:
		for i := 0; i+1 < len(fields); i += 2 {
			switch fields[i] {
			case "role":
				name, _ = fields[i+1].(string)
			case "leader_node_id":
				leader, _ = fields[i+1].(int64)
			}
		}
	case map[any]any:
		name, _ = fields["role"].(string)
		leader, _ = fields["leader_node_id"].(int64)
	default:
		return "", 0, fmt.Errorf("HELLO: %v", reply)
	}
	return name, leader, nil
}

// checkCluster writes through whichever node leads, ends the process of
// that node, and goes on: the client must find the node that leads then,
// and that node must have every write that was answered.
func checkCluster(ctx context.Context, f *follower, pids map[int]int) error {
	const count = 200
	write := func(round string) error {
		for i := 0; i < count; i++ {
			key, value := fmt.Sprintf("go:%s:%d", round, i), fmt.Sprintf("%s-%d", round, i)
			err := f.do(ctx, func(node *redis.Client) error { return node.Set(ctx, key, value, 0).Err() })
			if err != nil {
				return fmt.Errorf("SET %s: %w", key, err)
			}
			err = f.do(ctx, func(node *redis.Client) error { return node.Incr(ctx, "go:count").Err() })
			if err != nil {
				return fmt.Errorf("INCR: %w", err)
			}
		}
		return nil
	}
	read := func(round string) error {
		for i := 0; i < count; i++ {
			key, want := fmt.Sprintf("go:%s:%d", round, i), fmt.Sprintf("%s-%d", round, i)
			var got string
			err := f.do(ctx, func(node *redis.Client) (err error) {
				got, err = node.Get(ctx, key).Result()
				return err
			})
			if err != nil || got != want {
				return fmt.Errorf("GET %s: %q, %v, want %q", key, got, err, want)
			}
		}
		return nil
	}

	// Starting at a node that may not lead.
	if err := write("before"); err != nil {
		return err
	}
	first := f.at
	if name, leader, err := role(ctx, f.nodes[first]); err != nil || name != "master" || leader != int64(first) {
		return fmt.Errorf("HELLO on the leader, node %d: role %q, leader %d, %v", first, name, leader, err)
	}
	for _, id := range f.ids {
		if id == first {
			continue
		}
		// A node that does not lead says so, and names the one that does.
		err := f.nodes[id].Set(ctx, "go:refused", "x", 0).Err()
		if leader, named := leaderIn(fmt.Sprint(err)); !named || leader != first {
			return fmt.Errorf("SET on node %d, which does not lead: %v", id, err)
		}
		if name, leader, err := role(ctx, f.nodes[id]); err != nil || name != "replica" || leader != int64(first) {
			return fmt.Errorf("HELLO on node %d: role %q, leader %d, %v", id, name, leader, err)
		}
	}

	if err := syscall.Kill(pids[first], syscall.SIGKILL); err != nil {
		return fmt.Errorf("end node %d: %w", first, err)
	}
	if err := write("after"); err != nil {
		return err
	}
	if f.at == first {
		return fmt.Errorf("node %d was ended and still answers", first)
	}
	for _, round := range []string{"before", "after"} {
		if err := read(round); err != nil {
			return err
		}
	}
	var total int64
	err := f.do(ctx, func(node *redis.Client) (err error) {
		total, err = node.Get(ctx, "go:count").Int64()
		return err
	})
	// An INCR whose reply was lost with the old leader may have been
	// counted, and is then sent again.
	if err != nil || total < 2*count || total > 2*count+1 {
		return fmt.Errorf("the counter is %d after %d increments, %v", total, 2*count, err)
	}
	if err := f.do(ctx, func(node *redis.Client) error { return node.Get(ctx, "go:refused").Err() }); !errors.Is(err, redis.Nil) {
		return fmt.Errorf("a write that was refused is there: %v", err)
	}
	return nil
}
