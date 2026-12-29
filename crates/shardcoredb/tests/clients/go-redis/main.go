// Checks PING, SET, GET, MGET and DEL against a running server through go-redis.
//
//	go run . -addr 127.0.0.1:6379
//
// With -cluster it checks instead that a client can follow a change of
// leader in a cluster of replicated nodes (cluster.go). It ends the process
// of the node that leads, so it is given the process ids of the nodes:
//
//	go run . -cluster 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -pids 1=411,2=412,3=413
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6379", "server address")
	cluster := flag.String("cluster", "", "the client addresses of the nodes of a cluster, as <id>=<host>:<port>,...")
	pids := flag.String("pids", "", "the process ids of those nodes, as <id>=<pid>,...")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if *cluster != "" {
		if err := followLeader(ctx, *cluster, *pids); err != nil {
			fmt.Fprintf(os.Stderr, "FAIL go-redis (cluster): %v\n", err)
			os.Exit(1)
		}
		return
	}

	// The server speaks RESP2 only. With protocol 3 (the default), go-redis
	// first sends HELLO 3 and falls back to RESP2 when it is refused; both
	// paths are checked. The client also identifies itself with
	// CLIENT SETINFO on every new connection.
	for _, protocol := range []int{2, 3} {
		rdb := redis.NewClient(&redis.Options{
			Addr:     *addr,
			Protocol: protocol,
			PoolSize: 16,
		})
		if err := check(ctx, rdb); err != nil {
			fmt.Fprintf(os.Stderr, "FAIL go-redis (protocol %d): %v\n", protocol, err)
			os.Exit(1)
		}
		_ = rdb.Close()
		fmt.Printf("ok   go-redis (protocol %d): PING, SET, GET, MGET, DEL, SET NX PX, pipeline, concurrent clients\n", protocol)
	}
}

// followLeader runs the check of a cluster; see cluster.go.
func followLeader(ctx context.Context, cluster, pidList string) error {
	addrs, ids, err := parseNodes(cluster)
	if err != nil {
		return fmt.Errorf("-cluster: %w", err)
	}
	pidTexts, _, err := parseNodes(pidList)
	if err != nil {
		return fmt.Errorf("-pids: %w", err)
	}
	pids := map[int]int{}
	for _, id := range ids {
		pid, err := strconv.Atoi(pidTexts[id])
		if err != nil {
			return fmt.Errorf("-pids: no process id for node %d", id)
		}
		pids[id] = pid
	}
	f := newFollower(addrs, ids, 2)
	defer f.close()
	if err := checkCluster(ctx, f, pids); err != nil {
		return err
	}
	fmt.Printf("ok   go-redis (cluster): writes follow the leader through %d moves; the node that leads after the leader was ended has every write\n", f.moves)
	return nil
}

func check(ctx context.Context, rdb *redis.Client) error {
	if pong, err := rdb.Ping(ctx).Result(); err != nil || pong != "PONG" {
		return fmt.Errorf("PING: %q, %v", pong, err)
	}

	if _, err := rdb.Get(ctx, "go:missing").Result(); !errors.Is(err, redis.Nil) {
		return fmt.Errorf("GET of a missing key: want redis.Nil, got %v", err)
	}
	if ok, err := rdb.Set(ctx, "go:key", "value", 0).Result(); err != nil || ok != "OK" {
		return fmt.Errorf("SET: %q, %v", ok, err)
	}
	if value, err := rdb.Get(ctx, "go:key").Result(); err != nil || value != "value" {
		return fmt.Errorf("GET: %q, %v", value, err)
	}

	// Binary-safe values, large enough to span many reads.
	blob := bytes.Repeat([]byte{0, '\r', '\n', 0xff, 'x'}, 200_000)
	if err := rdb.Set(ctx, "go:blob", blob, 0).Err(); err != nil {
		return fmt.Errorf("SET blob: %v", err)
	}
	if got, err := rdb.Get(ctx, "go:blob").Bytes(); err != nil || !bytes.Equal(got, blob) {
		return fmt.Errorf("GET blob: %d bytes, %v", len(got), err)
	}

	if removed, err := rdb.Del(ctx, "go:key", "go:blob", "go:missing").Result(); err != nil || removed != 2 {
		return fmt.Errorf("DEL: %d, %v", removed, err)
	}
	if _, err := rdb.Get(ctx, "go:key").Result(); !errors.Is(err, redis.Nil) {
		return fmt.Errorf("GET after DEL: want redis.Nil, got %v", err)
	}

	// SET NX PX: a lock that expires.
	if ok, err := rdb.SetNX(ctx, "go:lock", "a", 300*time.Millisecond).Result(); err != nil || !ok {
		return fmt.Errorf("SET NX PX on a free key: %v, %v", ok, err)
	}
	if ok, err := rdb.SetNX(ctx, "go:lock", "b", 300*time.Millisecond).Result(); err != nil || ok {
		return fmt.Errorf("SET NX PX on a held key: %v, %v", ok, err)
	}
	if ok, err := rdb.SetXX(ctx, "go:lock:none", "x", 0).Result(); err != nil || ok {
		return fmt.Errorf("SET XX on a missing key: %v, %v", ok, err)
	}
	time.Sleep(400 * time.Millisecond)
	if _, err := rdb.Get(ctx, "go:lock").Result(); !errors.Is(err, redis.Nil) {
		return fmt.Errorf("GET of an expired key: want redis.Nil, got %v", err)
	}
	if ok, err := rdb.SetNX(ctx, "go:lock", "b", time.Minute).Result(); err != nil || !ok {
		return fmt.Errorf("SET NX PX after expiry: %v, %v", ok, err)
	}
	if err := rdb.Del(ctx, "go:lock").Err(); err != nil {
		return fmt.Errorf("DEL lock: %v", err)
	}

	// Multi-key commands. With several server threads the keys are spread
	// over shards, so the replies are gathered from more than one thread.
	const multi = 64
	keys := make([]string, 0, multi+1)
	for i := 0; i < multi; i++ {
		key := fmt.Sprintf("go:multi:%d", i)
		keys = append(keys, key)
		if err := rdb.Set(ctx, key, i, 0).Err(); err != nil {
			return fmt.Errorf("SET %s: %v", key, err)
		}
	}
	keys = append(keys, "go:multi:missing")
	values, err := rdb.MGet(ctx, keys...).Result()
	if err != nil || len(values) != multi+1 {
		return fmt.Errorf("MGET: %d values, %v", len(values), err)
	}
	for i, value := range values[:multi] {
		if value != fmt.Sprint(i) {
			return fmt.Errorf("MGET value %d: %v", i, value)
		}
	}
	if values[multi] != nil {
		return fmt.Errorf("MGET of a missing key: %v", values[multi])
	}
	if removed, err := rdb.Del(ctx, keys...).Result(); err != nil || removed != multi {
		return fmt.Errorf("multi-key DEL: %d, %v", removed, err)
	}
	if values, err := rdb.MGet(ctx, keys...).Result(); err != nil || len(values) != multi+1 || values[0] != nil || values[multi-1] != nil {
		return fmt.Errorf("MGET after DEL: %v, %v", values, err)
	}

	// A pipeline: many requests in one write, replies matched in order.
	pipe := rdb.Pipeline()
	const n = 1000
	gets := make([]*redis.StringCmd, n)
	mgets := make([]*redis.SliceCmd, n)
	dels := make([]*redis.IntCmd, n)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("go:pipe:%d", i)
		other := fmt.Sprintf("go:pipe:other:%d", i)
		pipe.Set(ctx, key, i, 0)
		gets[i] = pipe.Get(ctx, key)
		pipe.Set(ctx, other, -i, 0)
		mgets[i] = pipe.MGet(ctx, other, "go:pipe:missing", key)
		dels[i] = pipe.Del(ctx, key, other, "go:pipe:missing")
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("pipeline: %v", err)
	}
	for i := 0; i < n; i++ {
		if value, err := gets[i].Int(); err != nil || value != i {
			return fmt.Errorf("pipeline GET %d: %d, %v", i, value, err)
		}
		values, err := mgets[i].Result()
		if err != nil || len(values) != 3 || values[0] != fmt.Sprint(-i) || values[1] != nil || values[2] != fmt.Sprint(i) {
			return fmt.Errorf("pipeline MGET %d: %v, %v", i, values, err)
		}
		if removed, err := dels[i].Result(); err != nil || removed != 2 {
			return fmt.Errorf("pipeline DEL %d: %d, %v", i, removed, err)
		}
	}

	// Concurrent clients on the connection pool.
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for worker := 0; worker < 32; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			key := fmt.Sprintf("go:worker:%d", worker)
			for i := 0; i < 200; i++ {
				want := fmt.Sprintf("%d:%d", worker, i)
				if err := rdb.Set(ctx, key, want, 0).Err(); err != nil {
					errs <- fmt.Errorf("worker SET: %v", err)
					return
				}
				if got, err := rdb.Get(ctx, key).Result(); err != nil || got != want {
					errs <- fmt.Errorf("worker GET: %q, want %q, %v", got, want, err)
					return
				}
			}
			if err := rdb.Del(ctx, key).Err(); err != nil {
				errs <- fmt.Errorf("worker DEL: %v", err)
			}
		}(worker)
	}
	wg.Wait()
	close(errs)
	return <-errs
}
