package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"time"
)

// A latency that rose, or a throughput that fell, over the hours of a run
// says nothing yet about the cluster: both follow what else the machine and
// its disk do. So such a change only makes the run suspicious. Whether the
// cluster became slow with its age is then measured: a new cluster of the
// same kind is started beside it and filled, and the two take the same load
// in turns of half a minute, one standing still while the other works. What
// the machine does meets both alike; what is left is what the hours did.

// soakTurns is how the two clusters are compared.
type soakTurns struct {
	// How long the new cluster is filled first, how long a cluster works
	// before a turn is measured, and how long a turn is.
	fill, lead, turn time.Duration
	// How many pairs of turns are measured. A pair that a stall or a jump of
	// the clock touched is done again, up to as many times over.
	pairs int
}

var soakTurnsUsual = soakTurns{fill: 2 * time.Minute, lead: 5 * time.Second, turn: 30 * time.Second, pairs: 11}

// The fewest pairs that a verdict takes, and what of a pair counts as slow:
// a 99th percentile of more than one and a half times that of the new
// cluster and 5 ms more, a throughput of less than two thirds. Single pairs
// of two healthy clusters on a busy machine lie between a third and twice
// for both; the middle of 11 pairs passes these limits about once in 200
// times, and that of a cluster half as fast nearly always.
const (
	soakFewestPairs = 5
	soakSlowerRatio = 1.5
	soakSlowerFloor = 5.0
	soakFewerRatio  = 2.0 / 3
)

// soakPair is one turn of each cluster, right after each other.
type soakPair struct{ old, fresh soakInterval }

// soakComparison is what the turns gave, or why there are none.
type soakComparison struct {
	pairs []soakPair
	err   error
}

// verdict says whether the old cluster is the slower one: by the median of
// the pairs, which a few turns that something else disturbed do not move.
func (c soakComparison) verdict() (text string, slower, fewer, open bool) {
	if len(c.pairs) < soakFewestPairs {
		text = fmt.Sprintf("the comparison with a new cluster gave %d pairs of turns, too few for a verdict", len(c.pairs))
		if c.err != nil {
			text += ": " + c.err.Error()
		}
		return text, false, false, true
	}
	var ratio, more, speed, old, fresh []float64
	for _, p := range c.pairs {
		ratio = append(ratio, p.old.p99/max(p.fresh.p99, 0.001))
		more = append(more, p.old.p99-p.fresh.p99)
		speed = append(speed, p.old.perSecond/max(p.fresh.perSecond, 0.001))
		old, fresh = append(old, p.old.p99), append(fresh, p.fresh.p99)
	}
	slower = median(ratio) > soakSlowerRatio && median(more) > soakSlowerFloor
	fewer = median(speed) < soakFewerRatio
	text = fmt.Sprintf("in %d turns each beside a new cluster of the same kind: 99th percentile %.2f ms, the new one %.2f ms, %.2f times as much in the middle pair; throughput %.2f times that of the new one",
		len(c.pairs), median(old), median(fresh), median(ratio), median(speed))
	return text, slower, fewer, false
}

// compareFresh starts a new cluster with the options of this one and
// measures the two in turns.
func (s *soak) compareFresh(ctx context.Context) soakComparison {
	o := s.o
	o.out = filepath.Join(s.o.out, "fresh")
	o.seed++
	if err := os.MkdirAll(o.out, 0o755); err != nil {
		return soakComparison{err: err}
	}
	servers, err := newCluster(o)
	if err != nil {
		return soakComparison{err: err}
	}
	defer servers.Close()
	if err := servers.Start(); err != nil {
		return soakComparison{err: err}
	}
	fresh, err := newSoak(o, s.so, servers.Endpoints, servers)
	if err != nil {
		return soakComparison{err: err}
	}
	defer fresh.close()
	fresh.stalls = s.stalls
	if err := fresh.serving(o.recovery); err != nil {
		return soakComparison{err: err}
	}
	result := s.takeTurns(ctx, fresh, soakTurnsUsual)
	fresh.scanLogs(true)
	for _, failure := range fresh.failed() {
		s.finding("the new cluster that this one was compared with: %s", failure)
	}
	return result
}

// takeTurns lets this cluster and the new one take the load in turns. The
// load of this one goes on afterwards.
func (s *soak) takeTurns(ctx context.Context, fresh *soak, turns soakTurns) soakComparison {
	// Both reckon with the same stalls and the same time, so that both have
	// as many keys to use at a time.
	fresh.stalls, fresh.started = s.stalls, s.started
	fresh.rate.Store(s.rate.Load())
	s.beside.Store(fresh)
	defer s.beside.Store(nil)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	fresh.mu.Lock()
	fresh.stop = cancel
	fresh.mu.Unlock()

	s.gate.shut()
	defer s.gate.open()
	freshCtx, stopFresh := context.WithCancel(context.Background())
	clients := fresh.startAll(freshCtx)
	defer func() {
		stopFresh()
		clients.Wait()
	}()
	s.pass(ctx, turns.fill)
	fresh.gate.shut()
	defer fresh.gate.open()

	var result soakComparison
	table, err := os.Create(filepath.Join(s.o.out, "fresh.tsv"))
	if err != nil {
		return soakComparison{err: err}
	}
	defer table.Close()
	fmt.Fprintln(table, "cluster\t"+soakIntervalHeader)
	// One turn of one cluster; false if something touched it.
	turn := func(of *soak) (soakInterval, bool) {
		of.gate.open()
		s.pass(ctx, turns.lead)
		of.cut()
		of.disk.cut()
		of.dirty.Store(false)
		s.pass(ctx, turns.turn)
		interval := of.interval()
		of.gate.shut()
		return interval, !interval.disturbed && ctx.Err() == nil
	}
	order := rand.New(rand.NewSource(s.o.seed ^ 0x7475726e))
	for try := 0; try < 2*turns.pairs && len(result.pairs) < turns.pairs && ctx.Err() == nil; try++ {
		var pair soakPair
		var one, two bool
		// Which one goes first is drawn, so that a load of the machine that
		// rises or falls favours neither.
		if order.Intn(2) == 0 {
			pair.old, one = turn(s)
			pair.fresh, two = turn(fresh)
		} else {
			pair.fresh, two = turn(fresh)
			pair.old, one = turn(s)
		}
		if ctx.Err() != nil {
			break
		}
		fmt.Fprintf(table, "old\t%s\nnew\t%s\n", pair.old.row(), pair.fresh.row())
		if one && two {
			result.pairs = append(result.pairs, pair)
		}
	}
	return result
}

// pass waits for `d` of the time the test program runs, or until the
// context ends.
func (s *soak) pass(ctx context.Context, d time.Duration) {
	begin := s.mark()
	for ctx.Err() == nil && !s.expired(begin, d) {
		sleep(ctx, min(d/10+time.Millisecond, 100*time.Millisecond))
	}
}
