package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// The faults of the long run. Each ends healed, and the cluster must serve
// again within the time allowed before the next thing happens.
const (
	// A node is killed and started again a few seconds later.
	faultKill = "kill"
	// A node is stopped (SIGSTOP) and continued a few seconds later.
	faultPause = "pause"
	// The same two for the node that leads.
	faultKillLeader  = "kill-leader"
	faultPauseLeader = "pause-leader"
	// A node that does not lead is killed and kept away until the leader
	// has cut its log twice in every shard, so that the node cannot be
	// brought up to date from the log, and then started.
	faultSnapshot = "snapshot"
	// A node is replaced: a node under a new number is added as a learner
	// and started, promoted, and an old voter is removed (MEMBER ADD,
	// PROMOTE and REMOVE).
	faultReplace = "replace"
)

// The order of the faults is a shuffle of this deck, again and again, so
// that every kind comes about as often as it has cards.
var soakDeck = []string{faultKill, faultPause, faultKillLeader, faultPauseLeader, faultSnapshot, faultReplace, faultKill, faultPause}

// soakFault is one fault and how the cluster took it.
type soakFault struct {
	at     float64
	from   time.Time
	to     time.Time
	kind   string
	node   int
	detail string
	// From the start of the fault until the cluster served again after it
	// was healed, and the longest time in which the probe got no write
	// answered; both without the time the test program stood still.
	took, unserved time.Duration
	// A node came back by a snapshot of another node.
	snapshot bool
	failed   bool
}

// direct runs the faults and the checks for the length of the run: it
// waits for whichever is next, does it, and goes on. It returns when the
// time of the run has passed or the context has ended.
func (s *soak) direct(ctx context.Context) {
	var deck []string
	gap := func() time.Duration {
		// Between half and one and a half times the mean.
		return time.Duration(float64(s.so.faultEvery) * (0.5 + s.rng.Float64()))
	}
	// The checks come at uneven times too, so that they do not always find
	// the set of keys at the same point of its rise and fall.
	untilCheck := func() time.Duration {
		return time.Duration(float64(s.so.verifyEvery) * (0.75 + 0.5*s.rng.Float64()))
	}
	nextFault, nextCheck := s.elapsed()+gap(), s.elapsed()+untilCheck()
	var members *memberNemesis
	if s.c != nil {
		members = &memberNemesis{faultTargets: faultTargets{
			cluster: s.c, history: newHistory(), rng: rand.New(rand.NewSource(s.o.seed ^ 0x6d656d62)), recovery: s.o.recovery,
		}, size: s.o.nodes, wiped: map[int]bool{}}
	}
	for ctx.Err() == nil {
		now := s.elapsed()
		// The last check of the run is the one at its end.
		if now >= s.o.duration {
			return
		}
		switch {
		case now >= nextCheck:
			s.verify(false)
			nextCheck = s.elapsed() + untilCheck()
		case s.so.faultEvery > 0 && s.c != nil && now >= nextFault && s.o.duration-now > s.o.recovery:
			if len(deck) == 0 {
				deck = append(deck, soakDeck...)
				s.rng.Shuffle(len(deck), func(i, j int) { deck[i], deck[j] = deck[j], deck[i] })
			}
			kind := deck[0]
			deck = deck[1:]
			s.fault(kind, members)
			nextFault = s.elapsed() + gap()
		default:
			sleep(ctx, 200*time.Millisecond)
		}
	}
}

// fault injects one fault, heals it, waits for the cluster to serve again
// and records how that went.
func (s *soak) fault(kind string, members *memberNemesis) {
	begin := s.mark()
	fault := soakFault{at: s.elapsed().Seconds(), from: begin.t, kind: kind}
	s.quiet.Store(0)
	s.dirty.Store(true)
	leader := findLeader(s.nodes(), time.Second)
	// A node that does not lead, or any node if none is known to lead.
	other := func() int {
		var others []int
		for _, node := range s.nodes() {
			if node.id != leader {
				others = append(others, node.id)
			}
		}
		return others[s.rng.Intn(len(others))]
	}
	away := time.Duration(1000+s.rng.Intn(7000)) * time.Millisecond
	var err error
	switch kind {
	case faultKill, faultKillLeader:
		fault.node = other()
		if kind == faultKillLeader && leader != 0 {
			fault.node = leader
		}
		fault.detail = fmt.Sprintf("killed, started again after %v", away)
		node := s.c.node(fault.node)
		if err = node.Kill(); err == nil {
			s.wait(away)
			err = node.Start()
		}
	case faultPause, faultPauseLeader:
		fault.node = other()
		if kind == faultPauseLeader && leader != 0 {
			fault.node = leader
		}
		away += 2 * time.Second
		fault.detail = fmt.Sprintf("stopped, continued after %v", away)
		node := s.c.node(fault.node)
		if err = node.Pause(); err == nil {
			s.wait(away)
			err = node.Resume()
		}
	case faultSnapshot:
		fault.node = other()
		fault.detail, fault.snapshot, err = s.keepAway(s.c.node(fault.node))
	case faultReplace:
		fault.node, fault.detail, err = s.replace(members, leader)
	}
	if err == nil {
		err = s.serving(s.o.recovery)
	}
	fault.took = s.since(begin)
	// The probe needs a moment to see the cluster serve.
	s.wait(300 * time.Millisecond)
	fault.to = time.Now()
	fault.unserved = s.gaps.longest(fault.from, fault.to)
	s.quiet.Store(time.Now().UnixNano())
	s.dirty.Store(true)
	if err != nil {
		fault.failed = true
		s.violation("%s of node %d (%s): %v", kind, fault.node, fault.detail, err)
	} else if fault.unserved > s.o.recovery {
		fault.failed = true
		s.finding("%s of node %d (%s): no write was answered for %v, longer than the %v allowed", kind, fault.node, fault.detail, fault.unserved.Round(time.Millisecond), s.o.recovery)
	}
	s.mu.Lock()
	s.faults = append(s.faults, fault)
	s.mu.Unlock()
	s.event("fault: %s of node %d (the leader was node %d): %s; serving again after %v, no write answered for %v",
		kind, fault.node, leader, fault.detail, fault.took.Round(time.Millisecond), fault.unserved.Round(time.Millisecond))
}

// wait lets the given time pass, in time the test program ran.
func (s *soak) wait(length time.Duration) {
	begin := s.mark()
	for s.since(begin) < length {
		time.Sleep(min(length-s.since(begin), 100*time.Millisecond))
	}
}

// keepAway kills a node and starts it again only when the node that leads
// has written two more snapshots in every shard and cut its logs behind
// them: a shard keeps the entries of one such step in memory, so after two
// the node cannot be brought up to date from the log. It reports whether
// the node then took a snapshot of another node in.
func (s *soak) keepAway(node *processNode) (string, bool, error) {
	if err := node.Kill(); err != nil {
		return "killed", false, err
	}
	begin := s.mark()
	// The count of every node at the time it was first seen to lead: the
	// counts begin anew when a node starts.
	base := map[int]int64{}
	cut := false
	for !cut && !s.expired(begin, s.so.snapshotWait) {
		s.wait(500 * time.Millisecond)
		for _, other := range s.nodes() {
			if other.id == node.id {
				continue
			}
			info, err := askInfo(other.addr, time.Second)
			if err != nil || !info.servesAll() {
				continue
			}
			count := info.counters["compactions"]
			if first, seen := base[other.id]; !seen || count < first {
				base[other.id] = count
			} else if count-first >= int64(2*len(info.shards)) {
				cut = true
			}
		}
	}
	away := s.since(begin).Round(time.Millisecond)
	if err := node.Start(); err != nil {
		return fmt.Sprintf("killed, started again after %v", away), false, err
	}
	// The node says how many snapshots of other nodes it has taken in.
	loaded := int64(0)
	wait := s.mark()
	for !s.expired(wait, s.o.recovery) {
		info, err := askInfo(node.addr, time.Second)
		if err == nil && info.saysReady && info.ready {
			loaded = info.counters["loads_done"]
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	switch {
	case !cut:
		return fmt.Sprintf("killed, started again after %v, in which the leader did not cut its logs twice; the node took %d snapshots in", away, loaded), loaded > 0, nil
	case loaded == 0:
		return fmt.Sprintf("killed, started again after %v, when the leader had cut its logs twice in every shard; the node came back without a snapshot", away), false, nil
	}
	return fmt.Sprintf("killed, started again after %v, when the leader had cut its logs twice in every shard; the node took %d snapshots of another node in", away, loaded), true, nil
}

// replace puts a node under a new number in the place of a voter, by the
// commands an operator uses: the new node is added as a learner and
// started, promoted once the leader has it caught up, and the old voter,
// one time in three the leader, is removed and must end by itself.
func (s *soak) replace(members *memberNemesis, leader int) (int, string, error) {
	old := 0
	voters := s.c.voters()
	if leader != 0 && s.rng.Intn(3) == 0 {
		old = leader
	} else {
		for _, i := range s.rng.Perm(len(voters)) {
			if voters[i] != leader {
				old = voters[i]
			}
		}
	}
	added, err := members.add()
	if err != nil {
		return old, added, err
	}
	id := members.learner()
	promoted, err := members.promote(id)
	detail := fmt.Sprintf("replaced by node %d: %s; %s", id, added, promoted)
	if err != nil {
		return old, detail, err
	}
	removed, err := members.remove(old, "replaced")
	detail += "; " + removed
	if err != nil {
		return old, detail, err
	}
	// A node that was removed ends by itself once it knows.
	node := s.c.node(old)
	begin := s.mark()
	for {
		if running, _ := node.running(); !running {
			// Its data is of no further use, and a run of hours replaces
			// many nodes.
			_ = os.RemoveAll(node.data)
			return old, detail + "; the node ended by itself", nil
		}
		if s.expired(begin, s.o.recovery) {
			// It does not serve clients, which the load would notice; it is
			// ended here so that it is not sampled for the rest of the run.
			_ = node.Kill()
			_ = os.RemoveAll(node.data)
			return old, detail + fmt.Sprintf("; the node did not end within %v and was killed", s.o.recovery), nil
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// faultLines says what the faults were and how the cluster took them, for
// the summary, and writes faults.tsv.
func (s *soak) faultLines() []string {
	s.mu.Lock()
	faults := append([]soakFault(nil), s.faults...)
	s.mu.Unlock()
	rows := []string{"t_s\tfault\tnode\tserving_again_ms\tno_write_answered_ms\tsnapshot\tfailed\tdetail"}
	type sum struct {
		count, snapshots  int
		unserved, longest time.Duration
	}
	kinds := map[string]*sum{}
	for _, f := range faults {
		rows = append(rows, fmt.Sprintf("%.1f\t%s\t%d\t%d\t%d\t%d\t%d\t%s", f.at, f.kind, f.node, f.took.Milliseconds(), f.unserved.Milliseconds(), bit(f.snapshot), bit(f.failed), f.detail))
		k := kinds[f.kind]
		if k == nil {
			k = &sum{}
			kinds[f.kind] = k
		}
		k.count++
		k.unserved += f.unserved
		k.longest = max(k.longest, f.unserved)
		if f.snapshot {
			k.snapshots++
		}
	}
	_ = os.WriteFile(filepath.Join(s.o.out, "faults.tsv"), []byte(strings.Join(rows, "\n")+"\n"), 0o644)
	lines := []string{fmt.Sprintf("%d faults:", len(faults))}
	for _, kind := range []string{faultKill, faultPause, faultKillLeader, faultPauseLeader, faultSnapshot, faultReplace} {
		k := kinds[kind]
		if k == nil {
			lines = append(lines, fmt.Sprintf("  %-12s none", kind))
			continue
		}
		line := fmt.Sprintf("  %-12s %d, no write answered for %v on average and %v at most", kind, k.count,
			(k.unserved / time.Duration(k.count)).Round(time.Millisecond), k.longest.Round(time.Millisecond))
		if kind == faultSnapshot {
			line += fmt.Sprintf("; the node came back by a snapshot in %d of them", k.snapshots)
			if k.snapshots == 0 {
				s.finding("no node that was kept away came back by a snapshot of another node, in %d tries: the load or --raft-snapshot-bytes do not make the leader cut its logs in the %v a node is kept away", k.count, s.so.snapshotWait)
			}
		}
		lines = append(lines, line)
	}
	// What the probe saw outside of every fault.
	s.gaps.mu.Lock()
	outside := time.Duration(0)
	for _, gap := range s.gaps.list {
		inFault := false
		for _, f := range faults {
			inFault = inFault || (gap.to.After(f.from) && gap.from.Before(f.to))
		}
		if !inFault {
			outside = max(outside, gap.length)
		}
	}
	s.gaps.mu.Unlock()
	lines = append(lines, fmt.Sprintf("  the longest time without an answered write outside of the faults: %v", outside.Round(time.Millisecond)))
	if outside > s.o.recovery {
		s.finding("no write was answered for %v with no fault under way, longer than the %v allowed after a fault", outside.Round(time.Millisecond), s.o.recovery)
	}
	return lines
}
