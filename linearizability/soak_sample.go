package main

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// soakLoad counts the commands of the writers, for the interval that is
// being measured and for the run.
type soakLoad struct {
	mu                          sync.Mutex
	begun                       soakMark
	ok, refused, open, full     int
	latencies                   []float64
	seen                        int
	answered, unanswered, ooms  atomic.Int64
	refusals                    atomic.Int64
	opened, closed              atomic.Int64
	slowest                     atomic.Int64
	latencyTotal, latencyCounts atomic.Int64
}

// The latencies of an interval that are kept; of more, an even sample.
const soakLatencies = 20000

func (l *soakLoad) count(outcome int, took time.Duration, full bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch outcome {
	case soakRefused:
		l.refused++
		l.refusals.Add(1)
		return
	case soakOpen:
		l.open++
		l.unanswered.Add(1)
		return
	}
	l.ok++
	l.answered.Add(1)
	if full {
		l.full++
		l.ooms.Add(1)
	}
	ms := float64(took.Microseconds()) / 1000
	l.seen++
	if len(l.latencies) < soakLatencies {
		l.latencies = append(l.latencies, ms)
	} else if i := int(uint64(l.seen) * 2654435761 >> 7 % uint64(l.seen)); i < soakLatencies {
		l.latencies[i] = ms
	}
}

// soakInterval is the load between two samples.
type soakInterval struct {
	at, seconds             float64
	ok, refused, open, full int
	perSecond               float64
	p50, p99, slowest       float64
	// A fault, a check or a stall of the test program touched it.
	disturbed bool
	// What the interval ran under: the load average of the machine, the
	// time a small write to the same disk took to last, without a server,
	// and the number of keys the writers were to have in use at its end.
	machine        float64
	sync50, sync99 float64
	keys           int
	// The time of day, in seconds since 1970, to find it in other records.
	clock int64
}

const soakIntervalHeader = "t_s\tseconds\tanswered\trefused\tno_reply\toom\tper_s\tp50_ms\tp99_ms\tmax_ms\tdisturbed\tload_1m\tsync_p50_ms\tsync_p99_ms\tkeys\tunix_s"

func (i soakInterval) row() string {
	return fmt.Sprintf("%.1f\t%.1f\t%d\t%d\t%d\t%d\t%.1f\t%.3f\t%.3f\t%.3f\t%d\t%.2f\t%.3f\t%.3f\t%d\t%d",
		i.at, i.seconds, i.ok, i.refused, i.open, i.full, i.perSecond, i.p50, i.p99, i.slowest, bit(i.disturbed),
		i.machine, i.sync50, i.sync99, i.keys, i.clock)
}

func bit(set bool) int {
	if set {
		return 1
	}
	return 0
}

// quantile returns the value below which the part `q` of the sorted values
// lies.
func quantile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[min(int(q*float64(len(sorted))), len(sorted)-1)]
}

func median(values []float64) float64 {
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	return quantile(sorted, 0.5)
}

// cut ends the interval and begins the next.
func (s *soak) cut() soakInterval {
	l := &s.load
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.begun.t.IsZero() {
		l.begun = s.started
	}
	seconds := s.since(l.begun).Seconds()
	interval := soakInterval{at: s.elapsed().Seconds(), seconds: seconds, ok: l.ok, refused: l.refused, open: l.open, full: l.full}
	if seconds > 0 {
		interval.perSecond = float64(l.ok) / seconds
	}
	sort.Float64s(l.latencies)
	interval.p50, interval.p99 = quantile(l.latencies, 0.5), quantile(l.latencies, 0.99)
	if len(l.latencies) > 0 {
		interval.slowest = l.latencies[len(l.latencies)-1]
	}
	l.begun = s.mark()
	l.ok, l.refused, l.open, l.full, l.seen, l.latencies = 0, 0, 0, 0, 0, l.latencies[:0]
	return interval
}

// soakSample is what one node takes up at one moment; -1 for what could
// not be read.
type soakSample struct {
	at                   float64
	node, pid            int
	rssKB, fds, threads  int64
	walBytes, walFiles   int64
	snapBytes, snapFiles int64
	usedMemory           int64
	// The part of the resident memory that is not a mapped file, the
	// connections of clients, whether the node serves as the leader, and
	// what it has counted since it started: snapshots written, sent to
	// other nodes and taken in.
	anonKB, clients, leads   int64
	compactions, sent, taken int64
}

const soakSampleHeader = "t_s\tnode\tpid\trss_kb\topen_files\tthreads\tlog_bytes\tlog_files\tsnapshot_bytes\tsnapshot_files\tused_memory\trss_anon_kb\tclients\tleads\tsnapshots_written\tsnapshots_sent\tsnapshots_taken_in"

func (m soakSample) row() string {
	return fmt.Sprintf("%.1f\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d",
		m.at, m.node, m.pid, m.rssKB, m.fds, m.threads, m.walBytes, m.walFiles, m.snapBytes, m.snapFiles, m.usedMemory,
		m.anonKB, m.clients, m.leads, m.compactions, m.sent, m.taken)
}

// inspect looks at the process and the files of a node: the memory it
// holds, its open files and threads from /proc, the files of its logs and
// snapshots from its data directory, and what the storage engine says it
// takes up.
func (s *soak) inspect(id int) (soakSample, bool) {
	if s.so.inspect != nil {
		return s.so.inspect(id)
	}
	node := s.c.node(id)
	if node == nil {
		return soakSample{}, false
	}
	m := soakSample{node: id, pid: node.pid(), rssKB: -1, fds: -1, threads: -1, usedMemory: -1,
		anonKB: -1, clients: -1, leads: -1, compactions: -1, sent: -1, taken: -1}
	if m.pid != 0 {
		proc := "/proc/" + strconv.Itoa(m.pid)
		if status, err := os.ReadFile(proc + "/status"); err == nil {
			for _, line := range strings.Split(string(status), "\n") {
				fields := strings.Fields(line)
				if len(fields) < 2 {
					continue
				}
				switch fields[0] {
				case "VmRSS:":
					m.rssKB, _ = strconv.ParseInt(fields[1], 10, 64)
				case "RssAnon:":
					m.anonKB, _ = strconv.ParseInt(fields[1], 10, 64)
				case "Threads:":
					m.threads, _ = strconv.ParseInt(fields[1], 10, 64)
				}
			}
		}
		if open, err := os.ReadDir(proc + "/fd"); err == nil {
			m.fds = int64(len(open))
		}
	}
	_ = filepath.WalkDir(node.data, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return nil
		}
		switch name := entry.Name(); {
		case strings.HasPrefix(name, "wal-"):
			m.walBytes += info.Size()
			m.walFiles++
		case strings.HasPrefix(name, "snap"):
			m.snapBytes += info.Size()
			m.snapFiles++
		}
		return nil
	})
	if c, err := dial(node.addr, 300*time.Millisecond); err == nil {
		if reply, err := c.do(300*time.Millisecond, "INFO", "memory"); err == nil {
			for _, line := range strings.Split(reply, "\n") {
				if value, found := strings.CutPrefix(strings.TrimSpace(line), "used_memory:"); found {
					m.usedMemory, _ = strconv.ParseInt(value, 10, 64)
				}
			}
		}
		if reply, err := c.do(300*time.Millisecond, "INFO", "clients"); err == nil {
			for _, line := range strings.Split(reply, "\n") {
				if value, found := strings.CutPrefix(strings.TrimSpace(line), "connected_clients:"); found {
					m.clients, _ = strconv.ParseInt(value, 10, 64)
				}
			}
		}
		c.close()
	}
	if info, err := askInfo(node.addr, 300*time.Millisecond); err == nil {
		m.leads = int64(bit(info.leads))
		m.compactions, m.sent, m.taken = info.counters["compactions"], info.counters["snapshots_sent"], info.counters["loads_done"]
	}
	return m, true
}

// sampling writes a sample of every node and of the load every so often,
// and reads what the servers have written to their logs.
func (s *soak) sampling(ctx context.Context) {
	for {
		begin := s.mark()
		for !s.expired(begin, s.so.sampleEvery) && ctx.Err() == nil {
			sleep(ctx, min(s.so.sampleEvery/10, time.Second))
		}
		if ctx.Err() != nil {
			return
		}
		if !s.comparing.Load() {
			s.sample()
		}
	}
}

// interval ends the interval of the load and notes what it ran under.
func (s *soak) interval() soakInterval {
	interval := s.cut()
	interval.machine = loadAverage()
	interval.sync50, interval.sync99 = s.disk.cut()
	interval.keys = s.target() * s.so.writers
	interval.clock = time.Now().Unix()
	interval.disturbed = s.dirty.Swap(false) || s.quiet.Load() == 0 || s.gate.held()
	return interval
}

func (s *soak) sample() {
	interval := s.interval()
	var samples []soakSample
	for _, node := range s.nodes() {
		if m, ok := s.inspect(node.id); ok {
			m.at = interval.at
			samples = append(samples, m)
		}
	}
	s.mu.Lock()
	s.intervals = append(s.intervals, interval)
	s.samples = append(s.samples, samples...)
	fmt.Fprintln(s.loadFile, interval.row())
	for _, m := range samples {
		fmt.Fprintln(s.sampleFile, m.row())
	}
	s.mu.Unlock()
	s.scanLogs(false)
}

// soakRule says how one figure of the samples is judged: it has grown if
// the middle of its last third lies above the middle of its first third by
// more than the part `rel` of that and `floor`, and the line through the
// samples rises by more than that over the time they cover.
type soakRule struct {
	name, unit string
	rel, floor float64
	scale      float64
	get        func(soakSample) int64
}

var soakRules = []soakRule{
	{"resident memory", "MiB", 0.25, 24, 1024, func(m soakSample) int64 { return m.rssKB }},
	{"memory of the storage engine", "MiB", 0.25, 16, 1 << 20, func(m soakSample) int64 { return m.usedMemory }},
	{"open files", "", 0.25, 16, 1, func(m soakSample) int64 { return m.fds }},
	{"threads", "", 0, 1, 1, func(m soakSample) int64 { return m.threads }},
	{"log files", "MiB", 0.5, 64, 1 << 20, func(m soakSample) int64 { return m.walBytes }},
	{"number of log files", "", 0.5, 4, 1, func(m soakSample) int64 { return m.walFiles }},
	{"snapshot files", "MiB", 0.5, 32, 1 << 20, func(m soakSample) int64 { return m.snapBytes }},
	{"number of snapshot files", "", 0.5, 4, 1, func(m soakSample) int64 { return m.snapFiles }},
}

// soakPoint is one value of a series at a time of the run, in seconds.
type soakPoint struct{ t, v float64 }

// soakTrend is the verdict on one series.
type soakTrend struct {
	// Too few samples after the warm-up to say anything.
	open        bool
	grew        bool
	first, last float64
	// What the line through the samples rises by over the time they cover,
	// and the highest sample.
	rise, highest float64
	samples       int
}

// The fewest samples after the warm-up that a verdict takes.
const soakFewest = 9

// judge gives the verdict on a series: whether it grew after the warm-up.
// A maximum alone would not tell a series that has levelled off from one
// that still climbs, so the verdict compares the first and the last third
// of the time after the warm-up, and asks the slope to agree. The slope is
// the median of the slopes between all pairs of samples, which a few
// outliers do not move.
func judge(points []soakPoint, warmup, rel, floor float64) soakTrend {
	var kept []soakPoint
	for _, p := range points {
		if p.t >= warmup && p.v >= 0 {
			kept = append(kept, p)
		}
	}
	trend := soakTrend{samples: len(kept)}
	if len(kept) < soakFewest {
		trend.open = true
		return trend
	}
	sort.Slice(kept, func(i, j int) bool { return kept[i].t < kept[j].t })
	from, to := kept[0].t, kept[len(kept)-1].t
	var first, last []float64
	for _, p := range kept {
		trend.highest = max(trend.highest, p.v)
		switch {
		case p.t < from+(to-from)/3:
			first = append(first, p.v)
		case p.t >= from+2*(to-from)/3:
			last = append(last, p.v)
		}
	}
	trend.first, trend.last = median(first), median(last)
	// Of a long series every so many samples are enough for the slope.
	step := max(len(kept)/600, 1)
	var slopes []float64
	for i := 0; i < len(kept); i += step {
		for j := i + step; j < len(kept); j += step {
			if kept[j].t > kept[i].t {
				slopes = append(slopes, (kept[j].v-kept[i].v)/(kept[j].t-kept[i].t))
			}
		}
	}
	trend.rise = median(slopes) * (to - from)
	limit := trend.first*rel + floor
	trend.grew = trend.last-trend.first > limit && trend.rise > limit
	return trend
}

// highestPerTime makes one series of the samples of all nodes: at every
// time the highest value of any node. A node that is started again begins
// low, and a node that is replaced is another process; the highest of the
// nodes at a time is what the cluster takes up at its worst.
func highestPerTime(samples []soakSample, get func(soakSample) int64) []soakPoint {
	highest := map[float64]float64{}
	for _, m := range samples {
		if v := float64(get(m)); v >= 0 {
			if old, seen := highest[m.at]; !seen || v > old {
				highest[m.at] = v
			}
		}
	}
	points := make([]soakPoint, 0, len(highest))
	for t, v := range highest {
		points = append(points, soakPoint{t, v})
	}
	sort.Slice(points, func(i, j int) bool { return points[i].t < points[j].t })
	return points
}

// judgeSamples gives the verdicts on what the nodes take up, as lines for
// the summary, and notes every figure that grew.
func (s *soak) judgeSamples() []string {
	s.mu.Lock()
	samples := append([]soakSample(nil), s.samples...)
	s.mu.Unlock()
	var lines []string
	for _, rule := range soakRules {
		points := highestPerTime(samples, rule.get)
		for i := range points {
			points[i].v /= rule.scale
		}
		trend := judge(points, s.so.warmup.Seconds(), rule.rel, rule.floor)
		unit := ""
		if rule.unit != "" {
			unit = " " + rule.unit
		}
		switch {
		case trend.open:
			lines = append(lines, fmt.Sprintf("%s: %d samples after the warm-up of %v, too few for a verdict", rule.name, trend.samples, s.so.warmup))
		case trend.grew:
			text := fmt.Sprintf("%s grew: %.1f%s in the first third after the warm-up, %.1f%s in the last, the line through the %d samples rises by %.1f%s, highest %.1f%s",
				rule.name, trend.first, unit, trend.last, unit, trend.samples, trend.rise, unit, trend.highest, unit)
			lines = append(lines, text)
			s.finding("%s", text)
		default:
			lines = append(lines, fmt.Sprintf("%s bounded: %.1f%s in the first third after the warm-up, %.1f%s in the last, the line through the %d samples rises by %.1f%s, highest %.1f%s",
				rule.name, trend.first, unit, trend.last, unit, trend.samples, trend.rise, unit, trend.highest, unit))
		}
	}
	return lines
}

// loadTrend is how throughput and latency went over time: of the intervals
// after the warm-up that no fault, check or stall touched.
func (s *soak) loadTrend() (speed, slow soakTrend, disturbed int) {
	s.mu.Lock()
	intervals := append([]soakInterval(nil), s.intervals...)
	s.mu.Unlock()
	var rate, p99 []soakPoint
	for _, i := range intervals {
		if i.disturbed {
			disturbed++
			continue
		}
		rate = append(rate, soakPoint{i.at, i.perSecond})
		p99 = append(p99, soakPoint{i.at, i.p99})
	}
	warmup := s.so.warmup.Seconds()
	return judge(rate, warmup, 0, 0), judge(p99, warmup, 1, 5), disturbed
}

// slowed reports whether the last third was slower than the first by a
// fifth.
func (t soakTrend) slowed() bool { return !t.open && t.last < 0.8*t.first }

// suspect reports whether the load became slower during the run: the last
// third did less than four fifths of the first, or its 99th percentile was
// more than twice that of the first and 5 ms.
func (s *soak) suspect() bool {
	speed, slow, _ := s.loadTrend()
	return speed.slowed() || slow.grew
}

// judgeLoad gives the verdict on throughput and latency. A load that became
// slower fails the run only if the cluster is slower than a new one on the
// same machine at the same time, or if that could not be found out.
func (s *soak) judgeLoad() []string {
	speed, slow, disturbed := s.loadTrend()
	lines := []string{
		fmt.Sprintf("throughput: %.0f commands per second in the first third after the warm-up, %.0f in the last (%d undisturbed intervals, %d disturbed)", speed.first, speed.last, speed.samples, disturbed),
		fmt.Sprintf("latency, 99th percentile: %.2f ms in the first third after the warm-up, %.2f ms in the last, highest of an interval %.2f ms", slow.first, slow.last, slow.highest),
	}
	if speed.open {
		lines = []string{fmt.Sprintf("throughput and latency: %d undisturbed intervals after the warm-up of %v (%d disturbed in all), too few for a verdict", speed.samples, s.so.warmup, disturbed)}
	}
	fell, rose := speed.slowed(), slow.grew
	if s.compared != nil {
		text, slower, fewer, open := s.compared.verdict()
		lines = append(lines, text)
		if !open {
			if slower {
				s.finding("the cluster became slow with time: %s", text)
			}
			if fewer {
				s.finding("the cluster does less than a new one: %s", text)
			}
			if !slower && !fewer {
				if fell || rose {
					lines = append(lines, "the load became slower during the run and a new cluster is no faster: it was the machine")
				}
			}
			return lines
		}
	}
	if fell {
		s.finding("throughput fell: %s", lines[0])
	}
	if rose {
		s.finding("latency rose: %s", lines[1])
	}
	return lines
}

const soakSteppedDown = `stepped down to follower since quorum is not active`

// What a server writes to its log when all is well, under the faults of
// the long run. Any other line makes the run fail.
var soakExpected = compileAll(
	`shardcoredb \d+\.\d+\.\d+ with \d+ threads listening on \S+`,
	`shardcoredb: --peer-listen: the node listens for the other nodes on .*`,
	`shardcoredb: node \d+ of cluster \d+, one of \d+ nodes, with its snapshots and logs in .*`,
	`shardcoredb: node \d+ joins cluster \d+ with an empty data directory in .*`,
	`shardcoredb: \d+ threads on \d+ available cores?: the threads share cores .*`,
	// The first start, which needs every node once, and a node that was
	// added and has caught up.
	`shardcoredb: cluster \d+ is not founded yet\. That needs all of its first nodes \([\d, ]+\) up at the same time, once; this node waits for \d+(, \d+)*\. No shard has a leader before that\. If one of them never comes, stop every node, empty the data directory of each and start them with another --peers`,
	`shardcoredb: cluster \d+ is founded, with the mark [0-9a-f]{16}`,
	`shardcoredb: shard \d+ has caught up with the leader of its group: it holds what that leader has committed, and votes from here on`,
	`shardcoredb: shard \d+: connected to node \d+`,
	`shardcoredb: shard \d+: the connection to node \d+ is gone \([A-Za-z]+(\(\d+\))?\)`,
	`shardcoredb: shard \d+: node \d+ is no longer a member of the shard's group: the connection to it is given up`,
	`shardcoredb: shard \d+: its log took \S+ to open: .*`,
	`shardcoredb: shard \d+: no snapshot, executed \d+ log entries`,
	`shardcoredb: shard \d+: loaded \d+ keys from the snapshot at log entry \d+(, executed \d+ log entries behind it)?`,
	`shardcoredb: shard \d+: loaded \d+ keys from a snapshot of another node that ends at log entry \d+`,
	`shardcoredb: shard \d+: this node was removed from the shard's group`,
	// A leader that did not hear from a majority in time, as on a machine
	// with too much to do; the summary says how often.
	`shardcoredb: replication: `+soakSteppedDown,
	// A node that is started right after it was killed.
	`shardcoredb: the port for clients, \S+, was still in use, as happens for a moment after a server that listened there has ended: the start waited \d+ ms and listened at try \d+`,
	`shardcoredb: the ports for the other nodes, from \S+ on, were still in use, as happens for a moment after a server that listened there has ended: the start waited \d+ ms and listened at try \d+`,
	// After the members have changed: a node that is started again with the
	// --peers of its first start, a node that joins as the fourth, and a
	// node that was removed and ends.
	`shardcoredb: --peers names \S+, and the members of the cluster are \S+ as the data directory last knew them \(\d+ changes? since the cluster began\)\. The members are taken from the data directory; the addresses of --peers are tried for nodes that it does not know`,
	`shardcoredb: --peers names \d+ nodes: a cluster of an even number of nodes stays available through the loss of \d+ nodes?, no more than a cluster of \d+ would`,
	`shardcoredb: event loop failed: node \d+ is no longer a member of cluster \d+: it was removed \(members: [\d, ]+\)\. The server stops; its data directory is of no further use`,
)

func compileAll(patterns ...string) []*regexp.Regexp {
	compiled := make([]*regexp.Regexp, len(patterns))
	for i, pattern := range patterns {
		compiled[i] = regexp.MustCompile("^(?:" + pattern + ")$")
	}
	return compiled
}

// expected reports whether a line of a server's log is one of the expected.
func expected(line string) bool {
	line = strings.TrimRight(line, "\r")
	if strings.TrimSpace(line) == "" {
		return true
	}
	for _, pattern := range soakExpected {
		if pattern.MatchString(line) {
			return true
		}
	}
	return false
}

// sortLines goes through lines of a server's log and returns the ones that
// are not expected, and how many were cut. A line is cut in two ways, and
// neither is a failure: the server writes its messages in pieces, so the
// line it writes to its standard output when it listens can land inside a
// message, whose end is then the next line; and a server that is killed
// leaves the beginning of a message, to which the next start adds its
// first line. With `keep` above 0 the last so many lines were not judged,
// because what follows them is not written yet.
func sortLines(lines []string, final bool) (unexpected []string, cut, keep int) {
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		if expected(line) {
			continue
		}
		// The beginning of one message and, from some point on, a whole
		// message.
		split := 0
		for at := 1; at < len(line) && split == 0; at++ {
			if strings.HasPrefix(line[at:], "shardcoredb") && expected(line[at:]) {
				split = at
			}
		}
		head := line[:split]
		switch {
		case split == 0:
			unexpected = append(unexpected, line)
		case i+1 == len(lines) && !final:
			return unexpected, cut, 1
		case i+1 < len(lines) && expected(head+lines[i+1]):
			// The end of the message is the next line.
			cut++
			i++
		case beginsExpected(head):
			cut++
		default:
			unexpected = append(unexpected, line)
		}
	}
	return unexpected, cut, 0
}

// beginsExpected reports whether the text can be the beginning of a
// message of a server that is well: of the server's name, or the name and
// plain words with nothing in them that says that something went wrong.
func beginsExpected(head string) bool {
	return soakHeads.MatchString(head) && !soakAlarm.MatchString(head)
}

var (
	soakHeads = regexp.MustCompile(`^s(h(a(r(d(c(o(r(e(d(b(:( [a-z0-9 :-]*)?)?)?)?)?)?)?)?)?)?)?)?$`)
	soakAlarm = regexp.MustCompile(`cannot|fail|error|refuse|lost|panic|unusable|corrupt`)
)

// soakLog is how far the log of one node has been read.
type soakLog struct {
	offset int64
	rest   string
}

// scanLogs reads what the servers have written to their logs since the
// last time, and notes every line that is not expected. With `final` a
// last line without its end is read as well.
func (s *soak) scanLogs(final bool) {
	if s.c == nil {
		return
	}
	for _, node := range s.c.all() {
		s.mu.Lock()
		log := s.logs[node.id]
		if log == nil {
			log = &soakLog{}
			s.logs[node.id] = log
		}
		s.mu.Unlock()
		file, err := os.Open(node.log.Name())
		if err != nil {
			continue
		}
		written, err := io.ReadAll(io.NewSectionReader(file, log.offset, 1<<40))
		file.Close()
		if err != nil {
			continue
		}
		log.offset += int64(len(written))
		text := log.rest + string(written)
		lines := strings.Split(text, "\n")
		log.rest = lines[len(lines)-1]
		lines = lines[:len(lines)-1]
		if final && log.rest != "" {
			lines = append(lines, log.rest)
			log.rest = ""
		}
		unexpected, cut, keep := sortLines(lines, final)
		for _, line := range lines[len(lines)-keep:] {
			log.rest = line + "\n" + log.rest
		}
		s.mu.Lock()
		s.loggedLines += len(lines) - keep
		for _, line := range lines[:len(lines)-keep] {
			s.steppedDown += strings.Count(line, soakSteppedDown)
		}
		s.cutLines += cut
		s.mu.Unlock()
		for _, line := range unexpected {
			s.finding("node %d wrote a line to its log that is not expected: %s", node.id, shortenLine(line))
		}
	}
}

func shortenLine(line string) string {
	if len(line) > 400 {
		return line[:400] + "..."
	}
	return line
}

// report prints the summary of the run, writes it to summary.txt and
// returns the exit status.
func (s *soak) report(interrupted bool) int {
	var lines []string
	add := func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	l := &s.load
	if steps := s.steps.Load(); steps > 0 {
		add("the wall clock jumped %d times; the windows of the linearizability test it touched are without a verdict", steps)
	}
	add("ran for %v (%v without the %d stalls of the test program, %v in all)", time.Since(s.started.t).Round(time.Second), s.elapsed().Round(time.Second), s.stalls.count, s.stalls.total().Round(time.Millisecond))
	add("%d commands answered (%d of them -OOM), %d refused by a node that does not serve, %d without a reply (%d of them had their connection closed by the server, as a write that is done in part has); %d writes of keys left open and read back later",
		l.answered.Load(), l.ooms.Load(), l.refusals.Load(), l.unanswered.Load(), l.closed.Load(), l.opened.Load())
	keys, present := 0, 0
	for _, w := range s.writers {
		keys += len(w.keys)
		for _, k := range w.keys {
			if k.cur.present {
				present++
			}
		}
	}
	add("%d keys used by %d writers, %d of them there at the end; %d checks with the load standing still", keys, len(s.writers), present, s.checks)
	add("%d windows of the linearizability test, %d of them without a verdict", s.windowsRun.Load(), s.windowsOpen.Load())
	lines = append(lines, s.faultLines()...)
	lines = append(lines, s.judgeLoad()...)
	lines = append(lines, s.judgeSamples()...)
	add("%d lines in the logs of the servers, all of them expected unless a failure below says otherwise; %d were cut by a kill or by another line", s.loggedLines, s.cutLines)
	if s.steppedDown > 0 {
		add("a leader gave up %d times because it did not hear from a majority in time", s.steppedDown)
	}
	if interrupted {
		add("the run was ended early by a signal")
	}
	failures := s.failed()
	status := exitOK
	if len(failures) > 0 {
		status = exitViolation
		add("FAIL: %d failures:", len(failures))
		for i, failure := range failures {
			if i == 40 {
				add("  ... and %d more, in events.log", len(failures)-i)
				break
			}
			add("  %s", failure)
		}
	} else {
		add("PASS: nothing acknowledged was lost, the nodes hold the same, nothing grew, and the logs have no unexpected line")
	}
	text := strings.Join(lines, "\n") + "\n"
	_ = os.WriteFile(filepath.Join(s.o.out, "summary.txt"), []byte(text), 0o644)
	if status == exitOK {
		fmt.Print(text)
	} else {
		fmt.Fprint(os.Stderr, text)
	}
	fmt.Println("files:", s.o.out)
	return status
}
