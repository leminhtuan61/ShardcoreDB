package main

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// soakDisk measures how long the disk under the data directories takes to
// make a small write last, with no server in between: a write of the cluster
// is answered after a majority has synced its log, so what the disk and the
// machine do to this probe they do to the latency of the cluster as well.
type soakDisk struct {
	mu    sync.Mutex
	syncs []float64
}

// How often the disk is tried.
const soakDiskEvery = 200 * time.Millisecond

func (s *soak) probeDisk(ctx context.Context) {
	path := filepath.Join(s.o.out, "disk-probe")
	file, err := os.Create(path)
	if err != nil {
		return
	}
	defer os.Remove(path)
	defer file.Close()
	block := make([]byte, 4096)
	for n := int64(0); ctx.Err() == nil; n++ {
		begin := s.mark()
		if _, err := file.WriteAt(block, n%256*int64(len(block))); err != nil {
			return
		}
		if err := file.Sync(); err != nil {
			return
		}
		took := s.since(begin)
		s.disk.mu.Lock()
		s.disk.syncs = append(s.disk.syncs, float64(took.Microseconds())/1000)
		s.disk.mu.Unlock()
		sleep(ctx, soakDiskEvery)
	}
}

// cut returns the median and the 99th percentile since the last time, in
// milliseconds; -1 without a try in between.
func (d *soakDisk) cut() (p50, p99 float64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.syncs) == 0 {
		return -1, -1
	}
	sort.Float64s(d.syncs)
	p50, p99 = quantile(d.syncs, 0.5), quantile(d.syncs, 0.99)
	d.syncs = d.syncs[:0]
	return p50, p99
}

// loadAverage is the load average of the machine over the last minute, or
// -1 where /proc does not say.
func loadAverage() float64 {
	text, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return -1
	}
	fields := strings.Fields(string(text))
	if len(fields) == 0 {
		return -1
	}
	load, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return -1
	}
	return load
}
