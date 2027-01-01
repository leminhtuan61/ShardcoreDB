package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Node is a server under test, as the nemeses see it.
type Node interface {
	// ID is the node's number in its cluster, from 1.
	ID() int
	// Addr is the address clients connect to. It stays the same across
	// restarts.
	Addr() string
	// Start starts the server and returns once it answers PING.
	Start() error
	// Kill ends the server at once (SIGKILL), with no chance to clean up.
	Kill() error
	// Pause stops the server from running (SIGSTOP) until Resume (SIGCONT).
	// It returns when the signal is sent: the server can go on for a
	// moment and answer.
	Pause() error
	Resume() error
	// SetClock moves the node's wall clock to the given distance from the
	// real one, now and across restarts. It needs a server that takes its
	// clock's offset from the file named by clockOffsetEnv; any other
	// server ignores it.
	SetClock(offset time.Duration) error
	// DataDir is the node's data directory, or "" if it has none.
	DataDir() string
	// Run starts the server once, as a node that has started before, on
	// whatever its data directory holds now, and waits up to `wait` for it
	// to end by itself. `ended` says whether it did, and `said` how, with
	// the last line it wrote to its log. A server that
	// has not ended runs on as after Start.
	Run(wait time.Duration) (ended bool, said string, err error)
}

// The environment variable through which a node is told the file that holds
// the offset of its wall clock, in milliseconds. The server reads it only
// when it is built with its `replication` feature; it is there for tests.
const clockOffsetEnv = "SHARDCOREDB_TEST_CLOCK_OFFSET_FILE"

// errNoProgress means that the server did not answer within the bound after
// it was started or after a fault was healed.
var errNoProgress = errors.New("the server did not answer in time")

// errNodeGone means that a server ended that the test had not ended.
var errNodeGone = errors.New("a server exited on its own")

// processNode runs the server as a child process on this machine.
type processNode struct {
	id   int
	bin  string
	args []string
	addr string
	log  *os.File
	// The file with the offset of the node's clock; see SetClock.
	clock string
	// How long the server may take to answer after a start.
	ready time.Duration
	// The data directory of a node of a cluster.
	data string
	// What the server is told at its first start, on its empty data
	// directory: `new` for a node the cluster begins with, `join` for one
	// that is added to a cluster that runs.
	first string
	// The address at which the other nodes reach this one, which is a port
	// of the Network, and the one it listens on for them; "" for a single
	// server.
	peerAddr, listen string

	mu  sync.Mutex
	cmd *exec.Cmd
	// Whether the server has been started and has answered before.
	started bool
	exited  chan struct{}
	// The node is being removed from the cluster, or has been: a server
	// that ends by itself from now on does what it should.
	leaving bool
}

// newProcessNode prepares a server that is started with the given arguments
// and then answers clients at addr. The server's output goes to the file at
// logPath.
func newProcessNode(id int, bin string, args []string, addr, logPath string, ready time.Duration) (*processNode, error) {
	log, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	node := &processNode{id: id, bin: bin, args: args, addr: addr, log: log, ready: ready, first: "new"}
	if node.clock, err = filepath.Abs(logPath + ".clock-offset"); err != nil {
		return nil, err
	}
	return node, node.SetClock(0)
}

func (n *processNode) SetClock(offset time.Duration) error {
	// Renamed into place, so that the server never reads half a number.
	next := n.clock + ".next"
	if err := os.WriteFile(next, []byte(strconv.FormatInt(offset.Milliseconds(), 10)+"\n"), 0o644); err != nil {
		return err
	}
	return os.Rename(next, n.clock)
}

func (n *processNode) ID() int { return n.id }

func (n *processNode) Addr() string { return n.addr }

func (n *processNode) DataDir() string { return n.data }

func (n *processNode) Start() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd != nil {
		return errors.New("the server is already running")
	}
	// The ports of a server that was killed can stay taken for a moment,
	// and a server that finds one of them taken exits, possibly after it
	// has answered a first PING. So a server that exits at once is started
	// again a few times before that counts as a failure.
	deadline := runNow().Add(n.ready)
	for attempt := 1; ; attempt++ {
		err := n.startOnce(deadline)
		if err == nil || errors.Is(err, errNoProgress) || attempt == 5 {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// launch starts the server's process. A server takes an empty data directory
// only when it is told that this is the first start of a new cluster, which
// `state` says: `new` or `existing`.
func (n *processNode) launch(state string) (*exec.Cmd, chan struct{}, error) {
	args := make([]string, len(n.args))
	for i, arg := range n.args {
		args[i] = strings.ReplaceAll(arg, "{state}", state)
	}
	cmd := exec.Command(n.bin, args...)
	cmd.Stdout = n.log
	cmd.Stderr = n.log
	cmd.Env = append(os.Environ(), clockOffsetEnv+"="+n.clock)
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	return cmd, exited, nil
}

// startOnce starts the server and returns once it has answered PING and is
// still running a moment later.
func (n *processNode) startOnce(deadline time.Time) error {
	state := n.first
	if n.started {
		state = "existing"
	}
	cmd, exited, err := n.launch(state)
	if err != nil {
		return err
	}
	gone := func() error {
		return fmt.Errorf("node %d exited during start (%v); see %s", n.id, cmd.ProcessState, n.log.Name())
	}
	for {
		select {
		case <-exited:
			return gone()
		default:
		}
		if ping(n.addr, 200*time.Millisecond) == nil {
			select {
			case <-exited:
				return gone()
			case <-time.After(100 * time.Millisecond):
			}
			n.cmd, n.exited = cmd, exited
			n.started = true
			return nil
		}
		if overdue(deadline) {
			_ = cmd.Process.Kill()
			<-exited
			return fmt.Errorf("%w: node %d gave no reply to PING within %v of its start", errNoProgress, n.id, n.ready)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (n *processNode) Run(wait time.Duration) (bool, string, error) {
	return n.runAs("existing", wait)
}

// runAs is Run with what the server is told about the state of the cluster.
func (n *processNode) runAs(state string, wait time.Duration) (bool, string, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd != nil {
		return false, "", errors.New("the server is already running")
	}
	// The ports of a server that was killed can stay taken for a moment; a
	// server that ends because of that is started again.
	for attempt := 1; ; attempt++ {
		from, err := n.log.Seek(0, io.SeekCurrent)
		if err != nil {
			return false, "", err
		}
		cmd, exited, err := n.launch(state)
		if err != nil {
			return false, "", err
		}
		select {
		case <-exited:
		case <-time.After(wait):
			n.cmd, n.exited = cmd, exited
			return false, "", nil
		}
		written := make([]byte, 256*1024)
		count, _ := n.log.ReadAt(written, from)
		text := strings.TrimSpace(string(written[:count]))
		if strings.Contains(text, "ddress already in use") && attempt < 5 {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		// The reason is the last thing a server writes before it ends.
		line := text[strings.LastIndexByte(text, '\n')+1:]
		if len(line) > 320 {
			line = line[:320] + "..."
		}
		return true, fmt.Sprintf("%v: %s", cmd.ProcessState, line), nil
	}
}

func (n *processNode) Kill() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil {
		return nil
	}
	select {
	case <-n.exited:
		// Nothing of this test ended it: the server gave up or crashed,
		// unless it was removed from the cluster, which ends it.
		state := n.cmd.ProcessState
		n.cmd = nil
		if n.leaving {
			return nil
		}
		return fmt.Errorf("%w: node %d (%v); see %s", errNodeGone, n.id, state, n.log.Name())
	default:
	}
	// SIGKILL also ends a process that is stopped.
	err := n.cmd.Process.Kill()
	<-n.exited
	n.cmd = nil
	return err
}

func (n *processNode) signal(sig syscall.Signal) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil {
		return errors.New("the server is not running")
	}
	select {
	case <-n.exited:
		return fmt.Errorf("%w: node %d (%v); see %s", errNodeGone, n.id, n.cmd.ProcessState, n.log.Name())
	default:
	}
	return n.cmd.Process.Signal(sig)
}

func (n *processNode) Pause() error  { return n.signal(syscall.SIGSTOP) }
func (n *processNode) Resume() error { return n.signal(syscall.SIGCONT) }

// gone reports whether the server has ended without the test ending it, and
// how.
func (n *processNode) gone() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil || n.leaving {
		return nil
	}
	select {
	case <-n.exited:
		return fmt.Errorf("%w: node %d (%v); see %s", errNodeGone, n.id, n.cmd.ProcessState, n.log.Name())
	default:
		return nil
	}
}

// leave says that the node is being removed from the cluster.
func (n *processNode) leave() {
	n.mu.Lock()
	n.leaving = true
	n.mu.Unlock()
}

// running reports whether the server's process is there, and stopped
// whether it was there and has ended without the test ending it.
func (n *processNode) running() (running, stopped bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil {
		return false, false
	}
	select {
	case <-n.exited:
		return false, true
	default:
		return true, false
	}
}

// pid is the number of the server's process, or 0 if it is not running.
func (n *processNode) pid() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil || n.cmd.Process == nil {
		return 0
	}
	return n.cmd.Process.Pid
}

// lastLine is the last line the server wrote to its log.
func (n *processNode) lastLine() string {
	written, err := os.ReadFile(n.log.Name())
	if err != nil {
		return ""
	}
	if len(written) > 64*1024 {
		written = written[len(written)-64*1024:]
	}
	text := strings.TrimSpace(string(written))
	line := text[strings.LastIndexByte(text, '\n')+1:]
	if len(line) > 320 {
		line = line[:320] + "..."
	}
	return line
}

// Close ends the server and closes its log.
func (n *processNode) Close() {
	_ = n.Kill()
	_ = n.log.Close()
}
