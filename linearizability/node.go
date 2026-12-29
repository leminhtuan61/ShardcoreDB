package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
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
	Pause() error
	Resume() error
}

// errNoProgress means that the server did not answer within the bound after
// it was started or after a fault was healed.
var errNoProgress = errors.New("the server did not answer in time")

// processNode runs the server as a child process on this machine.
type processNode struct {
	id   int
	bin  string
	args []string
	addr string
	log  *os.File
	// How long the server may take to answer after a start.
	ready time.Duration

	mu  sync.Mutex
	cmd *exec.Cmd
	// Whether the server has been started and has answered before.
	started bool
	exited  chan struct{}
}

// newProcessNode prepares a server that is started with the given arguments
// and then answers clients at addr. The server's output goes to the file at
// logPath.
func newProcessNode(id int, bin string, args []string, addr, logPath string, ready time.Duration) (*processNode, error) {
	log, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	return &processNode{id: id, bin: bin, args: args, addr: addr, log: log, ready: ready}, nil
}

func (n *processNode) ID() int { return n.id }

func (n *processNode) Addr() string { return n.addr }

func (n *processNode) Start() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd != nil {
		return errors.New("the server is already running")
	}
	// A server takes an empty data directory only when it is told that
	// this is the first start of a new cluster.
	state := "new"
	if n.started {
		state = "existing"
	}
	args := make([]string, len(n.args))
	for i, arg := range n.args {
		args[i] = strings.ReplaceAll(arg, "{state}", state)
	}
	cmd := exec.Command(n.bin, args...)
	cmd.Stdout = n.log
	cmd.Stderr = n.log
	if err := cmd.Start(); err != nil {
		return err
	}
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	n.cmd, n.exited = cmd, exited

	deadline := time.Now().Add(n.ready)
	for {
		select {
		case <-exited:
			n.cmd = nil
			return fmt.Errorf("node %d exited during start (%v); see %s", n.id, cmd.ProcessState, n.log.Name())
		default:
		}
		if ping(n.addr, 200*time.Millisecond) == nil {
			n.started = true
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w: node %d gave no reply to PING within %v of its start", errNoProgress, n.id, n.ready)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (n *processNode) Kill() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil {
		return nil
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
		return fmt.Errorf("node %d exited on its own (%v); see %s", n.id, n.cmd.ProcessState, n.log.Name())
	default:
	}
	return n.cmd.Process.Signal(sig)
}

func (n *processNode) Pause() error  { return n.signal(syscall.SIGSTOP) }
func (n *processNode) Resume() error { return n.signal(syscall.SIGCONT) }

// Close ends the server and closes its log.
func (n *processNode) Close() {
	_ = n.Kill()
	_ = n.log.Close()
}
