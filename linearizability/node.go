package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// Node is a server under test, as the nemeses see it.
type Node interface {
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
	bin  string
	args []string
	addr string
	log  *os.File
	// How long the server may take to answer after a start.
	ready time.Duration

	mu     sync.Mutex
	cmd    *exec.Cmd
	exited chan struct{}
}

// newProcessNode prepares a server on a free local port. The server's output
// goes to the file at logPath.
func newProcessNode(bin string, args []string, logPath string, ready time.Duration) (*processNode, error) {
	// Restarts need a port that is known in advance, so one is picked here
	// instead of by the server.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()

	log, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	return &processNode{
		bin:   bin,
		args:  append(append([]string(nil), args...), "--port", strconv.Itoa(port)),
		addr:  net.JoinHostPort("127.0.0.1", strconv.Itoa(port)),
		log:   log,
		ready: ready,
	}, nil
}

func (n *processNode) Addr() string { return n.addr }

func (n *processNode) Start() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd != nil {
		return errors.New("the server is already running")
	}
	cmd := exec.Command(n.bin, n.args...)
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
			return fmt.Errorf("the server exited during start (%v); see %s", cmd.ProcessState, n.log.Name())
		default:
		}
		if ping(n.addr, 200*time.Millisecond) == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w: no reply to PING within %v of the start", errNoProgress, n.ready)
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
		return fmt.Errorf("the server exited on its own (%v); see %s", n.cmd.ProcessState, n.log.Name())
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
