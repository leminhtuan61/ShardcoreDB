package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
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
