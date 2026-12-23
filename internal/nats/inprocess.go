package nats

import (
	"errors"
	"net"
	"os"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

// inProcessProvider hands nats.go the in-process connections of an embedded
// server, each wrapped in a lazyDeadlineConn. nats.go asks it for a new
// connection on every (re)connect.
type inProcessProvider struct {
	server nats.InProcessConnProvider
}

// InProcessConn implements nats.InProcessConnProvider.
func (p inProcessProvider) InProcessConn() (net.Conn, error) {
	conn, err := p.server.InProcessConn()
	if err != nil {
		return nil, err
	}
	return newLazyDeadlineConn(conn), nil
}

// lazyDeadlineConn makes write deadlines cheap on the net.Pipe an in-process
// connection consists of.
//
// nats.go sets a write deadline before every flush and clears it afterwards.
// On a socket that is nearly free, but net.Pipe creates and stops a timer (and
// allocates its closure) each time, which was about 5% of the CPU time of an
// in-process request-reply call. This type only notes the deadline, and leaves
// the pipe's own timer running as long as it fires no later than the deadline
// asked for. When that older timer interrupts a write whose deadline has not
// passed, the pipe gets the current deadline and the write goes on with the
// bytes that are left. A write therefore still fails with
// os.ErrDeadlineExceeded at its deadline, and never before it.
type lazyDeadlineConn struct {
	net.Conn

	// writeMu keeps the bytes of one Write together when it is resumed, as
	// net.Pipe does within a single call.
	writeMu sync.Mutex

	mu       sync.Mutex
	deadline time.Time // the write deadline asked for; zero: none
	armed    time.Time // the write deadline set on the pipe; zero: none
}

func newLazyDeadlineConn(conn net.Conn) *lazyDeadlineConn {
	return &lazyDeadlineConn{Conn: conn}
}

// SetDeadline implements net.Conn.
func (c *lazyDeadlineConn) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

// SetWriteDeadline implements net.Conn. As the interface requires, it also
// applies to a Write that is already blocked.
func (c *lazyDeadlineConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deadline = t
	if t.IsZero() || (!c.armed.IsZero() && !c.armed.After(t)) {
		return nil // the pipe's timer, if any, fires early enough
	}
	return c.arm(t)
}

// Close implements net.Conn. It stops the pipe's timer first, which would keep
// the closed connection in memory until it fires.
func (c *lazyDeadlineConn) Close() error {
	c.mu.Lock()
	if err := c.arm(time.Time{}); err != nil {
		// The pipe is closed already, at this end or the other. A timer that
		// is still running then fires without effect.
		c.armed = time.Time{}
	}
	c.mu.Unlock()
	return c.Conn.Close()
}

// Write implements net.Conn.
func (c *lazyDeadlineConn) Write(b []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	written := 0
	for {
		n, err := c.Conn.Write(b[written:])
		written += n
		if err == nil || !errors.Is(err, os.ErrDeadlineExceeded) {
			return written, err
		}
		expired, armErr := c.rearm()
		if armErr != nil {
			return written, armErr
		}
		if expired {
			return written, err
		}
	}
}

// rearm is called when the pipe's timer interrupted a write. It reports
// whether the deadline asked for has passed; if not, it sets that deadline on
// the pipe, so that the write can go on.
func (c *lazyDeadlineConn) rearm() (expired bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.deadline.IsZero() && time.Until(c.deadline) <= 0 {
		return true, nil
	}
	return false, c.arm(c.deadline)
}

// arm sets the write deadline of the pipe. The caller holds c.mu.
func (c *lazyDeadlineConn) arm(t time.Time) error {
	if err := c.Conn.SetWriteDeadline(t); err != nil {
		return err
	}
	c.armed = t
	return nil
}
