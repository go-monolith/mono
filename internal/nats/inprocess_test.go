package nats

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func newTestPipe(t *testing.T) (*lazyDeadlineConn, net.Conn) {
	t.Helper()
	near, far := net.Pipe()
	t.Cleanup(func() { _ = near.Close(); _ = far.Close() })
	return newLazyDeadlineConn(near), far
}

// startWrite writes data in the background and returns the outcome.
func startWrite(c net.Conn, data []byte) <-chan writeResult {
	out := make(chan writeResult, 1)
	go func() {
		n, err := c.Write(data)
		out <- writeResult{n, err}
	}()
	return out
}

type writeResult struct {
	n   int
	err error
}

func waitWrite(t *testing.T, res <-chan writeResult) writeResult {
	t.Helper()
	select {
	case r := <-res:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("Write did not return")
		return writeResult{}
	}
}

func TestLazyDeadlineConn_WriteFailsAtItsDeadline(t *testing.T) {
	c, _ := newTestPipe(t)
	start := time.Now()
	if err := c.SetWriteDeadline(start.Add(50 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	r := waitWrite(t, startWrite(c, []byte("x")))
	if r.n != 0 || !errors.Is(r.err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write = %d, %v; want 0, os.ErrDeadlineExceeded", r.n, r.err)
	}
	if waited := time.Since(start); waited < 50*time.Millisecond {
		t.Fatalf("Write failed after %v, before its deadline", waited)
	}
	// A deadline in the past fails at once.
	if err := c.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if r := waitWrite(t, startWrite(c, []byte("x"))); !errors.Is(r.err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write with a past deadline: %v", r.err)
	}
}

// The timer left running by an earlier deadline interrupts a later write in
// the middle: the write must go on and deliver every byte once, in order.
func TestLazyDeadlineConn_ResumesAfterAnOldDeadline(t *testing.T) {
	for name, next := range map[string]time.Time{
		"later deadline": time.Now().Add(time.Minute),
		"no deadline":    {},
	} {
		t.Run(name, func(t *testing.T) {
			c, far := newTestPipe(t)
			if err := c.SetWriteDeadline(time.Now().Add(60 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			if err := c.SetWriteDeadline(next); err != nil {
				t.Fatal(err)
			}
			data := []byte("0123456789")
			res := startWrite(c, data)
			got := make([]byte, len(data))
			if _, err := io.ReadFull(far, got[:4]); err != nil {
				t.Fatal(err)
			}
			time.Sleep(120 * time.Millisecond) // the old timer fires here
			if _, err := io.ReadFull(far, got[4:]); err != nil {
				t.Fatal(err)
			}
			if r := waitWrite(t, res); r.n != len(data) || r.err != nil {
				t.Fatalf("Write = %d, %v; want %d, nil", r.n, r.err, len(data))
			}
			if !bytes.Equal(got, data) {
				t.Fatalf("read %q, want %q", got, data)
			}
		})
	}
}

// After an old timer interrupted the write, the current deadline still ends it.
func TestLazyDeadlineConn_ExtendedDeadlineStillExpires(t *testing.T) {
	c, _ := newTestPipe(t)
	start := time.Now()
	_ = c.SetWriteDeadline(start.Add(20 * time.Millisecond))
	_ = c.SetWriteDeadline(start.Add(100 * time.Millisecond))
	r := waitWrite(t, startWrite(c, []byte("x")))
	if !errors.Is(r.err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write error = %v, want os.ErrDeadlineExceeded", r.err)
	}
	if waited := time.Since(start); waited < 100*time.Millisecond {
		t.Fatalf("Write failed after %v, before the extended deadline", waited)
	}
}

func TestLazyDeadlineConn_EarlierDeadlineEndsABlockedWrite(t *testing.T) {
	c, _ := newTestPipe(t)
	_ = c.SetDeadline(time.Now().Add(time.Minute))
	res := startWrite(c, []byte("x"))
	time.Sleep(20 * time.Millisecond)
	_ = c.SetDeadline(time.Now().Add(20 * time.Millisecond))
	if r := waitWrite(t, res); !errors.Is(r.err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write error = %v, want os.ErrDeadlineExceeded", r.err)
	}
	// SetDeadline covers reads too.
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Read error = %v, want os.ErrDeadlineExceeded", err)
	}
}

func TestLazyDeadlineConn_CloseEndsABlockedWrite(t *testing.T) {
	c, _ := newTestPipe(t)
	_ = c.SetWriteDeadline(time.Now().Add(time.Minute))
	res := startWrite(c, []byte("x"))
	time.Sleep(20 * time.Millisecond)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if r := waitWrite(t, res); !errors.Is(r.err, io.ErrClosedPipe) {
		t.Fatalf("Write error = %v, want io.ErrClosedPipe", r.err)
	}
}

// Setting and clearing the deadline around a write, as nats.go does for every
// flush, must not allocate: that is the reason for the type.
func TestLazyDeadlineConn_DeadlinePerWriteDoesNotAllocate(t *testing.T) {
	c, _ := newTestPipe(t)
	_ = c.SetWriteDeadline(time.Now().Add(time.Minute))
	if allocs := testing.AllocsPerRun(100, func() {
		_ = c.SetWriteDeadline(time.Now().Add(time.Minute))
		_ = c.SetWriteDeadline(time.Time{})
	}); allocs != 0 {
		t.Fatalf("%v allocations per deadline, want 0", allocs)
	}
}

// Real traffic across many expiries of the pipe's old timer: with a flusher
// timeout of 100ms every write is interrupted sooner or later, and messages
// larger than the server's read buffer are interrupted in the middle. No byte
// may be lost and the connection must stay up.
func TestInProcessConnection_SurvivesOldDeadlines(t *testing.T) {
	mgr, err := NewNATSManager(newMockLogger(), WithDontListen(), WithInProcessConn())
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Stop(context.Background()) })
	server := mgr.(*natsManager).server

	var failures atomic.Int32
	conn, err := nats.Connect("", nats.InProcessServer(inProcessProvider{server}),
		nats.FlusherTimeout(100*time.Millisecond),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				failures.Add(1)
				t.Errorf("disconnected: %v", err)
			}
		}),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			failures.Add(1)
			t.Errorf("connection error: %v", err)
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Subscribe("echo", func(m *nats.Msg) { _ = m.Respond(m.Data) }); err != nil {
		t.Fatal(err)
	}

	payload := make([]byte, 256*1024)
	calls := 0
	for end := time.Now().Add(1500 * time.Millisecond); time.Now().Before(end) && failures.Load() == 0; calls++ {
		for i := range payload {
			payload[i] = byte(i*7 + i>>8 + calls)
		}
		reply, err := conn.Request("echo", payload, 5*time.Second)
		if err != nil {
			t.Fatalf("request %d: %v", calls, err)
		}
		if !bytes.Equal(reply.Data, payload) {
			t.Fatalf("request %d: the reply differs from the payload", calls)
		}
	}
	if n := conn.Stats().Reconnects; n != 0 {
		t.Fatalf("%d reconnects", n)
	}
	t.Logf("%d calls", calls)
}
