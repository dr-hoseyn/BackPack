package handlers

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

// dialPair returns the two ends of one loopback TCP connection. Both are
// *net.TCPConn, so the relay treats them as half-close capable.
func dialPair(t *testing.T, ln net.Listener) (dialed, accepted net.Conn) {
	t.Helper()
	type acc struct {
		c   net.Conn
		err error
	}
	ch := make(chan acc, 1)
	go func() {
		c, err := ln.Accept()
		ch <- acc{c, err}
	}()
	d, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	a := <-ch
	if a.err != nil {
		t.Fatalf("accept: %v", a.err)
	}
	return d, a.c
}

func quietHandlerLogger() *logrus.Logger {
	l := logrus.New()
	l.SetOutput(io.Discard)
	return l
}

// A half-closed relay whose surviving direction never makes progress must be
// torn down once HalfClose elapses, rather than held open indefinitely.
func TestHalfCloseTimeoutClosesStalledRelay(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	userPeer, from := dialPair(t, ln) // handler reads user traffic from `from`
	backPeer, to := dialPair(t, ln)   // handler delivers to the backend `to`

	returned := make(chan struct{})
	go func() {
		TCPConnectionHandler(context.Background(), false, from, to,
			quietHandlerLogger(), nil, 0, false,
			RelayReadFrames{HalfClose: 300 * time.Millisecond})
		close(returned)
	}()

	// The user finishes sending (half-close); the backend neither sends a reply
	// nor closes, so the backend->user direction stalls with no progress.
	if err := userPeer.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("half-close: %v", err)
	}

	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return: stalled half-closed relay was not torn down")
	}

	// Both ends are closed, so the backend peer now reads EOF.
	_ = backPeer.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := backPeer.Read(make([]byte, 1)); err == nil {
		t.Fatal("backend side was not closed after the timeout")
	}
	userPeer.Close()
	backPeer.Close()
}

// With a live reply flowing, the half-closed relay must not be cut: progress
// keeps pushing the deadline out well past HalfClose.
func TestHalfCloseTimeoutKeepsActiveRelayAlive(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	userPeer, from := dialPair(t, ln)
	backPeer, to := dialPair(t, ln)

	returned := make(chan struct{})
	go func() {
		TCPConnectionHandler(context.Background(), false, from, to,
			quietHandlerLogger(), nil, 0, false,
			RelayReadFrames{HalfClose: 150 * time.Millisecond})
		close(returned)
	}()

	// User half-closes immediately, then the backend streams a reply in bursts
	// spaced closer than HalfClose for well over one window. The relay must
	// stay up and deliver every byte to the user.
	if err := userPeer.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("half-close: %v", err)
	}
	got := make(chan int, 1)
	go func() {
		n := 0
		b := make([]byte, 64)
		_ = userPeer.SetReadDeadline(time.Now().Add(5 * time.Second))
		for {
			r, err := userPeer.Read(b)
			n += r
			if err != nil {
				got <- n
				return
			}
		}
	}()
	for i := 0; i < 8; i++ {
		if _, err := backPeer.Write([]byte("ping")); err != nil {
			t.Fatalf("backend write %d: %v", i, err)
		}
		time.Sleep(60 * time.Millisecond) // < HalfClose, so progress resets it
	}
	backPeer.Close() // now let it end

	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return after the backend closed")
	}
	if n := <-got; n != 32 {
		t.Fatalf("active relay lost data: delivered %d of 32 bytes", n)
	}
	userPeer.Close()
}
