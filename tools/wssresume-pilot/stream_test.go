package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func pilotListener(t *testing.T) *net.TCPListener {
	t.Helper()
	l, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func pilotAccept(l *net.TCPListener, f func(*net.TCPConn)) {
	for {
		conn, err := l.AcceptTCP()
		if err != nil {
			return
		}
		go f(conn)
	}
}

func TestPendingOpenDoesNotBlockResume(t *testing.T) {
	activeID, openingID := [16]byte{1}, [16]byte{2}
	active := &stream{}
	dialStarted := make(chan struct{})
	releaseDial := make(chan struct{})
	dialErr := errors.New("backend unavailable")
	r := &relay{
		sessions: map[[16]byte]*stream{activeID: active},
		dialBackend: func() (*net.TCPConn, error) {
			close(dialStarted)
			<-releaseDial
			return nil, dialErr
		},
	}
	release := sync.OnceFunc(func() { close(releaseDial) })
	t.Cleanup(release)
	opened := make(chan error, 1)
	go func() {
		_, err := r.session(handshake{id: openingID, flags: openFlag})
		opened <- err
	}()
	select {
	case <-dialStarted:
	case <-time.After(time.Second):
		t.Fatal("backend dial did not start")
	}
	lookups := make(chan error, 1)
	go func() {
		resumed, err := r.session(handshake{id: activeID})
		if err != nil || resumed != active {
			lookups <- fmt.Errorf("resume returned %p, %v", resumed, err)
			return
		}
		_, err = r.session(handshake{id: openingID, flags: openFlag})
		if !errors.Is(err, errProtocol) {
			lookups <- fmt.Errorf("duplicate open returned %v", err)
			return
		}
		lookups <- nil
	}()
	select {
	case err := <-lookups:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("relay session lookup blocked on a backend dial")
	}
	release()
	if err := <-opened; !errors.Is(err, dialErr) {
		t.Fatalf("backend dial returned %v", err)
	}
	r.mu.Lock()
	_, reserved := r.sessions[openingID]
	r.mu.Unlock()
	if reserved {
		t.Fatal("failed dial retained its session slot")
	}
}

func TestExitAdmitsReplacementWhenSessionCapacityIsFull(t *testing.T) {
	backend, exit := pilotListener(t), pilotListener(t)
	key := []byte("a-test-only-hmac-key-at-least-32-bytes")
	id := [16]byte{1}
	sessions := make(map[[16]byte]*stream, maxStreams)
	for i := 1; i < maxStreams; i++ {
		sessions[[16]byte{2, byte(i >> 8), byte(i)}] = nil
	}
	var backendDials atomic.Int32
	r := &relay{key: key, sessions: sessions, dialBackend: func() (*net.TCPConn, error) {
		backendDials.Add(1)
		return connect(backend.Addr().(*net.TCPAddr), 500*time.Millisecond)
	}}
	go pilotAccept(backend, func(c *net.TCPConn) {
		defer c.Close()
		_, _ = io.Copy(c, c)
	})
	released := make(chan struct{}, 2)
	// One handshake slot makes a leaked slot observable while the first
	// carrier is still connected and the session table is at its limit.
	go servePilot(exit, 1, func(c *net.TCPConn, release func()) {
		r.accept(c, func() {
			release()
			released <- struct{}{}
		})
	})
	attach := func(flags byte, nonce byte) *net.TCPConn {
		t.Helper()
		c, err := connect(exit.Addr().(*net.TCPAddr), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		_ = c.SetDeadline(time.Now().Add(time.Second))
		req := handshake{id: id, flags: flags, nonce: [16]byte{nonce}}
		if err := req.write(c, key, 'Q'); err != nil {
			t.Fatal(err)
		}
		reply, err := readHandshake(c, key, 'R')
		if err != nil || reply.id != id || reply.nonce != req.nonce {
			t.Fatalf("attach returned %+v, %v", reply, err)
		}
		select {
		case <-released:
		case <-time.After(time.Second):
			t.Fatal("attached carrier retained the handshake slot")
		}
		return c
	}
	original := attach(openFlag, 1)
	_ = attach(0, 2)
	if got := backendDials.Load(); got != 1 {
		t.Fatalf("backend dial count = %d, want 1", got)
	}
	var b [1]byte
	_ = original.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := original.Read(b[:]); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("original carrier was not closed by its replacement: %v", err)
	}
}

func TestResumedStreamKeepsTheSameUserAndBackendSockets(t *testing.T) {
	backend := pilotListener(t)
	exit := pilotListener(t)
	proxy := pilotListener(t)
	entry := pilotListener(t)

	var backendOpens atomic.Int32
	go pilotAccept(backend, func(c *net.TCPConn) {
		defer c.Close()
		backendOpens.Add(1)
		_, _ = io.Copy(c, c)
	})
	key := []byte("a-test-only-hmac-key-at-least-32-bytes")
	relay := &relay{key: key, sessions: make(map[[16]byte]*stream),
		dialBackend: func() (*net.TCPConn, error) { return connect(backend.Addr().(*net.TCPAddr), 500*time.Millisecond) }}
	go servePilot(exit, maxStreams, relay.accept)
	var attached atomic.Int32
	carriers := make(chan *net.TCPConn, 3)
	go pilotAccept(proxy, func(c *net.TCPConn) {
		defer c.Close()
		exitConn, err := connect(exit.Addr().(*net.TCPAddr), time.Second)
		if err != nil {
			return
		}
		defer exitConn.Close()
		attached.Add(1)
		carriers <- c
		unwound := make(chan struct{})
		go func() {
			_, _ = io.Copy(exitConn, c)
			_ = exitConn.Close()
			close(unwound)
		}()
		_, _ = io.Copy(c, exitConn)
		_ = c.Close()
		<-unwound
	})
	go pilotAccept(entry, func(c *net.TCPConn) { edge(c, proxy.Addr().(*net.TCPAddr), key, false) })

	user, err := connect(entry.Addr().(*net.TCPAddr), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer user.Close()
	_ = user.SetDeadline(time.Now().Add(10 * time.Second))
	check := func(payload []byte) error {
		got := make([]byte, len(payload))
		send := make(chan error, 1)
		go func() {
			_, err := user.Write(payload)
			send <- err
		}()
		_, err := io.ReadFull(user, got)
		if err != nil {
			return err
		}
		if err := <-send; err != nil {
			return err
		}
		if !bytes.Equal(got, payload) {
			return fmt.Errorf("payload differed after transferring %d bytes", len(payload))
		}
		return nil
	}
	if err := check([]byte("open and verify the original carrier")); err != nil {
		t.Fatal(err)
	}
	after := bytes.Repeat([]byte("continuing the same byte stream"), 80000)
	for outage := range 2 {
		var carrier *net.TCPConn
		select {
		case carrier = <-carriers:
		case <-time.After(2 * time.Second):
			t.Fatalf("missing carrier for outage %d", outage+1)
		}
		cut := make(chan struct{})
		timer := time.AfterFunc(5*time.Millisecond, func() {
			_ = carrier.Close()
			close(cut)
		})
		if err := check(after); err != nil {
			timer.Stop()
			t.Fatal(err)
		}
		// On fast loopback the echo can finish before the scheduled cut.
		<-cut
	}
	select {
	case <-carriers:
	case <-time.After(2 * time.Second):
		t.Fatal("missing replacement carrier after the second outage")
	}
	if err := check([]byte("verify the second replacement carrier")); err != nil {
		t.Fatal(err)
	}
	if err := user.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if n, err := user.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("expected propagated direction close, got %d bytes / %v", n, err)
	}
	if n := backendOpens.Load(); n != 1 {
		t.Fatalf("backend was opened %d times", n)
	}
	if n := attached.Load(); n != 3 {
		t.Fatalf("expected original and two replacement carriers, observed %d", n)
	}
}

func TestResumeExpiredCarrierReleasesBackend(t *testing.T) {
	backend := pilotListener(t)
	exit := pilotListener(t)
	key := []byte("a-test-only-hmac-key-at-least-32-bytes")
	r := &relay{key: key, sessions: make(map[[16]byte]*stream),
		dialBackend: func() (*net.TCPConn, error) { return connect(backend.Addr().(*net.TCPAddr), 500*time.Millisecond) }}
	go servePilot(exit, maxStreams, r.accept)

	carrier, err := connect(exit.Addr().(*net.TCPAddr), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer carrier.Close()
	_ = carrier.SetDeadline(time.Now().Add(3 * time.Second))
	req := handshake{id: [16]byte{1}, nonce: [16]byte{2}, flags: openFlag}
	if err := req.write(carrier, key, 'Q'); err != nil {
		t.Fatal(err)
	}
	if _, err := readHandshake(carrier, key, 'R'); err != nil {
		t.Fatal(err)
	}

	_ = backend.SetDeadline(time.Now().Add(time.Second))
	app, err := backend.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()

	disconnected := time.Now()
	_ = carrier.Close()
	_ = app.SetReadDeadline(disconnected.Add(resumeTimeout + 2*time.Second))
	if n, err := app.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("backend was not released on resume expiry: %d bytes / %v", n, err)
	}
	if time.Since(disconnected) < resumeTimeout-time.Second {
		t.Fatal("backend closed before the resume window")
	}
	late, err := connect(exit.Addr().(*net.TCPAddr), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer late.Close()
	_ = late.SetDeadline(time.Now().Add(time.Second))
	req.nonce[0]++
	req.flags = 0
	if err := req.write(late, key, 'Q'); err != nil {
		t.Fatal(err)
	}
	if _, err := readHandshake(late, key, 'R'); err != io.EOF {
		t.Fatalf("expired session accepted a resume or kept the carrier open: %v", err)
	}
}
