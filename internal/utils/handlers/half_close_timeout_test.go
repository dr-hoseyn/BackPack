package handlers

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/sirupsen/logrus"
	"github.com/xtaci/smux"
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
	t.Cleanup(func() { d.Close(); a.c.Close() })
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

func newHalfCloseMuxPair(t *testing.T, recvWindow int, progress ...*network.MuxWriteProgress) (*smux.Session, *smux.Session, *smux.Stream, *smux.Stream) {
	t.Helper()
	left, right := net.Pipe()
	return newHalfCloseMuxPairOn(t, left, right, recvWindow, progress...)
}

func newHalfCloseMuxPairOn(t *testing.T, left, right net.Conn, recvWindow int, progress ...*network.MuxWriteProgress) (*smux.Session, *smux.Session, *smux.Stream, *smux.Stream) {
	t.Helper()
	cfg := smux.DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	cfg.MaxStreamBuffer = recvWindow
	client, err := smux.Client(left, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	server, err := network.NewWatchedWSMuxSession(right, nil, cfg, smux.Server, nil, progress...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	remote, local := openHalfCloseMuxStream(t, client, server)
	return client, server, remote, local
}

func openHalfCloseMuxStream(t *testing.T, client, server *smux.Session) (*smux.Stream, *smux.Stream) {
	t.Helper()
	remote, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	local, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(8 * time.Second)
	remote.SetDeadline(deadline)
	return remote, local
}

func startHalfCloseMuxRelay(t *testing.T, local *smux.Stream, frames RelayReadFrames) (net.Conn, <-chan struct{}) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	peer, tcp := dialPair(t, listener)
	peer.SetDeadline(time.Now().Add(8 * time.Second))
	finished := make(chan struct{})
	go func() {
		TCPConnectionHandler(t.Context(), false, metrics.CountedConn(local), tcp, quietHandlerLogger(), nil, 0, false, frames)
		close(finished)
	}()
	return peer, finished
}

func halfCloseMuxRequest(t *testing.T, remote *smux.Stream, peer net.Conn) {
	t.Helper()
	if err := remote.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("TCP peer missed directional EOF: %v", err)
	}
}

func TestHalfCloseTimeoutSurvivesWSSMuxBufferShrink(t *testing.T) {
	_, _, remote, local := newHalfCloseMuxPair(t, 64<<10)
	var budget MuxRelayBufferBudget
	const timeout = 2 * time.Second
	peer, finished := startHalfCloseMuxRelay(t, local, RelayReadFrames{
		To: 32752, Budget: &budget, HalfClose: timeout,
	})
	halfCloseMuxRequest(t, remote, peer)

	payload := bytes.Repeat([]byte{0x42}, 64<<10)
	if _, err := peer.Write(payload); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, len(payload))
	if _, err := io.ReadFull(remote, reply); err != nil || !bytes.Equal(reply, payload) {
		t.Fatalf("relayed reply did not match: %v", err)
	}
	// The production WSSMux relay installs a TCP read probe for the enlarged
	// buffer. Its one-second expiry must leave the relay's idle timer intact.
	for end := time.Now().Add(300 * time.Millisecond); budget.grown.Load() == 0 && time.Now().Before(end); {
		time.Sleep(time.Millisecond)
	}
	if budget.grown.Load() == 0 {
		t.Fatal("the test did not grow the relay buffer")
	}
	select {
	case <-finished:
		if budget.grown.Load() != 0 {
			t.Fatal("timeout did not release the session buffer budget")
		}
	case <-time.After(timeout + time.Second):
		t.Fatal("relay stayed open after the adaptive TCP read probe")
	}
}

func TestHalfCloseTimeoutAllowsProgressUnderMuxFlowControl(t *testing.T) {
	var progress network.MuxWriteProgress
	_, _, remote, local := newHalfCloseMuxPair(t, 1024, &progress)
	peer, _ := startHalfCloseMuxRelay(t, local, RelayReadFrames{
		HalfClose: 700 * time.Millisecond, MuxProgress: &progress,
	})
	primeHalfCloseMuxWindow(t, remote, peer)
	halfCloseMuxRequest(t, remote, peer)

	payload := bytes.Repeat([]byte{0x42}, 16<<10)
	if _, err := peer.Write(payload); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, len(payload))
	for off := 0; off < len(reply); off += 512 {
		if off > 0 {
			time.Sleep(150 * time.Millisecond)
		}
		if n, err := io.ReadFull(remote, reply[off:off+512]); err != nil {
			t.Fatalf("relay delivered %d of %d bytes: %v", off+n, len(reply), err)
		}
	}
	if !bytes.Equal(reply, payload) {
		t.Fatal("relayed reply did not match")
	}
}

func TestHalfCloseTimeoutClosesStalledMuxWrite(t *testing.T) {
	client, server, remote, local := newHalfCloseMuxPair(t, 4096)
	peer, finished := startHalfCloseMuxRelay(t, local, RelayReadFrames{HalfClose: 500 * time.Millisecond})
	primeHalfCloseMuxWindow(t, remote, peer)
	halfCloseMuxRequest(t, remote, peer)

	payload := bytes.Repeat([]byte{0x42}, 16<<10)
	if _, err := peer.Write(payload); err != nil {
		t.Fatal(err)
	}
	// Never drain more data on this stream: after one window the surviving
	// copy blocks writing to smux instead of waiting in the TCP read.
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("relay stayed open with a blocked smux write")
	}
	drained, err := io.ReadAll(remote)
	if err != nil || len(drained) != 4096 || !bytes.Equal(drained, payload[:4096]) {
		t.Fatalf("expected exactly one receive window before EOF, got %d bytes: %v", len(drained), err)
	}
	sibling, siblingPeer := openHalfCloseMuxStream(t, client, server)
	if _, err := siblingPeer.Write([]byte("ok")); err != nil {
		t.Fatalf("idle timeout broke the parent session: %v", err)
	}
	buf := make([]byte, 2)
	if _, err := io.ReadFull(sibling, buf); err != nil || string(buf) != "ok" {
		t.Fatalf("sibling stream did not get its reply: %q, %v", buf, err)
	}
}

type stalledMuxFIN struct {
	net.Conn
	firstFIN sync.Once
	started  chan struct{}
	release  chan struct{}
}

func (c *stalledMuxFIN) Write(p []byte) (int, error) {
	const finCommand = 1
	if len(p) >= 8 && p[1] == finCommand {
		c.firstFIN.Do(func() { close(c.started) })
		<-c.release
	}
	return c.Conn.Write(p)
}

func TestHalfCloseTimeoutStartsBeforeMuxFINCompletes(t *testing.T) {
	left, right := net.Pipe()
	wire := &stalledMuxFIN{Conn: right, started: make(chan struct{}), release: make(chan struct{})}
	client, server, remote, local := newHalfCloseMuxPairOn(t, left, wire, 4096)
	var once sync.Once
	release := func() { once.Do(func() { close(wire.release) }) }
	t.Cleanup(release)
	peer, finished := startHalfCloseMuxRelay(t, local, RelayReadFrames{HalfClose: 150 * time.Millisecond})
	if err := peer.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-wire.started:
	case <-time.After(2 * time.Second):
		t.Fatal("relay never tried to send the half-close FIN")
	}
	if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("local TCP connection stayed open behind the stalled FIN: %v", err)
	}

	release()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("relay did not finish after releasing the FIN")
	}
	sibling, siblingPeer := openHalfCloseMuxStream(t, client, server)
	defer remote.Close()
	defer sibling.Close()
	defer siblingPeer.Close()
	if _, err := siblingPeer.Write([]byte("ok")); err != nil {
		t.Fatalf("half-close timeout closed the parent session: %v", err)
	}
	buf := make([]byte, 2)
	if _, err := io.ReadFull(sibling, buf); err != nil || string(buf) != "ok" {
		t.Fatalf("sibling stream reply = %q, err = %v", buf, err)
	}
}

func primeHalfCloseMuxWindow(t *testing.T, remote *smux.Stream, peer net.Conn) {
	t.Helper()
	// The first read makes smux advertise the configured receive window.
	if _, err := peer.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(remote, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
}
