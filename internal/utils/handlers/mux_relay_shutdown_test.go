package handlers

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/metrics"
	"github.com/xtaci/smux"
)

type relayFINWire struct {
	net.Conn
	hold    atomic.Bool
	started func()
	resume  <-chan struct{}
}

func (c *relayFINWire) Write(p []byte) (int, error) {
	if c.hold.Load() {
		c.started()
		<-c.resume
	}
	return c.Conn.Write(p)
}

type relayBrokenBackend struct {
	net.Conn
	wire *relayFINWire
}

func (c *relayBrokenBackend) Write([]byte) (int, error) {
	// Any smux v2 read-window update has already been sent. The next
	// frame from this side is the FIN triggered by the backend error.
	c.wire.hold.Store(true)
	return 0, io.ErrShortWrite
}

type relayResetDeadlineBackend struct {
	net.Conn
	source *smux.Stream
}

func (c relayResetDeadlineBackend) Write(p []byte) (int, error) {
	// Clear the read deadline before the relay starts its next read.
	_ = c.source.SetReadDeadline(time.Time{})
	return c.Conn.Write(p)
}

func TestWSSMuxRelayContinuesAfterWindowUpdateDeadline(t *testing.T) {
	left, right := net.Pipe()
	updateStarted, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	wire := &relayFINWire{Conn: right, started: sync.OnceFunc(func() { close(updateStarted) }), resume: resume}
	_, session, remote, stream := newHalfCloseMuxPairOn(t, left, wire, 64<<10)
	end, peer := muxTCPDestination(t)
	wire.hold.Store(true)

	deadline := time.Now().Add(2 * time.Second)
	_ = stream.SetReadDeadline(deadline)
	_ = peer.SetReadDeadline(deadline)
	done := make(chan struct{})
	go func() {
		defer close(done)
		transferDataFramed(metrics.CountedConn(stream), relayResetDeadlineBackend{Conn: end, source: stream},
			quietLogger(), nil, 0, false, 0, NewMuxRelayBufferBudget(2), nil)
	}()
	t.Cleanup(func() {
		release()
		session.Close()
		<-done
	})

	const first, next = "first", "next"
	if _, err := remote.Write([]byte(first)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-updateStarted:
	case <-time.After(time.Second):
		t.Fatal("carrier writer did not reach the window update")
	}
	// Let the read expire while its UPD is blocked in the carrier. TCP can
	// still accept the payload and clear the deadline on progress.
	_ = stream.SetReadDeadline(time.Now().Add(-time.Second))
	got := make([]byte, len(first))
	if _, err := io.ReadFull(peer, got); err != nil || string(got) != first {
		t.Fatalf("first TCP payload = %q, %v", got, err)
	}

	release()
	if _, err := remote.Write([]byte(next)); err != nil {
		t.Fatal(err)
	}
	got = make([]byte, len(next))
	if _, err := io.ReadFull(peer, got); err != nil || string(got) != next {
		t.Fatalf("next TCP payload = %q, %v", got, err)
	}
}

func TestWSMuxRelayClosesBackendWhileFINIsBlocked(t *testing.T) {
	a, b := net.Pipe()
	finStarted, resume := make(chan struct{}), make(chan struct{})
	releaseFIN := sync.OnceFunc(func() { close(resume) })
	wire := &relayFINWire{Conn: a, started: sync.OnceFunc(func() { close(finStarted) }), resume: resume}
	cfg := smux.DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	local, err := smux.Server(wire, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	remote, err := smux.Client(b, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	defer releaseFIN()

	out, err := remote.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	in, err := local.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	end, peer := muxTCPDestination(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		TCPConnectionHandler(ctx, false, metrics.CountedConn(in), &relayBrokenBackend{Conn: end, wire: wire},
			quietLogger(), nil, 0, false, RelayReadFrames{To: 32752, Budget: new(MuxRelayBufferBudget)})
	}()
	if err := out.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := out.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finStarted:
	case <-time.After(time.Second):
		t.Fatal("relay did not try to close the failed stream")
	}
	if err := peer.SetReadDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("backend stayed open while the relay was blocked sending FIN: %v", err)
	}
	releaseFIN()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("relay did not stop after FIN")
	}
	if local.IsClosed() {
		t.Fatal("one failed relay closed the shared data carrier")
	}
}

func TestWSSMuxRelayReleasesBufferAfterTCPWriteErrorBeforeFIN(t *testing.T) {
	left, right := net.Pipe()
	wire := &stalledMuxFIN{Conn: right, started: make(chan struct{}), release: make(chan struct{})}
	_, session, remote, stream := newHalfCloseMuxPairOn(t, left, wire, 64<<10)
	end, peer := muxTCPDestination(t)
	var budget MuxRelayBufferBudget

	// Run only the direction under test so the other copy cannot send a
	// concurrent close and take ownership of the blocked FIN.
	done := make(chan struct{})
	go func() {
		defer close(done)
		transferDataFramed(metrics.CountedConn(stream), end, quietLogger(), nil, 0, false, 0, &budget, nil)
	}()
	release := sync.OnceFunc(func() { close(wire.release) })
	t.Cleanup(func() {
		release()
		session.Close()
		<-done
	})

	deadline := time.Now().Add(2 * time.Second)
	if err := peer.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if _, err := remote.Write(make([]byte, quietMuxRelayBufferSize)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.CopyN(io.Discard, peer, quietMuxRelayBufferSize); err != nil {
		t.Fatal(err)
	}
	for budget.grown.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := budget.grown.Load(); got != smallRelayBufferSize {
		t.Fatalf("first write left %d bytes of buffer credit, want %d", got, smallRelayBufferSize)
	}

	if err := end.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := remote.Write([]byte("next")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-wire.started:
	case <-time.After(time.Second):
		t.Fatal("the failed write did not trigger a FIN")
	}
	if got := budget.grown.Load(); got != 0 {
		t.Fatalf("failed TCP write retained %d bytes of buffer credit behind FIN", got)
	}
	release()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("relay did not finish after releasing the FIN")
	}
}
