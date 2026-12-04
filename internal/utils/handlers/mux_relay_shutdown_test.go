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
