package handlers

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/metrics"
	"github.com/xtaci/smux"
)

type pauseCompletedMuxTail struct {
	net.Conn
	entered, onClose func()
	release, closed  <-chan struct{}
}

func (c pauseCompletedMuxTail) UnderlyingConn() net.Conn { return c.Conn }
func (c pauseCompletedMuxTail) Write(p []byte) (int, error) {
	c.entered()
	select {
	case <-c.release:
		return c.Conn.Write(p)
	case <-c.closed:
		return 0, net.ErrClosed
	}
}
func (c pauseCompletedMuxTail) Close() error {
	defer c.onClose()
	return c.Conn.Close()
}

type muxDrainTest struct {
	version     int
	requestFIN  bool
	queued      bool
	tcpFirst    bool
	sendRequest bool
	destination string
}

type muxDrainRequestWriter struct {
	*smux.Stream
	failed chan error
}

func (c muxDrainRequestWriter) UnderlyingConn() net.Conn { return c.Stream }
func (c muxDrainRequestWriter) Write(p []byte) (int, error) {
	n, err := c.Stream.Write(p)
	if err != nil {
		c.failed <- err
	}
	return n, err
}

func TestWSSMuxDrainsCompletedPeerTailWhenCarrierEnds(t *testing.T) {
	t.Run("deliver v1", func(t *testing.T) { testWSSMuxCompletedPeerTail(t, muxDrainTest{version: 1, requestFIN: true}) })
	t.Run("deliver v2", func(t *testing.T) { testWSSMuxCompletedPeerTail(t, muxDrainTest{version: 2, requestFIN: true}) })
	t.Run("owner stops", func(t *testing.T) {
		testWSSMuxCompletedPeerTail(t, muxDrainTest{version: 2, queued: true, destination: "owner stops"})
	})
	t.Run("blocked destination", func(t *testing.T) {
		testWSSMuxCompletedPeerTail(t, muxDrainTest{version: 2, queued: true, destination: "blocked"})
	})
	t.Run("destination closes", func(t *testing.T) {
		testWSSMuxCompletedPeerTail(t, muxDrainTest{version: 2, queued: true, destination: "closes"})
	})
}

func TestWSSMuxDrainsMultipleCompletedReplyFrames(t *testing.T) {
	t.Run("v1", func(t *testing.T) { testWSSMuxCompletedPeerTail(t, muxDrainTest{version: 1, queued: true}) })
	t.Run("v2", func(t *testing.T) {
		testWSSMuxCompletedPeerTail(t, muxDrainTest{version: 2, queued: true, tcpFirst: true, sendRequest: true})
	})
}

func testWSSMuxCompletedPeerTail(t *testing.T, tc muxDrainTest) {
	t.Helper()
	const stepTimeout = 3 * time.Second
	left, right := net.Pipe()
	cfg := smux.DefaultConfig()
	cfg.Version, cfg.KeepAliveDisabled, cfg.MaxFrameSize = tc.version, true, 128
	sender, err := smux.Client(left, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sender.Close() })
	carrier, err := smux.Server(right, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = carrier.Close() })
	remote, local := openHalfCloseMuxStream(t, sender, carrier)
	tcp, peer := muxTCPDestination(t)
	entered, closed, resume := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	destination := pauseCompletedMuxTail{
		Conn: tcp, entered: sync.OnceFunc(func() { close(entered) }),
		onClose: sync.OnceFunc(func() { close(closed) }), release: resume, closed: closed,
	}
	owner, stopOwner := context.WithCancel(t.Context())
	defer stopOwner()
	ctx, cancel := context.WithCancel(owner)
	defer cancel()
	budget := NewMuxRelayBufferBudget(tc.version)
	requestFailed := make(chan error, 1)
	var stream net.Conn = local
	if tc.sendRequest {
		stream = muxDrainRequestWriter{Stream: local, failed: requestFailed}
	}
	from, to := metrics.CountedConn(stream), net.Conn(destination)
	if tc.tcpFirst {
		from, to = to, from
	}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		TCPConnectionHandler(ctx, false, from, to, quietLogger(), nil, 0, false,
			RelayReadFrames{Budget: budget, MuxCarrierDone: carrier.CloseChan(), MuxOwnerDone: owner.Done()})
	}()
	if tc.requestFIN {
		if err := peer.(*net.TCPConn).CloseWrite(); err != nil {
			t.Fatal(err)
		}
		if _, err := remote.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
			t.Fatalf("remote did not receive request EOF: %v", err)
		}
	}
	want := []byte("complete reply remaining in the relay's local write")
	if _, err := remote.Write(want); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(stepTimeout):
		t.Fatal("relay never began delivering its final bytes")
	}
	if tc.queued {
		tail := bytes.Repeat([]byte("buffered reply"), 64)
		if _, err := remote.Write(tail); err != nil {
			t.Fatal(err)
		}
		want = append(want, tail...)
	}
	if err := remote.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	// Accept a later SYN to confirm recvLoop has processed the reply FIN.
	openHalfCloseMuxStream(t, sender, carrier)
	if count := carrier.NumStreams(); tc.queued && count != 2 {
		t.Fatalf("expected the reply stream with unread frames and the marker stream, got %d", count)
	}
	if err := carrier.Close(); err != nil {
		t.Fatal(err)
	}
	carrierLost := time.Now()
	cancel()
	if tc.sendRequest {
		if _, err := peer.Write([]byte("request bytes after carrier loss")); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-requestFailed:
			if !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("request write returned %v after carrier loss", err)
			}
		case <-time.After(stepTimeout):
			t.Fatal("carrier loss did not interrupt the request write")
		}
	}
	select {
	case <-closed:
		t.Fatal("retiring the carrier closed the local TCP socket before it could deliver the complete tail")
	case <-time.After(100 * time.Millisecond):
	}
	wait := stepTimeout
	switch tc.destination {
	case "blocked":
		wait += muxRelayCompletedDrain
	case "owner stops":
		stopOwner()
	case "closes":
		if err := peer.(*net.TCPConn).SetLinger(0); err != nil {
			t.Fatal(err)
		}
		if err := peer.Close(); err != nil {
			t.Fatal(err)
		}
		release()
	default:
		release()
	}
	select {
	case <-finished:
	case <-time.After(wait):
		t.Fatal("completed relay did not finish")
	}
	if elapsed := time.Since(carrierLost); tc.destination == "blocked" && elapsed < muxRelayCompletedDrain {
		t.Fatalf("blocked destination closed after %s, before the drain deadline", elapsed)
	}
	if got := budget.grown.Load(); got != 0 {
		t.Fatalf("closed relay still holding %d bytes of buffer budget", got)
	}
	if _, err := local.Read(make([]byte, 1)); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("closed relay left its mux stream readable: %v", err)
	}
	if tc.destination != "closes" {
		_ = peer.SetReadDeadline(time.Now().Add(stepTimeout))
		got, err := io.ReadAll(peer)
		if tc.destination == "" {
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("completed tail = %q, %v, want %q", got, err, want)
			}
		} else if len(got) != 0 || err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("canceled or stalled delivery = %q, %v, want a TCP error", got, err)
		}
	}
}
