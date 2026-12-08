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

	"github.com/xtaci/smux"
)

type pauseCompletedMuxTail struct {
	net.Conn
	entered, closed func()
	release         <-chan struct{}
}

func (c pauseCompletedMuxTail) UnderlyingConn() net.Conn { return c.Conn }
func (c pauseCompletedMuxTail) Write(p []byte) (int, error) {
	c.entered()
	<-c.release
	return c.Conn.Write(p)
}
func (c pauseCompletedMuxTail) Close() error {
	defer c.closed()
	return c.Conn.Close()
}

func TestWSSMuxDrainsCompletedPeerTailWhenCarrierEnds(t *testing.T) {
	t.Run("deliver v1", func(t *testing.T) { testWSSMuxCompletedPeerTail(t, 1, true, false, false) })
	t.Run("deliver v2", func(t *testing.T) { testWSSMuxCompletedPeerTail(t, 2, true, false, false) })
	t.Run("owner stops", func(t *testing.T) { testWSSMuxCompletedPeerTail(t, 2, false, false, true) })
	t.Run("blocked destination", func(t *testing.T) { testWSSMuxCompletedPeerTail(t, 2, false, true, true) })
}

func TestWSSMuxDrainsMultipleCompletedReplyFrames(t *testing.T) {
	t.Run("v1", func(t *testing.T) { testWSSMuxCompletedPeerTail(t, 1, true, false, true) })
	t.Run("v2", func(t *testing.T) { testWSSMuxCompletedPeerTail(t, 2, true, false, true) })
}

func testWSSMuxCompletedPeerTail(t *testing.T, version int, deliver, stall, multiFrame bool) {
	t.Helper()
	left, right := net.Pipe()
	cfg := smux.DefaultConfig()
	cfg.Version, cfg.KeepAliveDisabled = version, true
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
		closed: sync.OnceFunc(func() { close(closed) }), release: resume,
	}
	owner, stopOwner := context.WithCancel(t.Context())
	defer stopOwner()
	ctx, cancel := context.WithCancel(owner)
	defer cancel()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		TCPConnectionHandler(ctx, false, local, destination, quietLogger(), nil, 0, false,
			RelayReadFrames{Budget: NewMuxRelayBufferBudget(version), MuxCarrierDone: carrier.CloseChan(), MuxOwnerDone: owner.Done()})
	}()
	if err := peer.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := remote.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("remote did not receive request EOF: %v", err)
	}
	want := []byte("complete reply remaining in the relay's local write")
	if _, err := remote.Write(want); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("relay never began delivering its final bytes")
	}
	if multiFrame {
		tail := bytes.Repeat([]byte("buffered reply"), 64)
		if _, err := remote.Write(tail); err != nil {
			t.Fatal(err)
		}
		want = append(want, tail...)
	}
	if err := remote.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-local.GetDieCh():
	case <-time.After(time.Second):
		t.Fatal("both stream directions did not reach FIN")
	}
	deadline := time.Now().Add(time.Second)
	for !local.CanDrainCompletedReads() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !local.CanDrainCompletedReads() {
		t.Fatal("both stream directions did not complete successfully")
	}
	if count := carrier.NumStreams(); multiFrame && count != 1 {
		t.Fatalf("the stalled relay must leave one stream with unread frames, got %d", count)
	}
	if err := carrier.Close(); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-closed:
		t.Fatal("retiring the carrier closed the local TCP socket before it could deliver the complete tail")
	case <-time.After(100 * time.Millisecond):
	}
	if !deliver {
		wait := time.Second
		if stall {
			wait += muxRelayCompletedDrain
		} else {
			stopOwner()
		}
		select {
		case <-closed:
		case <-time.After(wait):
			t.Fatal("canceled or stalled delivery kept the local socket open")
		}
	}
	release()
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if got, err := io.ReadAll(peer); deliver {
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("completed tail = %q, %v, want %q", got, err, want)
		}
	} else if len(got) != 0 || err == nil {
		t.Fatalf("canceled or stalled delivery = %q, %v, want a TCP error", got, err)
	}
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("completed relay did not finish")
	}
}
