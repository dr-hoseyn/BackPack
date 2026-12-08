package handlers

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestMuxRelayTCPRejectsCloseWriteAfterCarrierLoss(t *testing.T) {
	local, peer := muxTCPDestination(t)
	carrierDone := make(chan struct{})
	conn := wrapMuxRelayTCP(local, carrierDone)
	close(carrierDone)
	if err := halfCloser(conn).CloseWrite(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("CloseWrite after carrier loss = %v, want net.ErrClosed", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var buf [1]byte
	n, err := peer.Read(buf[:])
	var timeout net.Error
	if n != 0 || err == nil || errors.Is(err, io.EOF) || (errors.As(err, &timeout) && timeout.Timeout()) {
		t.Fatalf("read after carrier loss = (%d, %v), want a terminal TCP error", n, err)
	}
}

func TestMuxRelayTCPKeepsACompletedReplyAfterCarrierLoss(t *testing.T) {
	local, peer := muxTCPDestination(t)
	carrierDone := make(chan struct{})
	conn := wrapMuxRelayTCP(local, carrierDone)
	want := bytes.Repeat([]byte("complete reply"), 4096)
	_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err := conn.Write(want); err != nil {
		t.Fatal(err)
	}
	if err := halfCloser(conn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	close(carrierDone)
	if err := halfCloser(conn).CloseWrite(); err != nil {
		t.Fatalf("repeated CloseWrite after a completed reply = %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	got, err := io.ReadAll(peer)
	if !bytes.Equal(got, want) || err != nil {
		t.Fatalf("completed reply after carrier loss = %d/%d bytes, %v", len(got), len(want), err)
	}
}
