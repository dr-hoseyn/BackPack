package handlers

import (
	"bytes"
	"io"
	"testing"
	"time"
)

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
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	got, err := io.ReadAll(peer)
	if !bytes.Equal(got, want) || err != nil {
		t.Fatalf("completed reply after carrier loss = %d/%d bytes, %v", len(got), len(want), err)
	}
}
