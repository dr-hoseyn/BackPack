package network

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/xtaci/smux"
)

func TestWSMuxWindowUpdatesCrossFullReceiveBudget(t *testing.T) {
	const capacity = 512 << 10
	cfg := WSMuxSessionConfig(2, MuxSettings{
		MaxFrameSize: 16 << 10, MaxReceiveBuffer: capacity, MaxStreamBuffer: capacity,
	}, true)
	cfg.KeepAliveDisabled = true
	server, client, _ := announcementPair(t, true, true)
	a, err := smux.Client(WSMuxStream(server), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	b, err := smux.Server(WSMuxStream(client), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	open := func() (*smux.Stream, *smux.Stream) {
		t.Helper()
		x, err := a.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		y, err := b.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		if err := x.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := y.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		return x, y
	}
	slowA, slowB := open()
	fastA, fastB := open()
	if _, err := slowB.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	var one [1]byte
	if _, err := io.ReadFull(slowA, one[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := slowB.Write(make([]byte, capacity)); err != nil {
		t.Fatal(err)
	}

	// A's receive budget is exhausted by the slow stream. Its unrelated
	// outgoing write still needs v2 credit updates from B beyond startup.
	want := bytes.Repeat([]byte{0x6a}, 384<<10)
	got := make([]byte, len(want))
	done := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(fastB, got)
		done <- err
	}()
	if n, err := fastA.Write(want); err != nil || n != len(want) {
		t.Fatalf("outgoing write with exhausted receive budget: %d bytes: %v", n, err)
	}
	if err := <-done; err != nil || !bytes.Equal(got, want) {
		t.Fatalf("outgoing payload: %v", err)
	}
}
