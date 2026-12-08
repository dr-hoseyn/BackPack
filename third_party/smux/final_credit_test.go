package smux

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

func TestPeerFINDeliversFinalBytesWhileWindowUpdateIsBlocked(t *testing.T) {
	for _, reader := range []struct {
		name string
		read func(*Stream, []byte) (int, error)
	}{
		{"Read", (*Stream).Read},
		{"ReadCoalesced", (*Stream).ReadCoalesced},
		{"WriteTo", func(s *Stream, p []byte) (int, error) {
			var dst bytes.Buffer
			_, err := s.WriteTo(&dst)
			return copy(p, dst.Bytes()), err
		}},
	} {
		for _, order := range []string{"before read", "during update"} {
			t.Run(reader.name+"/"+order, func(t *testing.T) {
				testFinalBytesWhileWindowUpdateIsBlocked(t, reader.read, order == "before read")
			})
		}
	}
}

func testFinalBytesWhileWindowUpdateIsBlocked(t *testing.T, read func(*Stream, []byte) (int, error), finBeforeRead bool) {
	t.Helper()
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	wire := &pauseFirstDataWrite{Conn: right, first: make(chan struct{}), resume: make(chan struct{})}
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	sending, err := Client(left, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer sending.Close()
	receiving, err := Server(wire, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer receiving.Close()
	defer close(wire.resume)

	out, err := sending.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	in, err := receiving.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := receiving.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sending.AcceptStream(); err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = sibling.Write([]byte{0x54}) }()
	select {
	case <-wire.first:
	case <-time.After(time.Second):
		t.Fatal("sibling did not stall the receiver's carrier writer")
	}

	want := []byte{0x61, 0x92, 0xfa}
	if _, err := out.Write(want); err != nil {
		t.Fatal(err)
	}
	finishSending := func() {
		t.Helper()
		if err := out.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-in.chFinEvent:
		case <-time.After(time.Second):
			t.Fatal("receiver did not process peer FIN while its writer was stalled")
		}
	}
	if finBeforeRead {
		finishSending()
	}

	got := make([]byte, len(want))
	result := make(chan writeResult, 1)
	before := receiving.requestID.Load()
	go func() {
		n, err := read(in, got)
		result <- writeResult{n: n, err: err}
	}()
	if !finBeforeRead {
		deadline := time.Now().Add(time.Second)
		for receiving.requestID.Load() == before {
			if time.Now().After(deadline) {
				t.Fatal("reader did not attempt the window update")
			}
			time.Sleep(time.Millisecond)
		}
		finishSending()
	}
	select {
	case res := <-result:
		if res.n != len(want) || res.err != nil || !bytes.Equal(got, want) {
			t.Fatalf("final read got (%x, %d, %v), want (%x, %d, nil)", got, res.n, res.err, want, len(want))
		}
	case <-time.After(time.Second):
		t.Fatal("final bytes did not reach the application while the window update waited")
	}
	if n, err := in.Read(got); n != 0 || err != io.EOF {
		t.Fatalf("after final bytes Read returned (%d, %v), want EOF", n, err)
	}
}
