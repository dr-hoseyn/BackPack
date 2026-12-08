package smux

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestReceiveEndsWhileWindowUpdateIsBlocked(t *testing.T) {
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
		for _, ending := range []string{"FIN before read", "FIN during update", "local close during update"} {
			t.Run(reader.name+"/"+ending, func(t *testing.T) {
				testFinalBytesWhileWindowUpdateIsBlocked(t, reader.read, ending)
			})
		}
	}
}

func testFinalBytesWhileWindowUpdateIsBlocked(t *testing.T, read func(*Stream, []byte) (int, error), ending string) {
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
	if ending == "FIN before read" {
		finishSending()
	}

	got := make([]byte, len(want))
	result := make(chan writeResult, 1)
	before := receiving.requestID.Load()
	go func() {
		n, err := read(in, got)
		result <- writeResult{n: n, err: err}
	}()
	if ending != "FIN before read" {
		deadline := time.Now().Add(time.Second)
		for receiving.requestID.Load() == before {
			if time.Now().After(deadline) {
				t.Fatal("reader did not attempt the window update")
			}
			time.Sleep(time.Millisecond)
		}
		if ending == "local close during update" {
			go func() { _ = in.Close() }()
			select {
			case <-in.GetDieCh():
			case <-time.After(time.Second):
				t.Fatal("local stream did not close")
			}
		} else {
			finishSending()
		}
	}
	wantReadError, wantEnd := error(nil), io.EOF
	if ending == "local close during update" {
		wantReadError, wantEnd = io.ErrClosedPipe, io.ErrClosedPipe
	}
	select {
	case res := <-result:
		if res.n != len(want) || !errors.Is(res.err, wantReadError) || !bytes.Equal(got, want) {
			t.Fatalf("final read got (%x, %d, %v), want (%x, %d, %v)", got, res.n, res.err, want, len(want), wantReadError)
		}
	case <-time.After(time.Second):
		t.Fatal("final bytes did not reach the application while the window update waited")
	}
	if n, err := in.Read(got); n != 0 || !errors.Is(err, wantEnd) {
		t.Fatalf("after final bytes Read returned (%d, %v), want %v", n, err, wantEnd)
	}
}
