package smux

import (
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type blockedCreditCarrier struct {
	net.Conn
	hold    atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (c *blockedCreditCarrier) Write(p []byte) (int, error) {
	if c.hold.Swap(false) {
		close(c.entered)
		<-c.release
	}
	return c.Conn.Write(p)
}

func TestReadAfterDeadlineRestoresPeerCredit(t *testing.T) {
	t.Run("Read", func(t *testing.T) {
		testReadAfterDeadlineRestoresPeerCredit(t, func(s *Stream, p []byte) (int, error) {
			return io.ReadFull(s, p)
		})
	})
	t.Run("ReadCoalesced", func(t *testing.T) {
		testReadAfterDeadlineRestoresPeerCredit(t, (*Stream).ReadCoalesced)
	})
	t.Run("WriteTo", func(t *testing.T) {
		testReadAfterDeadlineRestoresPeerCredit(t, func(s *Stream, p []byte) (int, error) {
			var dst bytes.Buffer
			_, err := s.WriteTo(&dst)
			if err == nil && dst.Len() != len(p) {
				return 0, io.ErrUnexpectedEOF
			}
			return copy(p, dst.Bytes()), err
		})
	})
}

func testReadAfterDeadlineRestoresPeerCredit(t *testing.T, read func(*Stream, []byte) (int, error)) {
	t.Helper()
	left, right := net.Pipe()
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
	wire := &blockedCreditCarrier{Conn: right, entered: make(chan struct{}), release: make(chan struct{})}
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	cfg.MaxFrameSize = 32
	cfg.MaxStreamBuffer = 64
	sending, err := Client(left, cfg)
	if err != nil {
		t.Fatal(err)
	}
	receiving, err := Server(wire, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sending.Close(); _ = receiving.Close() })
	release := sync.OnceFunc(func() { close(wire.release) })
	t.Cleanup(release)

	limit := time.Now().Add(4 * time.Second)
	_ = sending.SetDeadline(limit)
	_ = receiving.SetDeadline(limit)
	out, err := sending.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	in, err := receiving.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	_ = out.SetWriteDeadline(limit)
	_ = in.SetReadDeadline(limit)

	warm := []byte{0x12}
	if _, err := out.Write(warm); err != nil {
		t.Fatal(err)
	}
	warmReply := make([]byte, len(warm))
	if _, err := io.ReadFull(in, warmReply); err != nil || !bytes.Equal(warmReply, warm) {
		t.Fatalf("warm bytes = %x, %v, want %x", warmReply, err, warm)
	}
	// The next control frame on this carrier is a barrier for the initial
	// receive-window advertisement.
	if _, err := receiving.OpenStream(); err != nil {
		t.Fatal(err)
	}
	if _, err := sending.AcceptStream(); err != nil {
		t.Fatal(err)
	}

	wire.hold.Store(true)
	go func() { _, _ = receiving.writeControlFrame(newFrame(2, cmdNOP, 0)) }()
	select {
	case <-wire.entered:
	case <-time.After(time.Second):
		t.Fatal("carrier writer did not block")
	}
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	// Fill the scheduler and the input queue behind the blocked carrier.
	for range maxShaperSize + cap(receiving.shaper) {
		select {
		case receiving.shaper <- writeRequest{class: CLSCTRL, frame: newFrame(2, cmdNOP, 0), seq: receiving.requestID.Add(1), result: make(chan writeResult, 1)}:
		case <-deadline.C:
			t.Fatal("could not fill the shaper")
		}
	}
	piece := bytes.Repeat([]byte{0x44}, cfg.MaxFrameSize)
	twoFrames := append(bytes.Clone(piece), piece...)
	if n, err := out.Write(twoFrames); n != len(twoFrames) || err != nil {
		t.Fatalf("full-window write = (%d, %v), want (%d, nil)", n, err, len(twoFrames))
	}
	// A completed carrier write does not mean recvLoop has queued the
	// last frame. Accept the next stream before expiring the read deadline.
	if _, err := sending.OpenStream(); err != nil {
		t.Fatal(err)
	}
	if _, err := receiving.AcceptStream(); err != nil {
		t.Fatal(err)
	}
	_ = in.SetReadDeadline(time.Now().Add(-time.Second))
	for range 2 {
		got := make([]byte, len(piece))
		if n, err := in.Read(got); n != len(piece) || !bytes.Equal(got, piece) || !errors.Is(err, ErrTimeout) {
			t.Fatalf("read got %x, %d, %v, want one frame and a timeout", got, n, err)
		}
	}

	_ = in.SetReadDeadline(time.Now().Add(2 * time.Second))
	_ = out.SetWriteDeadline(time.Now().Add(400 * time.Millisecond))
	release()
	tail := []byte{0x79}
	readDone := make(chan error, 1)
	go func() {
		got := make([]byte, len(tail))
		n, err := read(in, got)
		if err == nil && (n != len(tail) || !bytes.Equal(got, tail)) {
			err = errors.New("wrong bytes after credit retry")
		}
		readDone <- err
	}()
	if n, err := out.Write(tail); n != len(tail) || err != nil {
		t.Fatalf("next write = (%d, %v), want its credit restored", n, err)
	}
	if err := out.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
}
