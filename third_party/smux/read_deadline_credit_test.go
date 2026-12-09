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
		testReadAfterDeadlineRestoresPeerCredit(t, (*Stream).Read, false, false)
	})
	t.Run("ReadCoalesced", func(t *testing.T) {
		testReadAfterDeadlineRestoresPeerCredit(t, (*Stream).ReadCoalesced, false, false)
	})
	t.Run("WriteTo", func(t *testing.T) {
		testReadAfterDeadlineRestoresPeerCredit(t, func(s *Stream, p []byte) (int, error) {
			var dst bytes.Buffer
			_, err := s.WriteTo(&dst)
			if err == nil && dst.Len() != len(p) {
				return 0, io.ErrUnexpectedEOF
			}
			return copy(p, dst.Bytes()), err
		}, true, false)
	})
	t.Run("asynchronous update with a full shaper", func(t *testing.T) {
		testReadAfterDeadlineRestoresPeerCredit(t, (*Stream).ReadCoalesced, false, true)
	})
}

func testReadAfterDeadlineRestoresPeerCredit(t *testing.T, read func(*Stream, []byte) (int, error), writeTo, async bool) {
	t.Helper()
	left, right := net.Pipe()
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
	wire := &blockedCreditCarrier{Conn: right, entered: make(chan struct{}), release: make(chan struct{})}
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.AsyncWindowUpdates = async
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
	twoFrames := append(bytes.Repeat([]byte{0x44}, cfg.MaxFrameSize), bytes.Repeat([]byte{0x45}, cfg.MaxFrameSize)...)
	if n, err := out.Write(twoFrames); n != len(twoFrames) || err != nil {
		t.Fatalf("full-window write = (%d, %v), want (%d, nil)", n, err, len(twoFrames))
	}
	// A completed carrier write does not mean recvLoop has queued the
	// last frame. Accept the next stream before setting the read deadline.
	if _, err := sending.OpenStream(); err != nil {
		t.Fatal(err)
	}
	if _, err := receiving.AcceptStream(); err != nil {
		t.Fatal(err)
	}
	_ = in.SetReadDeadline(time.Now().Add(25 * time.Millisecond))
	got := make([]byte, len(twoFrames))
	if writeTo {
		// WriteTo must drain both frames before it reaches the empty read
		// and reports the expired deadline.
		if n, err := read(in, got); n != len(got) || !bytes.Equal(got, twoFrames) || !errors.Is(err, ErrTimeout) {
			t.Fatalf("WriteTo delivered %x, %d, %v, want both frames followed by a read timeout", got, n, err)
		}
	} else {
		for offset := 0; offset < len(got); offset += cfg.MaxFrameSize {
			end := offset + cfg.MaxFrameSize
			frame := got[offset:end]
			if n, err := read(in, frame); n != len(frame) || !bytes.Equal(frame, twoFrames[offset:end]) || err != nil {
				t.Fatalf("read got %x, %d, %v, want one frame without a control write error", frame, n, err)
			}
		}
		if n, err := read(in, got); n != 0 || !errors.Is(err, ErrTimeout) {
			t.Fatalf("empty read = (%d, %v), want (0, ErrTimeout)", n, err)
		}
	}
	if !in.windowUpdatePending.Load() {
		t.Fatal("timed-out update was not marked for retry")
	}

	release()
	// Flush the backlog on stream 0 before testing credit recovery. The
	// new caller's deadline should measure recovery after the carrier
	// becomes writable, rather than how long these dummy frames take.
	drainDeadline := time.NewTimer(4 * time.Second)
	defer drainDeadline.Stop()
	if _, err := writeFrameInternal(receiving, newFrame(2, cmdNOP, 0), drainDeadline.C, CLSCTRL); err != nil {
		t.Fatal(err)
	}
	recoveryDeadline := time.Now().Add(4 * time.Second)
	_ = in.SetReadDeadline(recoveryDeadline)
	_ = out.SetWriteDeadline(recoveryDeadline)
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

func TestPendingAsyncWindowUpdateDoesNotBlockNewData(t *testing.T) {
	s := newUnitTestStream()
	s.sess.config.Version = 2
	s.sess.config.AsyncWindowUpdates = true
	s.sess.shaper = make(chan writeRequest, 1)
	s.sess.shaper <- writeRequest{class: CLSCTRL, frame: newFrame(2, cmdNOP, 0)}
	s.windowUpdatePending.Store(true)

	deadline := time.Now().Add(time.Second)
	if err := s.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	var got [1]byte
	read := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(s, got[:])
		read <- err
	}()

	// Deliver the peer's next byte while the read is retrying its credit.
	for s.windowUpdatePending.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if s.windowUpdatePending.Load() {
		t.Fatal("reader did not start retrying its pending credit")
	}
	chunk := defaultAllocator.Get(1)
	(*chunk)[0] = 0x79
	s.pushBytes(chunk)
	s.wakeupReader()

	if err := <-read; err != nil || got[0] != 0x79 {
		t.Fatalf("read got %x, %v; want incoming data despite the full shaper", got, err)
	}
	if !s.windowUpdatePending.Load() {
		t.Fatal("pending credit was lost while delivering new data")
	}
}

func TestReadCreditRetryStopsAtPeerFIN(t *testing.T) {
	for _, test := range []struct {
		name        string
		shaperSpace int
	}{
		{name: "before admission"},
		{name: "after admission", shaperSpace: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.Version = 2
			sess := &Session{config: cfg, die: make(chan struct{}), shaper: make(chan writeRequest, test.shaperSpace)}
			defer close(sess.die)
			in := newStream(3, cfg.MaxFrameSize, sess)
			in.windowUpdatePending.Store(true)
			done := make(chan error, 1)
			go func() {
				var buf [1]byte
				_, err := in.Read(buf[:])
				done <- err
			}()
			if test.shaperSpace != 0 {
				select {
				case <-sess.shaper:
					// Keep the admitted frame from completing the write.
				case <-time.After(time.Second):
					t.Fatal("credit retry did not enter the shaper")
				}
			} else {
				limit := time.Now().Add(time.Second)
				for in.windowUpdatePending.Load() {
					if time.Now().After(limit) {
						t.Fatal("reader did not attempt the credit retry")
					}
					time.Sleep(time.Millisecond)
				}
			}

			in.fin()
			select {
			case err := <-done:
				if err != io.EOF {
					t.Fatalf("read returned %v, want EOF", err)
				}
			case <-time.After(time.Second):
				t.Fatal("read still blocked after peer FIN")
			}
		})
	}
}

func TestReadCreditRetryStopsOnLocalClose(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Version = 2
	sess := &Session{config: cfg, die: make(chan struct{}), shaper: make(chan writeRequest, 1)}
	defer close(sess.die)
	in := newStream(3, cfg.MaxFrameSize, sess)
	in.windowUpdatePending.Store(true)
	done := make(chan error, 1)
	go func() {
		var buf [1]byte
		_, err := in.Read(buf[:])
		done <- err
	}()
	select {
	case <-sess.shaper:
		// Hold the update in flight on the still-open session.
	case <-time.After(time.Second):
		t.Fatal("credit retry did not enter the shaper")
	}

	in.sessionClose()
	select {
	case err := <-done:
		if err != io.ErrClosedPipe {
			t.Fatalf("read returned %v, want closed pipe", err)
		}
	case <-time.After(time.Second):
		t.Fatal("read still blocked after local stream close")
	}
}
