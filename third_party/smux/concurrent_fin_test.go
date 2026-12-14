package smux

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

type pauseFirstDataWrite struct {
	net.Conn
	first  chan struct{}
	resume chan struct{}
	once   sync.Once
}

func (c *pauseFirstDataWrite) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if len(p) >= headerSize && p[1] == cmdPSH {
		c.once.Do(func() {
			close(c.first)
			<-c.resume
		})
	}
	return n, err
}

func TestConcurrentStreamCloseDoesNotAcknowledgeDataAfterFIN(t *testing.T) {
	for _, version := range []int{1, 2} {
		for _, halfClose := range []bool{false, true} {
			t.Run(fmt.Sprintf("v%d/half-close=%t", version, halfClose), func(t *testing.T) {
				left, right := net.Pipe()
				wire := &pauseFirstDataWrite{Conn: left, first: make(chan struct{}), resume: make(chan struct{})}
				cfg := DefaultConfig()
				cfg.Version = version
				cfg.KeepAliveDisabled = true
				cfg.MaxFrameSize = 32
				sender, err := Client(wire, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer sender.Close()
				receiver, err := Server(right, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer receiver.Close()
				defer func() {
					select {
					case <-wire.resume:
					default:
						close(wire.resume)
					}
				}()
				out, err := sender.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				in, err := receiver.AcceptStream()
				if err != nil {
					t.Fatal(err)
				}

				payload := bytes.Repeat([]byte{0x5a}, 3*cfg.MaxFrameSize)
				written := make(chan writeResult, 1)
				go func() {
					n, err := out.Write(payload)
					written <- writeResult{n: n, err: err}
				}()
				select {
				case <-wire.first:
				case <-time.After(time.Second):
					t.Fatal("data did not reach the carrier")
				}
				closed := make(chan error, 1)
				go func() {
					if halfClose {
						closed <- out.CloseWrite()
					} else {
						closed <- out.Close()
					}
				}()
				// The first PSH occupies sendLoop. Wait until the shaper
				// queues FIN, so the peer will see it before any later PSH.
				deadline := time.Now().Add(time.Second)
				for sender.sq.Len() == 0 {
					if time.Now().After(deadline) {
						t.Fatal("FIN could not queue behind the in-flight write")
					}
					time.Sleep(time.Millisecond)
				}
				close(wire.resume)

				if err := <-closed; err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(in)
				if err != nil {
					t.Fatal(err)
				}
				result := <-written
				if result.n != len(got) || !bytes.Equal(got, payload[:len(got)]) {
					t.Fatalf("Write reported %d bytes (%v), peer received %d bytes", result.n, result.err, len(got))
				}
				if result.n != cfg.MaxFrameSize || !errors.Is(result.err, io.ErrClosedPipe) {
					t.Fatalf("Write = %d, %v, want one completed frame and closed pipe", result.n, result.err)
				}
			})
		}
	}
}

func TestCloseWriteCancelsBlockedDataAdmission(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Version = 2
	sess := &Session{config: cfg, die: make(chan struct{}), shaper: make(chan writeRequest)}
	out := newStream(3, cfg.MaxFrameSize, sess)

	written := make(chan writeResult, 1)
	go func() {
		n, err := out.Write([]byte{1})
		written <- writeResult{n: n, err: err}
	}()
	deadline := time.Now().Add(time.Second)
	for out.numWritten.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("data did not attempt admission")
		}
		time.Sleep(time.Millisecond)
	}

	closed := make(chan error, 1)
	go func() { closed <- out.CloseWrite() }()
	defer close(sess.die)
	select {
	case result := <-written:
		if result.n != 0 || !errors.Is(result.err, io.ErrClosedPipe) {
			t.Fatalf("Write = %d, %v, want closed pipe and no admitted data", result.n, result.err)
		}
	case <-time.After(time.Second):
		t.Fatal("CloseWrite did not unblock data admission")
	}
	if got := out.numWritten.Load(); got != 0 {
		t.Fatalf("remaining reserved receive credit = %d, want zero", got)
	}
	select {
	case req := <-sess.shaper:
		if req.frame.cmd != cmdFIN {
			t.Fatalf("command %d was admitted, want FIN", req.frame.cmd)
		}
		req.result <- writeResult{}
	case <-time.After(time.Second):
		t.Fatal("FIN not admitted after canceling the data write")
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}

func TestCloseAfterHalfCloseWriteTimeout(t *testing.T) {
	for _, version := range []int{1, 2} {
		for _, full := range []bool{false, true} {
			t.Run(fmt.Sprintf("v%d/shaper_full=%t", version, full), func(t *testing.T) {
				testCloseAfterHalfCloseWriteTimeout(t, version, full)
			})
		}
	}
}

func testCloseAfterHalfCloseWriteTimeout(t *testing.T, version int, full bool) {
	t.Helper()
	left, right := net.Pipe()
	wire := &pauseFirstDataWrite{Conn: left, first: make(chan struct{}), resume: make(chan struct{})}
	cfg := DefaultConfig()
	cfg.Version, cfg.KeepAliveDisabled = version, true
	session, err := Client(wire, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	peer, err := Server(right, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	resume := sync.OnceFunc(func() { close(wire.resume) })
	defer resume()
	open := func() (*Stream, *Stream) {
		t.Helper()
		out, err := session.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		in, err := peer.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		return out, in
	}

	out, in := open()
	sibling, siblingPeer := open()
	if err := in.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-out.chFinEvent:
	case <-time.After(time.Second):
		t.Fatal("peer FIN did not arrive")
	}
	probe := []byte("unrelated stream survives")
	probeWritten := make(chan error, 1)
	go func() { _, err := sibling.Write(probe); probeWritten <- err }()
	select {
	case <-wire.first:
	case <-time.After(time.Second):
		t.Fatal("sibling did not stall the carrier")
	}
	if full {
		fillDeadline := time.NewTimer(time.Second)
		defer fillDeadline.Stop()
		for range maxShaperSize + cap(session.shaper) {
			req := writeRequest{class: CLSCTRL, frame: newFrame(byte(version), cmdNOP, 0),
				seq: session.requestID.Add(1), result: make(chan writeResult, 1)}
			select {
			case session.shaper <- req:
			case <-fillDeadline.C:
				t.Fatal("could not fill the shaper")
			}
		}
		deadline := time.Now().Add(time.Second)
		for session.sq.Len() < maxShaperSize && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if session.sq.Len() != maxShaperSize || len(session.shaper) != cap(session.shaper) {
			t.Fatal("carrier still admits writes")
		}
	}
	if err := out.closeWrite(25 * time.Millisecond); !errors.Is(err, ErrTimeout) {
		t.Fatalf("CloseWrite with blocked sender: %v", err)
	}

	resume()
	closeErr := out.Close()
	_ = in.SetReadDeadline(time.Now().Add(time.Second))
	var scratch [1]byte
	if n, err := in.Read(scratch[:]); n != 0 || err != io.EOF {
		t.Fatalf("peer did not receive FIN after carrier recovered: got %d bytes, %v (Close: %v)", n, err, closeErr)
	}
	var wantCloseErr error
	if !full {
		wantCloseErr = io.ErrClosedPipe // The original FIN was already admitted.
	}
	if !errors.Is(closeErr, wantCloseErr) {
		t.Fatalf("Close = %v, want %v", closeErr, wantCloseErr)
	}
	if err := <-probeWritten; err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(probe))
	if _, err := io.ReadFull(siblingPeer, got); err != nil || !bytes.Equal(got, probe) {
		t.Fatalf("sibling read %q, error %v", got, err)
	}
}

func TestWriteDeadlineBeforeAdmissionRestoresV2Credit(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Version = 2
	sess := &Session{config: cfg, die: make(chan struct{}), shaper: make(chan writeRequest)}
	out := newStream(3, cfg.MaxFrameSize, sess)
	out.peerWindow = 32
	payload := bytes.Repeat([]byte{0x5a}, 32)
	out.SetWriteDeadline(time.Now().Add(-time.Second))

	if n, err := out.Write(payload); n != 0 || !errors.Is(err, ErrTimeout) {
		t.Fatalf("Write = %d, %v, want deadline with no admitted bytes", n, err)
	}
	out.SetWriteDeadline(time.Now().Add(time.Second))
	written := make(chan writeResult, 1)
	go func() {
		n, err := out.Write(payload)
		written <- writeResult{n: n, err: err}
	}()
	select {
	case req := <-sess.shaper:
		if !bytes.Equal(req.frame.data, payload) {
			t.Fatalf("retried frame = %d bytes, want the entire %d-byte window", len(req.frame.data), len(payload))
		}
		n := len(req.frame.data)
		sess.releaseWritePayload(req.payload, req.frame.sid)
		req.result <- writeResult{n: n}
	case result := <-written:
		t.Fatalf("retry failed before admission: %d bytes, %v", result.n, result.err)
	}
	if result := <-written; result.n != len(payload) || result.err != nil {
		t.Fatalf("retry = %d, %v, want %d bytes", result.n, result.err, len(payload))
	}
}
