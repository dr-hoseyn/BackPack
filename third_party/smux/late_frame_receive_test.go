package smux

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

type observedDataHeader struct {
	net.Conn
	streamID atomic.Uint32
	seen     chan struct{}
}

func (c *observedDataHeader) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n == headerSize && p[1] == cmdPSH && binary.LittleEndian.Uint32(p[4:]) == c.streamID.Load() {
		c.seen <- struct{}{}
	}
	return n, err
}

func TestFullReceiveBucketSkipsDataForAClosedStream(t *testing.T) {
	for _, tt := range []struct {
		name            string
		version         int
		closeBeforeData bool
	}{
		{name: "v1/closed before data", version: 1, closeBeforeData: true},
		{name: "v1/closed while waiting", version: 1},
		{name: "v2/closed before data", version: 2, closeBeforeData: true},
		{name: "v2/closed while waiting", version: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			left, right := net.Pipe()
			t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
			wire := &observedDataHeader{Conn: right, seen: make(chan struct{}, 1)}
			cfg := DefaultConfig()
			cfg.Version = tt.version
			cfg.KeepAliveDisabled = true
			cfg.ReadControlWhenFull = true
			cfg.MaxReceiveBuffer, cfg.MaxStreamBuffer, cfg.MaxFrameSize = 64, 64, 64
			sending, err := Client(left, cfg)
			if err != nil {
				t.Fatal(err)
			}
			receiving, err := Server(wire, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = sending.Close(); _ = receiving.Close() })
			limit := time.Now().Add(4 * time.Second)
			_ = sending.SetDeadline(limit)
			_ = receiving.SetDeadline(limit)
			open := func() (*Stream, *Stream) {
				t.Helper()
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
				return out, in
			}
			parkedOut, parkedIn := open()
			lateOut, lateIn := open()
			controlOut, controlIn := open()
			wire.streamID.Store(lateOut.ID())

			full := bytes.Repeat([]byte{0x5c}, cfg.MaxReceiveBuffer)
			if n, err := parkedOut.Write(full); n != len(full) || err != nil {
				t.Fatalf("fill write = (%d, %v)", n, err)
			}
			for atomic.LoadInt32(&receiving.bucket) > 0 {
				if time.Now().After(limit) {
					t.Fatal("receive bucket did not fill")
				}
				time.Sleep(time.Millisecond)
			}
			closeTarget := func() {
				t.Helper()
				if err := lateIn.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if tt.closeBeforeData {
				closeTarget()
			}

			// Receiving FIN only ends input on the peer. The peer may
			// finish sending data even though this side already closed.
			p := []byte{0x7d, 0x7e}
			writeDone := make(chan writeResult, 1)
			go func() {
				n, err := lateOut.Write(p)
				writeDone <- writeResult{n: n, err: err}
			}()
			select {
			case <-wire.seen:
			case <-time.After(time.Second):
				t.Fatal("receiver did not read the late data header")
			}
			if !tt.closeBeforeData {
				select {
				case result := <-writeDone:
					t.Fatalf("live stream bypassed the full bucket: %+v", result)
				case <-time.After(5 * time.Millisecond):
				}
				closeTarget()
			}

			select {
			case result := <-writeDone:
				if result.n != len(p) || result.err != nil {
					t.Fatalf("late write = (%d, %v)", result.n, result.err)
				}
			case <-time.After(time.Second):
				t.Fatal("late frame waited for credit after its stream closed")
			}

			fin := make(chan error, 1)
			go func() { fin <- controlOut.CloseWrite() }()
			var scratch [1]byte
			if n, err := controlIn.Read(scratch[:]); n != 0 || !errors.Is(err, io.EOF) {
				t.Fatalf("sibling FIN = (%d, %v), want EOF", n, err)
			}
			if err := <-fin; err != nil {
				t.Fatal(err)
			}
			if credit := atomic.LoadInt32(&receiving.bucket); credit != 0 {
				t.Fatalf("discard changed the receive balance to %d", credit)
			}
			got := make([]byte, len(full))
			if _, err := io.ReadFull(parkedIn, got); err != nil || !bytes.Equal(got, full) {
				t.Fatalf("parked stream got %x, %v, want %x", got, err, full)
			}
		})
	}
}
