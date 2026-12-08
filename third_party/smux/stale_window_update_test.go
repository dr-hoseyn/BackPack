package smux

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net"
	"sync"
	"testing"
	"time"
)

type windowUpdateTestWriter func([]byte) (int, error)

func (w windowUpdateTestWriter) Write(p []byte) (int, error) { return w(p) }

func TestConcurrentReadKeepsLatestWindowCredit(t *testing.T) {
	for _, tt := range []struct {
		name  string
		start uint32
	}{
		{name: "ordinary"},
		{name: "rollover", start: math.MaxUint32 - 40},
	} {
		t.Run(tt.name, func(t *testing.T) {
			left, right := net.Pipe()
			t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
			cfg := DefaultConfig()
			cfg.Version = 2
			cfg.KeepAliveDisabled = true
			cfg.MaxFrameSize = 32
			cfg.MaxStreamBuffer = 64
			sending, err := Client(left, cfg)
			if err != nil {
				t.Fatal(err)
			}
			receiving, err := Server(right, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = sending.Close(); _ = receiving.Close() })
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
			out.peerConsumed.Store(tt.start)
			out.numWritten.Store(tt.start)
			in.bufferLock.Lock()
			in.numRead = tt.start
			in.bufferLock.Unlock()
			_ = out.SetWriteDeadline(limit)
			_ = in.SetReadDeadline(limit)

			first := bytes.Repeat([]byte{0x91}, cfg.MaxFrameSize)
			next := bytes.Repeat([]byte{0x4c}, cfg.MaxStreamBuffer)
			sent := append(bytes.Clone(first), next...)
			if n, err := out.Write(sent); n != len(sent) || err != nil {
				t.Fatalf("initial write = (%d, %v), want (%d, nil)", n, err, len(sent))
			}
			sinkStarted := make(chan []byte, 1)
			unblockSink := make(chan struct{})
			release := sync.OnceFunc(func() { close(unblockSink) })
			t.Cleanup(release)
			stop := errors.New("stop the first reader after its frame")
			result := make(chan error, 1)
			go func() {
				_, err := in.WriteTo(windowUpdateTestWriter(func(p []byte) (int, error) {
					sinkStarted <- bytes.Clone(p)
					<-unblockSink
					return len(p), stop
				}))
				result <- err
			}()
			select {
			case got := <-sinkStarted:
				if !bytes.Equal(got, first) {
					t.Fatalf("first reader got %x, want %x", got, first)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("first reader did not reach its sink")
			}
			remaining := make([]byte, len(next))
			if _, err := io.ReadFull(in, remaining); err != nil || !bytes.Equal(remaining, next) {
				t.Fatalf("second reader got %x, %v", remaining, err)
			}
			release()
			if err := <-result; !errors.Is(err, stop) {
				t.Fatalf("first reader returned %v, want %v", err, stop)
			}

			// A later SYN on the same carrier confirms the window updates
			// passed through the sender's receive loop.
			if _, err := receiving.OpenStream(); err != nil {
				t.Fatal(err)
			}
			if _, err := sending.AcceptStream(); err != nil {
				t.Fatal(err)
			}
			_ = out.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
			tail := []byte{0xaf}
			if n, err := out.Write(tail); n != len(tail) || err != nil {
				t.Fatalf("fresh write = (%d, %v) after both readers delivered %d bytes, peer consumed %d", n, err, len(sent), out.peerConsumed.Load()-tt.start)
			}
			if consumed := out.peerConsumed.Load() - tt.start; consumed != uint32(len(sent)) {
				t.Fatalf("peer credit = %d bytes, want %d", consumed, len(sent))
			}
			end := make([]byte, len(tail))
			if _, err := io.ReadFull(in, end); err != nil || !bytes.Equal(end, tail) {
				t.Fatalf("peer read %x, %v, want %x", end, err, tail)
			}
		})
	}
}
