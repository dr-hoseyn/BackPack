package smux

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestFullReceiveBucketResumesWhenStreamReturnsTokens(t *testing.T) {
	for _, readControl := range []bool{false, true} {
		for _, discard := range []bool{false, true} {
			t.Run(fmt.Sprintf("control=%t/discard=%t", readControl, discard), func(t *testing.T) {
				cfg := DefaultConfig()
				cfg.Version = 2
				cfg.KeepAliveDisabled = true
				cfg.ReadControlWhenFull = readControl
				cfg.MaxFrameSize = 1024
				cfg.MaxStreamBuffer = 1024
				cfg.MaxReceiveBuffer = 1024
				wire, peer := net.Pipe()
				t.Cleanup(func() { wire.Close(); peer.Close() })
				sender, err := Client(wire, cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { sender.Close() })
				receiver, err := Server(peer, cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { receiver.Close() })
				out, err := sender.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				in, err := receiver.AcceptStream()
				if err != nil {
					t.Fatal(err)
				}
				nextOut, err := sender.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				nextIn, err := receiver.AcceptStream()
				if err != nil {
					t.Fatal(err)
				}

				deadline := time.Now().Add(2 * time.Second)
				out.SetWriteDeadline(deadline)
				in.SetReadDeadline(deadline)
				nextOut.SetWriteDeadline(deadline)
				nextIn.SetReadDeadline(deadline)
				full := bytes.Repeat([]byte{0x2a}, cfg.MaxReceiveBuffer)
				if _, err := out.Write(full); err != nil {
					t.Fatal(err)
				}
				for atomic.LoadInt32(&receiver.bucket) > 0 {
					if time.Now().After(deadline) {
						t.Fatal("receive bucket did not fill")
					}
					time.Sleep(time.Millisecond)
				}

				want := []byte{1, 2, 3}
				written := make(chan error, 1)
				go func() {
					_, err := nextOut.Write(want)
					written <- err
				}()
				select {
				case err := <-written:
					t.Fatalf("second stream finished while receive bucket was full: %v", err)
				case <-time.After(5 * time.Millisecond):
				}

				if discard {
					// Return buffered data credit without reading the stream.
					if err := in.Close(); err != nil {
						t.Fatal(err)
					}
				} else {
					got := make([]byte, len(full))
					if _, err := io.ReadFull(in, got); err != nil || !bytes.Equal(got, full) {
						t.Fatalf("reading first stream: %v", err)
					}
				}
				got := make([]byte, len(want))
				if _, err := io.ReadFull(nextIn, got); err != nil || !bytes.Equal(got, want) {
					t.Fatalf("reading second stream: got %v, error %v", got, err)
				}
				if err := <-written; err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestPackedReceiveFramesPreserveOrderAndCredit(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.Version = version
			cfg.KeepAliveDisabled = true
			cfg.ReadControlWhenFull = true
			cfg.PackSmallReceiveFrames = true
			cfg.AsyncWindowUpdates = true
			cfg.MaxReceiveBuffer, cfg.MaxStreamBuffer = 1024, 1024

			wire, peer := net.Pipe()
			t.Cleanup(func() { wire.Close(); peer.Close() })
			deadline := time.Now().Add(5 * time.Second)
			wire.SetDeadline(deadline)
			peer.SetDeadline(deadline)
			sender, err := Client(wire, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { sender.Close() })
			receiver, err := Server(peer, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { receiver.Close() })

			out, err := sender.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			in, err := receiver.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}
			want := make([]byte, cfg.MaxReceiveBuffer)
			for i := range want {
				want[i] = byte(i % 251)
				if _, err := out.Write(want[i : i+1]); err != nil {
					t.Fatalf("write %d: %v", i, err)
				}
			}
			if err := out.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-in.chFinEvent:
			case <-time.After(time.Until(deadline)):
				t.Fatal("FIN did not arrive behind the full receive buffer")
			}

			in.bufferLock.Lock()
			pieces := in.bufferRing.len()
			in.bufferLock.Unlock()
			if pieces > 8 {
				t.Fatalf("1024 short frames occupy %d queued buffers", pieces)
			}
			if credit := atomic.LoadInt32(&receiver.bucket); credit != 0 {
				t.Fatalf("receive credit at capacity = %d, want 0", credit)
			}

			var first [7]byte
			if _, err := io.ReadFull(in, first[:]); err != nil || !bytes.Equal(first[:], want[:len(first)]) {
				t.Fatalf("partial read %v: %v", first, err)
			}
			if credit := atomic.LoadInt32(&receiver.bucket); credit != int32(len(first)) {
				t.Fatalf("receive credit after partial read = %d", credit)
			}

			var rest bytes.Buffer
			if _, err := in.WriteTo(&rest); err != nil || !bytes.Equal(rest.Bytes(), want[len(first):]) {
				t.Fatalf("packed receive tail: got %d bytes: %v", rest.Len(), err)
			}
			if credit := atomic.LoadInt32(&receiver.bucket); credit != int32(cfg.MaxReceiveBuffer) {
				t.Fatalf("receive credit after drain = %d", credit)
			}
		})
	}
}

func BenchmarkReturnReceiveTokens(b *testing.B) {
	const tokens = 1024
	for _, full := range []bool{false, true} {
		b.Run(fmt.Sprintf("full=%t", full), func(b *testing.B) {
			session := Session{bucketNotify: make(chan struct{}, 1)}
			if !full {
				session.bucket = 16 * tokens
			}
			b.ReportAllocs()
			for b.Loop() {
				session.returnTokens(tokens)
				if full {
					<-session.bucketNotify
				}
				atomic.AddInt32(&session.bucket, -tokens)
			}
		})
	}
}
