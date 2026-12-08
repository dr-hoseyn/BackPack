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
