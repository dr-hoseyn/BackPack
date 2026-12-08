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

func TestStreamCloseWakesAdmittedWrite(t *testing.T) {
	for _, version := range []int{1, 2} {
		for _, graceful := range []bool{false, true} {
			t.Run(fmt.Sprintf("v%d/half-close=%t", version, graceful), func(t *testing.T) {
				a, b := net.Pipe()
				wire := &heldPayloadWire{Conn: a, queued: make(chan struct{}), release: make(chan struct{})}
				release := sync.OnceFunc(func() { close(wire.release) })
				cfg := DefaultConfig()
				cfg.Version = version
				cfg.KeepAliveDisabled = true
				sender, err := Client(wire, cfg)
				if err != nil {
					t.Fatal(err)
				}
				receiver, err := Server(b, cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { release(); _ = sender.Close(); _ = receiver.Close() })
				out, err := sender.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				in, err := receiver.AcceptStream()
				if err != nil {
					t.Fatal(err)
				}

				want := []byte("the admitted frame belongs to the carrier")
				payload := bytes.Clone(want)
				written := make(chan writeResult, 1)
				go func() {
					n, err := out.Write(payload)
					written <- writeResult{n: n, err: err}
				}()
				select {
				case <-wire.queued:
				case <-time.After(time.Second):
					t.Fatal("data did not reach the carrier")
				}
				closed := make(chan error, 1)
				go func() {
					if graceful {
						closed <- out.CloseWrite()
					} else {
						closed <- out.Close()
					}
				}()
				if graceful {
					// Queue the local FIN behind the blocked data before
					// receiving the peer FIN and completing logical EOF.
					deadline := time.Now().Add(time.Second)
					for sender.sq.Len() == 0 {
						if time.Now().After(deadline) {
							t.Fatal("FIN did not queue behind the pending write")
						}
						time.Sleep(time.Millisecond)
					}
					if err := in.CloseWrite(); err != nil {
						t.Fatal(err)
					}
				}
				select {
				case <-out.GetDieCh():
				case <-time.After(time.Second):
					t.Fatal("stream did not close logically")
				}

				if graceful {
					select {
					case got := <-written:
						t.Fatalf("half-close interrupted an admitted write: %+v", got)
					case <-time.After(30 * time.Millisecond):
					}
				} else {
					select {
					case got := <-written:
						if got.n != len(want) || !errors.Is(got.err, io.ErrClosedPipe) {
							t.Fatalf("Write = (%d, %v), want (%d, closed pipe)", got.n, got.err, len(want))
						}
					case <-time.After(300 * time.Millisecond):
						t.Fatal("Close left the admitted Write blocked behind the carrier")
					}
					clear(payload)
				}
				release()
				if graceful {
					select {
					case got := <-written:
						if got.n != len(want) || got.err != nil {
							t.Fatalf("Write after half-close = (%d, %v), want (%d, nil)", got.n, got.err, len(want))
						}
					case <-time.After(time.Second):
						t.Fatal("admitted Write did not finish after releasing the carrier")
					}
				}
				select {
				case err := <-closed:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("FIN did not finish after releasing the carrier")
				}
				_ = in.SetReadDeadline(time.Now().Add(time.Second))
				if got, err := io.ReadAll(in); !bytes.Equal(got, want) || err != nil {
					t.Fatalf("peer received (%q, %v), want (%q, nil)", got, err, want)
				}
				sibling, err := sender.OpenStream()
				if err != nil {
					t.Fatal(err)
				}
				peer, err := receiver.AcceptStream()
				if err != nil {
					t.Fatal(err)
				}
				_ = sibling.SetWriteDeadline(time.Now().Add(time.Second))
				if _, err := sibling.Write(want); err != nil {
					t.Fatal(err)
				}
				got := make([]byte, len(want))
				_ = peer.SetReadDeadline(time.Now().Add(time.Second))
				if _, err := io.ReadFull(peer, got); !bytes.Equal(got, want) || err != nil {
					t.Fatalf("sibling received (%q, %v), want (%q, nil)", got, err, want)
				}
			})
		}
	}
}
