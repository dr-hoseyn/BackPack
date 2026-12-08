package smux

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"
)

func TestKeepAliveWithFullReceiveBucket(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			for _, waitForPayload := range []bool{false, true} {
				t.Run(fmt.Sprintf("waiting_for_capacity=%t", waitForPayload), func(t *testing.T) {
					t.Parallel()
					cfg := DefaultConfig()
					cfg.Version = version
					cfg.ReadControlWhenFull = true
					cfg.MaxReceiveBuffer, cfg.MaxStreamBuffer, cfg.MaxFrameSize = 1024, 1024, 1024
					cfg.KeepAliveInterval = 20 * time.Millisecond
					// Give the producer and consumer time to be scheduled under -race.
					cfg.KeepAliveTimeout = 500 * time.Millisecond
					wire, peer := net.Pipe()
					t.Cleanup(func() { peer.Close(); wire.Close() })
					session, err := Server(wire, cfg)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { session.Close() })
					// Keep the outgoing direction writable while the peer stops
					// returning frames. No read or write error detects the loss.
					go io.Copy(io.Discard, peer)
					deadline := time.Now().Add(5 * time.Second)
					_ = peer.SetWriteDeadline(deadline)
					_ = session.SetDeadline(deadline)
					write := func(p []byte) {
						t.Helper()
						if _, err := peer.Write(p); err != nil {
							t.Fatal(err)
						}
					}
					header := func(command byte, sid uint32, size int) []byte {
						var h rawHeader
						h[0], h[1] = byte(version), command
						binary.LittleEndian.PutUint16(h[2:], uint16(size))
						binary.LittleEndian.PutUint32(h[4:], sid)
						return h[:]
					}
					open := func(sid uint32) *Stream {
						t.Helper()
						write(header(cmdSYN, sid, 0))
						stream, err := session.AcceptStream()
						if err != nil {
							t.Fatal(err)
						}
						_ = stream.SetReadDeadline(deadline)
						return stream
					}

					slow := open(3)
					full := bytes.Repeat([]byte{0x2a}, cfg.MaxReceiveBuffer)
					write(append(header(cmdPSH, 3, len(full)), full...))
					sibling := open(5) // An ordered SYN proves the prior payload was buffered.
					if !waitForPayload {
						select {
						case <-session.CloseChan():
						case <-time.After(5 * cfg.KeepAliveTimeout):
							t.Fatal("silent carrier stayed open with a full receive bucket")
						}
						return
					}

					probe := []byte("sibling payload")
					write(header(cmdPSH, 5, len(probe)))
					select {
					case <-session.CloseChan():
						t.Fatal("keepalive closed a carrier waiting for local receive capacity")
					case <-time.After(3 * cfg.KeepAliveTimeout):
					}
					got := make([]byte, len(full))
					if _, err := io.ReadFull(slow, got); err != nil || !bytes.Equal(got, full) {
						t.Fatalf("draining the full stream: %v", err)
					}
					write(probe)
					got = got[:len(probe)]
					if _, err := io.ReadFull(sibling, got); err != nil || !bytes.Equal(got, probe) {
						t.Fatalf("resuming sibling: got %q, error %v", got, err)
					}
				})
			}
		})
	}
}
