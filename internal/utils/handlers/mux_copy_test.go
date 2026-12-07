package handlers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/traffic"
	"github.com/xtaci/smux"
)

func muxRelaySource(t testing.TB, version int) (send, receive *smux.Stream) {
	t.Helper()
	a, b := net.Pipe()
	cfg := smux.DefaultConfig()
	cfg.Version = version
	cfg.MaxReceiveBuffer, cfg.MaxStreamBuffer = 8<<20, 4<<20
	server, err := smux.Server(a, cfg)
	if err != nil {
		t.Fatal(err)
	}
	client, err := smux.Client(b, cfg)
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close(); server.Close() })
	send, err = client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	receive, err = server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	return send, receive
}

func muxTCPDestination(t testing.TB) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	peer, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	destination, err := ln.Accept()
	if err != nil {
		peer.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close(); destination.Close() })
	return destination, peer
}

func TestMuxReceiveRelayPreservesPayloadAndTunnelAccounting(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			send, receive := muxRelaySource(t, version)
			destination, peer := muxTCPDestination(t)
			want := bytes.Repeat([]byte("mux-copy-payload"), 16000)
			usageCtx, stopUsage := context.WithCancel(t.Context())
			defer stopUsage()
			usageFile := filepath.Join(t.TempDir(), "traffic.json")
			usage := traffic.NewDataStore(usageCtx, usageFile, true, quietLogger())
			inBefore, outBefore := metrics.Traffic()
			done := make(chan struct{})
			go func() {
				defer close(done)
				transferData(metrics.CountedConn(receive), destination, quietLogger(), usage, 8080, true)
			}()
			written := make(chan error, 1)
			go func() {
				_, err := send.Write(want)
				written <- err
				send.Close()
			}()
			_ = peer.SetReadDeadline(time.Now().Add(3 * time.Second))
			got, err := io.ReadAll(peer)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("version %d relay received %d/%d bytes: %v", version, len(got), len(want), err)
			}
			if err := <-written; err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("mux receive relay retained its worker after EOF")
			}
			inAfter, outAfter := metrics.Traffic()
			if inAfter-inBefore != uint64(len(want)) || outAfter != outBefore {
				t.Fatalf("mux receive accounting in=%d out=%d", inAfter-inBefore, outAfter-outBefore)
			}
			stopUsage()
			usage.Run()
			if _, err := os.Stat(usageFile); !os.IsNotExist(err) {
				t.Fatalf("relay persisted per-port usage: %v", err)
			}
		})
	}
}

func TestMuxReceiveRelayCancellationJoinsBothDirections(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			send, receive := muxRelaySource(t, version)
			destination, _ := muxTCPDestination(t) // Peer deliberately never drains.
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				TCPConnectionHandler(ctx, false, metrics.CountedConn(receive), destination, quietLogger(), nil, 0, false)
			}()
			writing := make(chan struct{})
			go func() {
				defer close(writing)
				body := make([]byte, 64<<10)
				for {
					if _, err := send.Write(body); err != nil {
						return
					}
				}
			}()
			time.Sleep(20 * time.Millisecond)
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("cancelled mux receive relay retained a copy direction")
			}
			send.Close()
			select {
			case <-writing:
			case <-time.After(time.Second):
				t.Fatal("mux sender remained blocked after cancellation")
			}
		})
	}
}

// v2 starts with a 256 KiB peer window. Read advertises the configured window
// before writing to the backend; WriterTo delays that update until Write
// returns. If the backend is congested, that needlessly stalls the mux sender
// even though the session still has receive capacity for the stream.
func TestMuxReceiveWindowCreditDoesNotWaitForBlockedTCP(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux TCP send/receive buffer backpressure semantics")
	}
	send, receive := muxRelaySource(t, 2)
	destination, peer := muxTCPDestination(t)
	if err := destination.(*net.TCPConn).SetWriteBuffer(1024); err != nil {
		t.Fatal(err)
	}
	if err := peer.(*net.TCPConn).SetReadBuffer(1024); err != nil {
		t.Fatal(err)
	}
	// Fill the socket without a peer reader, then clear the timeout. All later
	// writes must wait for cancellation rather than reaching the TCP peer.
	_ = destination.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
	n, err := destination.Write(make([]byte, 4<<20))
	var timeout net.Error
	if n == 0 || !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Fatalf("could not congest TCP destination: wrote %d bytes, error %v", n, err)
	}
	_ = destination.SetWriteDeadline(time.Time{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		TCPConnectionHandler(ctx, false, metrics.CountedConn(receive), destination, quietLogger(), nil, 0, false)
	}()
	written := make(chan error, 1)
	go func() { _, err := send.Write(make([]byte, 1<<20)); written <- err }()
	select {
	case err := <-written:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked TCP write withheld mux receive credit despite available stream capacity")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("congested relay did not join its workers after cancellation")
	}
}

type relayWriteProbe struct {
	net.Conn
	writes chan int
}

func (c relayWriteProbe) UnderlyingConn() net.Conn { return c.Conn }

func (c relayWriteProbe) PreservesWriteBatching() {}

func (c relayWriteProbe) Write(p []byte) (int, error) {
	c.writes <- len(p)
	return c.Conn.Write(p)
}

func TestWSMuxRelayCoalescesReadyDataBeforeFIN(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			send, receive := muxRelaySource(t, version)
			destination, peer := muxTCPDestination(t)
			writes := make(chan int, 8)
			payload := bytes.Repeat([]byte("abcd"), (3*32768)/4)
			if _, err := send.Write(payload); err != nil {
				t.Fatal(err)
			}
			// Receiving FIN requires the wire reader to have queued all
			// preceding data before the relay starts.
			if err := send.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			budget := NewMuxRelayBufferBudget(version)
			buffer := newMuxRelayCopyBuffer(budget)
			buffer.replaceMuxBuffer(relayBufferSize, true)

			inBefore, outBefore := metrics.Traffic()
			done := make(chan error, 1)
			go func() {
				defer buffer.release()
				_, err := copyBuffered(metrics.CountedConn(receive), relayWriteProbe{destination, writes}, &buffer, quietLogger(), nil, 0, false)
				destination.(*net.TCPConn).CloseWrite()
				done <- err
			}()
			peer.SetReadDeadline(time.Now().Add(3 * time.Second))
			got, err := io.ReadAll(peer)
			if err != nil || !bytes.Equal(payload, got) {
				t.Fatalf("got %d/%d payload bytes: %v", len(got), len(payload), err)
			}
			if err := <-done; err != io.EOF {
				t.Fatalf("relay ended with %v; want EOF", err)
			}
			if n := len(writes); n != 2 {
				t.Fatalf("relay issued %d writes; want two", n)
			}
			if first, last := <-writes, <-writes; first != 65536 || last != 32768 {
				t.Fatalf("write sizes = %d, %d; want 65536, 32768", first, last)
			}
			inAfter, outAfter := metrics.Traffic()
			if inAfter-inBefore != uint64(len(payload)) || outAfter != outBefore {
				t.Fatalf("unexpected accounting: in=%d out=%d", inAfter-inBefore, outAfter-outBefore)
			}
		})
	}
}

// A bandwidth wrapper can forward one frame while waiting for credit for
// another. Its underlying TCP socket is still usable for directional EOF.
type pacedRelayWriteProbe struct {
	net.Conn
	credit <-chan struct{}
}

func (c pacedRelayWriteProbe) UnderlyingConn() net.Conn { return c.Conn }

func (c pacedRelayWriteProbe) Write(p []byte) (int, error) {
	if len(p) > relayBufferSize/2 {
		<-c.credit
	}
	return c.Conn.Write(p)
}

func TestWSMuxRelayDoesNotBatchWritesThroughPacingWrapper(t *testing.T) {
	send, receive := muxRelaySource(t, 2)
	destination, peer := muxTCPDestination(t)
	payload := bytes.Repeat([]byte("abcd"), relayBufferSize/4)
	if _, err := send.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := send.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	credit := make(chan struct{})
	writes := make(chan int, 2)
	done := make(chan error, 1)
	buffer := newMuxRelayCopyBuffer(NewMuxRelayBufferBudget(2))
	buffer.replaceMuxBuffer(relayBufferSize, true)
	paced := pacedRelayWriteProbe{destination, credit}
	go func() {
		defer buffer.release()
		_, err := copyBuffered(metrics.CountedConn(receive), relayWriteProbe{paced, writes}, &buffer, quietLogger(), nil, 0, false)
		done <- err
	}()
	defer func() {
		close(credit)
		destination.Close()
		<-done
	}()
	if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(peer, got); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("paced relay did not deliver the two individual writes: %v", err)
	}
	if first, second := <-writes, <-writes; first != len(payload)/2 || second != len(payload)/2 {
		t.Fatalf("paced writes = %d, %d; want two %d-byte writes", first, second, len(payload)/2)
	}
}

type blockedRelayWrite struct {
	net.Conn
	started chan int
	failed  <-chan struct{}
}

func (c blockedRelayWrite) UnderlyingConn() net.Conn { return c.Conn }

func (c blockedRelayWrite) PreservesWriteBatching() {}

func (c blockedRelayWrite) Write(p []byte) (int, error) {
	c.started <- len(p)
	<-c.failed
	return 0, net.ErrClosed
}

func TestWSMuxRelayCoalescedReadReturnsCreditBeforeBlockedWrite(t *testing.T) {
	send, receive := muxRelaySource(t, 2)
	destination, _ := muxTCPDestination(t)
	// The attempted third frame ensures the receiver has queued the first two.
	if _, err := send.Write(make([]byte, 3*32768)); err != nil {
		t.Fatal(err)
	}
	buffer := newMuxRelayCopyBuffer(NewMuxRelayBufferBudget(2))
	buffer.replaceMuxBuffer(relayBufferSize, true)
	started := make(chan int, 1)
	failed := make(chan struct{})
	done := make(chan bool, 1)
	go func() {
		defer buffer.release()
		reusable, _ := copyBuffered(metrics.CountedConn(receive), blockedRelayWrite{destination, started, failed}, &buffer, quietLogger(), nil, 0, false)
		done <- reusable
	}()
	defer func() {
		close(failed)
		send.Close()
		if <-done {
			t.Error("failed destination write returned success")
		}
	}()
	select {
	case n := <-started:
		if n != relayBufferSize {
			t.Fatalf("first blocked write = %d bytes; want %d", n, relayBufferSize)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("relay did not reach the blocked write")
	}
	send.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := send.Write(make([]byte, 1<<20)); err != nil {
		t.Fatalf("sender could not use the advertised window while the destination was blocked: %v", err)
	}
}

func BenchmarkMuxToTCPRelay(b *testing.B) {
	for _, version := range []int{1, 2} {
		b.Run(fmt.Sprint(version), func(b *testing.B) {
			send, receive := muxRelaySource(b, version)
			destination, peer := muxTCPDestination(b)
			body := make([]byte, 64<<10)
			done := make(chan struct{})
			go func() {
				defer close(done)
				transferData(metrics.CountedConn(receive), destination, quietLogger(), nil, 0, false)
			}()
			type result struct {
				n   int64
				err error
			}
			drained := make(chan result, 1)
			go func() { n, err := io.Copy(io.Discard, peer); drained <- result{n, err} }()
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := send.Write(body); err != nil {
					b.Fatal(err)
				}
			}
			send.Close()
			<-done
			got := <-drained
			b.StopTimer()
			if got.err != nil || got.n != int64(b.N)*int64(len(body)) {
				b.Fatalf("drained %d bytes: %v", got.n, got.err)
			}
		})
	}
}
