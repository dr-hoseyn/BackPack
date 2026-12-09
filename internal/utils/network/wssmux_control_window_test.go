package network

import (
	"bytes"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/xtaci/smux"
)

// Hold one frame after it reaches the physical writer, while the independent
// read direction keeps delivering frames on the same TLS WebSocket.
type wssMuxPausedWriter struct {
	net.Conn
	entered chan struct{}
	release chan struct{}
	pause   bool
}

func (w *wssMuxPausedWriter) WriteBuffers(v [][]byte) (int, error) {
	if w.pause && len(v[0]) == smuxHeaderSize && v[0][1] == 2 {
		w.pause = false
		close(w.entered)
		<-w.release
	}
	return w.Conn.(muxVectorWriter).WriteBuffers(v)
}

func TestWSSMuxDeliversIncomingDataWhileCreditWriterIsBlocked(t *testing.T) {
	t.Run("first read", func(t *testing.T) {
		testWSSMuxIncomingDataWhileCreditWriterIsBlocked(t, false)
	})
	t.Run("established stream", func(t *testing.T) {
		testWSSMuxIncomingDataWhileCreditWriterIsBlocked(t, true)
	})
}

func testWSSMuxIncomingDataWhileCreditWriterIsBlocked(t *testing.T, established bool) {
	t.Helper()
	const streamWindow = 64 << 10
	server, client, _ := announcementPair(t, true, true)
	outgoing := &wssMuxPausedWriter{
		Conn: WSMuxStream(server), entered: make(chan struct{}), release: make(chan struct{}), pause: true,
	}
	cfg := WSMuxSessionConfig(2, MuxSettings{
		MaxFrameSize: 16 << 10, MaxStreamBuffer: streamWindow, MaxReceiveBuffer: 256 << 10,
	}, true)
	cfg.KeepAliveDisabled = true
	a, err := smux.Client(outgoing, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := smux.Server(WSMuxStream(client), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	unblock := sync.OnceFunc(func() { close(outgoing.release) })
	defer unblock()
	deadline := time.Now().Add(5 * time.Second)
	_ = a.SetDeadline(deadline)
	_ = b.SetDeadline(deadline)
	open := func() (*smux.Stream, *smux.Stream) {
		t.Helper()
		out, err := a.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		in, err := b.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		_ = out.SetDeadline(deadline)
		_ = in.SetDeadline(deadline)
		return out, in
	}
	bulkA, bulkB := open()
	probeA, probeB := open()
	if established {
		// Advertise the window while the writer is available, then consume
		// just under the next update threshold on the same stream.
		for _, size := range []int{1, streamWindow/2 - 1} {
			prefix := bytes.Repeat([]byte{0x2a}, size)
			if _, err := probeB.Write(prefix); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, size)
			if _, err := io.ReadFull(probeA, got); err != nil || !bytes.Equal(got, prefix) {
				t.Fatalf("established stream payload: %v", err)
			}
		}
	}
	bulk := bytes.Repeat([]byte{0x42}, 12<<10)
	bulkDone := make(chan error, 1)
	go func() {
		_, err := bulkA.Write(bulk)
		bulkDone <- err
	}()
	select {
	case <-outgoing.entered:
	case <-time.After(time.Second):
		t.Fatal("bulk frame did not reach the carrier")
	}

	// This read either advertises the initial window or crosses the next
	// update threshold. Its UPD must not hold incoming bytes behind bulk.
	probe := []byte("interactive bytes on the reverse direction")
	if _, err := probeB.Write(probe); err != nil {
		t.Fatal(err)
	}
	const readBudget = 250 * time.Millisecond
	start := time.Now()
	_ = probeA.SetReadDeadline(start.Add(readBudget))
	got := make([]byte, len(probe))
	n, err := probeA.ReadCoalesced(got)
	elapsed := time.Since(start)
	if err != nil || n != len(probe) || !bytes.Equal(got, probe) || elapsed >= readBudget {
		t.Errorf("incoming probe after %v with carrier write held: %d bytes, %v", elapsed, n, err)
	} else {
		t.Logf("delivered inbound probe in %v with the outbound writer held", elapsed)
	}
	unblock()

	if err := <-bulkDone; err != nil {
		t.Fatal(err)
	}
	got = make([]byte, len(bulk))
	if _, err := io.ReadFull(bulkB, got); err != nil || !bytes.Equal(got, bulk) {
		t.Fatalf("bulk payload after recovery: %v", err)
	}
	// Go beyond the sender's 256 KiB initial credit. Delivery requires
	// additional updates after the queued initial update reaches the peer.
	_ = probeA.SetReadDeadline(time.Now().Add(3 * time.Second))
	tail := bytes.Repeat([]byte{0x73}, 320<<10)
	tailDone := make(chan error, 1)
	go func() {
		_, err := probeB.Write(tail)
		tailDone <- err
	}()
	got = make([]byte, len(tail))
	if _, err := io.ReadFull(probeA, got); err != nil || !bytes.Equal(got, tail) {
		t.Fatalf("incoming payload after recovery: %v", err)
	}
	if err := <-tailDone; err != nil {
		t.Fatal(err)
	}
}

func TestWSMuxWindowUpdatesCrossFullReceiveBudget(t *testing.T) {
	const capacity = 512 << 10
	cfg := WSMuxSessionConfig(2, MuxSettings{
		MaxFrameSize: 16 << 10, MaxReceiveBuffer: capacity, MaxStreamBuffer: capacity,
	}, true)
	cfg.KeepAliveDisabled = true
	server, client, _ := announcementPair(t, true, true)
	a, err := smux.Client(WSMuxStream(server), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	b, err := smux.Server(WSMuxStream(client), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	open := func() (*smux.Stream, *smux.Stream) {
		t.Helper()
		x, err := a.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		y, err := b.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		if err := x.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := y.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		return x, y
	}
	slowA, slowB := open()
	fastA, fastB := open()
	if _, err := slowB.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	var one [1]byte
	if _, err := io.ReadFull(slowA, one[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := slowB.Write(make([]byte, capacity)); err != nil {
		t.Fatal(err)
	}

	// A's receive budget is exhausted by the slow stream. Its unrelated
	// outgoing write still needs v2 credit updates from B beyond startup.
	want := bytes.Repeat([]byte{0x6a}, 384<<10)
	got := make([]byte, len(want))
	done := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(fastB, got)
		done <- err
	}()
	if n, err := fastA.Write(want); err != nil || n != len(want) {
		t.Fatalf("outgoing write with exhausted receive budget: %d bytes: %v", n, err)
	}
	if err := <-done; err != nil || !bytes.Equal(got, want) {
		t.Fatalf("outgoing payload: %v", err)
	}
}
