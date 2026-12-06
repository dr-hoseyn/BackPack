//go:build linux && (amd64 || arm64)

package network

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestWSSMuxIOUringPressure(t *testing.T) {
	if os.Getenv("BP_TEST_URING_PRESSURE") != "1" {
		t.Skip("set BP_TEST_URING_PRESSURE=1 for 2,048 concurrent TCP connections")
	}
	requireWSMuxUring(t)

	const count = 2048
	// Warm the runtime and TCP poller before measuring retained resources.
	runWSMuxIOUringPressure(t, 16)
	before := WSMuxIOUringSnapshot()
	baselineFDs, baselineGoroutines, baselineHeap := uringPressureResources(t)
	for round := 1; round <= 3; round++ {
		runWSMuxIOUringPressure(t, count)
		after := WSMuxIOUringSnapshot()
		if opened, closed := after.Uring-before.Uring, after.Closed-before.Closed; opened != uint64(count*round) || closed != opened {
			t.Fatalf("round %d: io_uring connections opened=%d closed=%d", round, opened, closed)
		}
		if submitted, completed := after.Submitted-before.Submitted, after.Completed-before.Completed; submitted == 0 || submitted != completed {
			t.Fatalf("round %d: ring operations submitted=%d completed=%d", round, submitted, completed)
		}
		fds, goroutines, heap := uringPressureResources(t)
		t.Logf("URING_PRESSURE round=%d sockets=%d submitted=%d completed=%d fd=%d goroutines=%d heap_bytes=%d",
			round, count, after.Submitted-before.Submitted, after.Completed-before.Completed, fds, goroutines, heap)
		if fds > baselineFDs+8 || goroutines > baselineGoroutines+16 || heap > baselineHeap+(8<<20) {
			t.Errorf("round %d: retained resources (fd %d -> %d, goroutines %d -> %d, heap %d -> %d)",
				round, baselineFDs, fds, baselineGoroutines, goroutines, baselineHeap, heap)
		}
	}
}

func uringPressureResources(t *testing.T) (int, int, uint64) {
	t.Helper()
	runtime.GC()
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	return len(fds), runtime.NumGoroutine(), mem.HeapAlloc
}

func runWSMuxIOUringPressure(t *testing.T, count int) {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	type pair struct {
		conn *wssMuxUringConn
		peer net.Conn
	}
	pairs := make([]pair, 0, count)
	defer func() {
		for _, p := range pairs {
			p.conn.Close()
			p.peer.Close()
		}
	}()
	for i := range count {
		conn, err := net.DialTimeout("tcp4", listener.Addr().String(), 5*time.Second)
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		peer, err := listener.AcceptTCP()
		if err != nil {
			conn.Close()
			t.Fatal(err)
		}
		wrapped, ok := wrapWSMuxDataSocket(conn).(*wssMuxUringConn)
		if !ok {
			conn.Close()
			peer.Close()
			t.Fatalf("socket %d did not use io_uring", i)
		}
		pairs = append(pairs, pair{wrapped, peer})
	}

	var group sync.WaitGroup
	payload := bytes.Repeat([]byte{0x69}, 1024)
	start := make(chan struct{})
	verify := func(c net.Conn, i int) {
		var got [1024]byte
		if _, err := io.ReadFull(c, got[:]); err != nil || !bytes.Equal(got[:], payload) {
			t.Errorf("socket %d verified read: %v equal=%t", i, err, bytes.Equal(got[:], payload))
		}
	}
	limit := time.Now().Add(30 * time.Second)
	for _, p := range pairs {
		if err := p.conn.SetDeadline(limit); err != nil {
			t.Fatal(err)
		}
		if err := p.peer.SetDeadline(limit); err != nil {
			t.Fatal(err)
		}
	}
	for i, p := range pairs {
		group.Go(func() {
			<-start
			verify(p.conn, i)
		})
		group.Go(func() {
			<-start
			if n, err := p.conn.Write(payload); n != len(payload) || err != nil {
				t.Errorf("socket %d verified write: %d bytes, %v", i, n, err)
			}
		})
		group.Go(func() {
			<-start
			if n, err := p.peer.Write(payload); n != len(payload) || err != nil {
				t.Errorf("peer %d verified write: %d bytes, %v", i, n, err)
			}
			verify(p.peer, i)
		})
	}
	close(start)
	group.Wait()
	if t.Failed() {
		return
	}

	var started sync.WaitGroup
	backpressured := pairs[:min(128, count)]
	for _, p := range backpressured {
		if err := p.conn.UnderlyingConn().(*net.TCPConn).SetWriteBuffer(4096); err != nil {
			t.Fatal(err)
		}
	}
	started.Add(count + len(backpressured))
	large := make([]byte, 4<<20)
	for i, p := range backpressured {
		group.Go(func() {
			started.Done()
			n, err := p.conn.Write(large)
			want := net.ErrClosed
			if i%2 == 0 {
				want = os.ErrDeadlineExceeded
			}
			if n >= len(large) || !errors.Is(err, want) {
				t.Errorf("socket %d aborted write = (%d, %v), want %v", i, n, err, want)
			}
		})
	}
	for i, p := range pairs {
		group.Go(func() {
			started.Done()
			var b [1]byte
			n, err := p.conn.Read(b[:])
			want := net.ErrClosed
			if i%2 == 0 {
				want = os.ErrDeadlineExceeded
			}
			if n != 0 || !errors.Is(err, want) {
				t.Errorf("socket %d aborted read = (%d, %v), want %v", i, n, err, want)
			}
		})
	}
	started.Wait()
	for i, p := range pairs {
		group.Go(func() {
			var err error
			if i%2 == 0 {
				err = p.conn.SetDeadline(time.Now())
			} else {
				err = p.conn.Close()
			}
			if err != nil {
				t.Errorf("socket %d interrupt: %v", i, err)
			}
		})
	}
	group.Wait()
}
