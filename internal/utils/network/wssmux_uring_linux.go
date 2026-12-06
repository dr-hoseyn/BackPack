//go:build linux && (amd64 || arm64)

package network

import (
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"syscall"
	"unsafe"

	iouring "github.com/y001j/iouring-go"
	uringabi "github.com/y001j/iouring-go/syscall"
	"golang.org/x/sys/unix"
)

const wssMuxUringEnv = "BP_WSSMUX_IO_URING"

// Initialize one ring lazily for all eligible client data connections in this
// process. Cache setup failures as well so retries cannot keep creating rings.
var wssMuxUring = sync.OnceValues(newWSMuxUring)

const wssMuxUringEntries = 256

type wssMuxRing struct {
	*iouring.Loop
	slots chan struct{}
}

func newWSMuxUring() (*wssMuxRing, error) {
	// A sandbox can permit setup while denying enter. Check both before
	// installing a connection whose operations need a completion from the ring.
	_, _, errno := unix.Syscall6(unix.SYS_IO_URING_ENTER, ^uintptr(0), 0, 0, 0, 0, 0)
	if errno != unix.EBADF {
		return nil, fmt.Errorf("io_uring_enter probe: %v", errno)
	}
	ring, err := iouring.NewLoop(iouring.LoopConfig{Entries: wssMuxUringEntries})
	if err != nil {
		return nil, err
	}
	const required = uringabi.IORING_FEAT_NODROP | uringabi.IORING_FEAT_FAST_POLL
	if ring.Features()&required != required {
		ring.Close()
		return nil, fmt.Errorf("io_uring requires NODROP and FAST_POLL")
	}
	// Leave room for the loop's wake-up request while bounding submissions
	// across all connections. Each operation releases its slot at completion.
	return &wssMuxRing{Loop: ring, slots: make(chan struct{}, wssMuxUringEntries-1)}, nil
}

func wrapWSMuxDataSocket(conn net.Conn) net.Conn {
	tcp, ok := conn.(*net.TCPConn)
	if !ok || os.Getenv(wssMuxUringEnv) != "1" {
		return conn
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return conn
	}
	ring, err := wssMuxUring()
	if err != nil {
		return conn
	}
	return &wssMuxUringConn{
		Conn: tcp,
		raw:  raw,
		ring: ring,
		recv: make(chan int32, 1),
		send: make(chan int32, 1),
	}
}

type wssMuxUringConn struct {
	net.Conn
	raw        syscall.RawConn
	ring       *wssMuxRing
	recv, send chan int32 // RawConn serializes operations in each direction.
}

var _ net.Conn = (*wssMuxUringConn)(nil)

// Preserve the actual TCP handle for transport statistics and socket tuning.
func (c *wssMuxUringConn) UnderlyingConn() net.Conn { return c.Conn }

func (c *wssMuxUringConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return c.Conn.Read(p)
	}
	var n int
	var readErr error
	err := c.raw.Read(func(fd uintptr) bool {
		n, readErr = c.transfer(int(fd), p, false)
		return readErr != unix.EAGAIN
	})
	if err != nil {
		return 0, err
	}
	if n == 0 && readErr == nil {
		return 0, io.EOF
	}
	return n, readErr
}

func (c *wssMuxUringConn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return c.Conn.Write(p)
	}
	var written int
	var writeErr error
	err := c.raw.Write(func(fd uintptr) bool {
		for written < len(p) {
			n, err := c.transfer(int(fd), p[written:], true)
			written += n
			if err != nil {
				writeErr = err
				return err != unix.EAGAIN
			}
			if n == 0 {
				writeErr = io.ErrShortWrite
				return true
			}
		}
		writeErr = nil
		return true
	})
	if err != nil {
		return written, err
	}
	return written, writeErr
}

func (c *wssMuxUringConn) transfer(fd int, p []byte, write bool) (int, error) {
	// The callback runs with a Go FD reference held. Keep it until the CQE
	// arrives, and use nonblocking requests so a stalled peer cannot delay
	// Close or deadlines. Go's poller waits for readiness after EAGAIN.
	c.ring.slots <- struct{}{}
	defer func() { <-c.ring.slots }()
	p = p[:min(len(p), 1<<30)]
	var pin runtime.Pinner
	pin.Pin(unsafe.SliceData(p))
	defer pin.Unpin()

	done := c.recv
	if write {
		done = c.send
	}
	err := c.ring.Post(func() {
		complete := func(result int32, _ uint32) { done <- result }
		if write {
			c.ring.Send(fd, p, unix.MSG_DONTWAIT|unix.MSG_NOSIGNAL, complete)
		} else {
			c.ring.Recv(fd, p, unix.MSG_DONTWAIT, complete)
		}
	})
	if err != nil {
		return 0, err
	}
	result := <-done
	if result < 0 {
		return 0, unix.Errno(-result)
	}
	return int(result), nil
}
