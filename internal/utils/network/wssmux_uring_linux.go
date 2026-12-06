//go:build linux && (amd64 || arm64)

package network

import (
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	iouring "github.com/y001j/iouring-go"
	uringabi "github.com/y001j/iouring-go/syscall"
	"golang.org/x/sys/unix"
)

const (
	wssMuxUringEnv     = "BP_WSSMUX_IO_URING"
	wssMuxUringEntries = 256
)

var (
	wssMuxUring = sync.OnceValues(newWSMuxUring)
	wssMuxMixed atomic.Uint64
	wssMuxStats struct {
		netpoll, uring, closed, submitted, completed atomic.Uint64
	}
)

// WSMuxIOUringStats counts direct client data sockets and ring operations.
// Close releases the duplicated descriptor after its last completion.
type WSMuxIOUringStats struct {
	Netpoll, Uring, Closed, Submitted, Completed uint64
}

func WSMuxIOUringSnapshot() WSMuxIOUringStats {
	return WSMuxIOUringStats{
		Netpoll:   wssMuxStats.netpoll.Load(),
		Uring:     wssMuxStats.uring.Load(),
		Closed:    wssMuxStats.closed.Load(),
		Submitted: wssMuxStats.submitted.Load(),
		Completed: wssMuxStats.completed.Load(),
	}
}

type wssMuxRing struct {
	*iouring.Loop
	slots chan struct{}
}

func newWSMuxUring() (*wssMuxRing, error) {
	// Check enter before setup since seccomp can reject the two independently.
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
	// Leave room for the loop wake-up request even at maximum concurrency.
	return &wssMuxRing{Loop: ring, slots: make(chan struct{}, wssMuxUringEntries-1)}, nil
}

func wrapWSMuxDataSocket(conn net.Conn) (wrapped net.Conn) {
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return conn
	}
	defer func() {
		if wrapped == tcp {
			wssMuxStats.netpoll.Add(1)
		}
	}()
	switch os.Getenv(wssMuxUringEnv) {
	case "1":
	case "mixed":
		if wssMuxMixed.Add(1)%2 == 0 {
			return conn
		}
	default:
		return conn
	}
	ring, err := wssMuxUring()
	if err != nil {
		return conn
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return conn
	}
	// RawConn protects its borrowed FD only during Control. Own a duplicate
	// so ring submission and completion never execute inside the callback.
	var fd int
	var dupErr error
	if err := raw.Control(func(borrowed uintptr) {
		fd, dupErr = unix.FcntlInt(borrowed, unix.F_DUPFD_CLOEXEC, 0)
	}); err != nil || dupErr != nil {
		return conn
	}
	wssMuxStats.uring.Add(1)
	return &wssMuxUringConn{
		Conn: tcp,
		fd:   fd,
		ring: ring,
		read: wssMuxUringDirection{done: make(chan int32, 1)},
		send: wssMuxUringDirection{done: make(chan int32, 1)},
	}
}

type wssMuxUringDirection struct {
	mu   sync.Mutex
	done chan int32
}

type wssMuxUringConn struct {
	net.Conn
	ring       *wssMuxRing
	read, send wssMuxUringDirection

	fdMu sync.RWMutex // The duplicate cannot close or be reused before its CQE.
	fd   int

	deadlineMu                  sync.Mutex
	readDeadline, writeDeadline time.Time
}

var _ net.Conn = (*wssMuxUringConn)(nil)

func (c *wssMuxUringConn) UnderlyingConn() net.Conn { return c.Conn }

func (c *wssMuxUringConn) Read(p []byte) (int, error) {
	c.read.mu.Lock()
	defer c.read.mu.Unlock()
	if len(p) == 0 {
		return c.Conn.Read(p)
	}
	n, err := c.transfer(p, false)
	switch {
	case err == unix.EAGAIN || err == unix.EINTR:
		// The standard TCP operation handles readiness and mutable deadlines
		// together, including events that arrived after the negative CQE.
		return c.Conn.Read(p)
	case n == 0 && err == nil:
		return 0, io.EOF
	default:
		return n, err
	}
}

func (c *wssMuxUringConn) Write(p []byte) (int, error) {
	c.send.mu.Lock()
	defer c.send.mu.Unlock()
	if len(p) == 0 {
		return c.Conn.Write(p)
	}
	n, err := c.transfer(p, true)
	if err != nil && err != unix.EAGAIN && err != unix.EINTR {
		return n, err
	}
	if n == len(p) {
		return n, nil
	}
	added, err := c.Conn.Write(p[n:])
	return n + added, err
}

func (c *wssMuxUringConn) Close() error {
	c.fdMu.Lock()
	defer c.fdMu.Unlock()
	if c.fd < 0 {
		return net.ErrClosed
	}
	// Once the last nonblocking request exits, closing the duplicate first
	// leaves the Go connection to shut down the socket and wake its waiters.
	_ = unix.Close(c.fd)
	c.fd = -1
	err := c.Conn.Close()
	wssMuxStats.closed.Add(1)
	return err
}

func (c *wssMuxUringConn) SetDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.readDeadline, c.writeDeadline = t, t
	return c.Conn.SetDeadline(t)
}

func (c *wssMuxUringConn) SetReadDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.readDeadline = t
	return c.Conn.SetReadDeadline(t)
}

func (c *wssMuxUringConn) SetWriteDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.writeDeadline = t
	return c.Conn.SetWriteDeadline(t)
}

func (c *wssMuxUringConn) transfer(p []byte, write bool) (int, error) {
	select {
	case c.ring.slots <- struct{}{}:
		defer func() { <-c.ring.slots }()
	default:
		// Keep Close and deadlines responsive when other sockets fill the ring.
		return 0, unix.EAGAIN
	}
	c.fdMu.RLock()
	defer c.fdMu.RUnlock()
	if c.fd < 0 {
		return 0, net.ErrClosed
	}

	c.deadlineMu.Lock()
	deadline, done := c.readDeadline, c.read.done
	if write {
		deadline, done = c.writeDeadline, c.send.done
	}
	c.deadlineMu.Unlock()
	if !deadline.IsZero() && !time.Now().Before(deadline) {
		return 0, os.ErrDeadlineExceeded
	}

	p = p[:min(len(p), 1<<30)]
	var pin runtime.Pinner
	pin.Pin(unsafe.SliceData(p))
	defer pin.Unpin()
	err := c.ring.Post(func() {
		wssMuxStats.submitted.Add(1)
		complete := func(result int32, _ uint32) {
			wssMuxStats.completed.Add(1)
			done <- result
		}
		if write {
			c.ring.Send(c.fd, p, unix.MSG_DONTWAIT|unix.MSG_NOSIGNAL, complete)
		} else {
			c.ring.Recv(c.fd, p, unix.MSG_DONTWAIT, complete)
		}
	})
	if err != nil {
		// Post rejected the request before it reached the ring.
		return 0, unix.EAGAIN
	}
	result := <-done
	if result < 0 {
		return 0, unix.Errno(-result)
	}
	return int(result), nil
}
