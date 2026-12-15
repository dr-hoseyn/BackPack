//go:build linux

package network

import (
	"fmt"
	"net"
	"net/netip"
	"syscall"

	"golang.org/x/sys/unix"
)

const wssMuxLoopbackWindow = 16 << 10

// MuxTCPBufferSizes reads SO_RCVBUF and SO_SNDBUF, in that order, from
// the socket underneath the WebSocket, TLS and record wrappers.
func MuxTCPBufferSizes(conn net.Conn) ([2]int, error) {
	var sizes [2]int
	socket := tcpMuxPressureConn(conn)
	tcp, ok := socket.(*net.TCPConn)
	if !ok {
		return sizes, fmt.Errorf("expected TCP socket under %T, got %T", conn, socket)
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return sizes, err
	}
	var optionErr error
	if err := raw.Control(func(fd uintptr) {
		for i, opt := range [...]int{unix.SO_RCVBUF, unix.SO_SNDBUF} {
			sizes[i], optionErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, opt)
			if optionErr != nil {
				return
			}
		}
	}); err != nil {
		return sizes, err
	}
	return sizes, optionErr
}

// WSMuxLoopbackReceiver returns a handle for restoring the dial-time
// receive window without pinning socket buffers. RawConn.Control acquires
// the descriptor for each use, including when a close races the relay.
func WSMuxLoopbackReceiver(c *net.TCPConn) syscall.RawConn {
	if PinTCPBuffers() {
		return nil
	}
	peer, ok := c.RemoteAddr().(*net.TCPAddr)
	if !ok || !peer.IP.IsLoopback() {
		return nil
	}
	raw, err := c.SyscallConn()
	if err != nil {
		return nil
	}
	return raw
}

// RefreshWSMuxLoopbackWindow reapplies the clamp Linux may have raised
// when growing the receive queue. The queued bytes remain readable.
func RefreshWSMuxLoopbackWindow(raw syscall.RawConn) {
	_ = raw.Control(func(fd uintptr) {
		_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_WINDOW_CLAMP, wssMuxLoopbackWindow)
	})
}

func configureWSMuxLoopback(fd uintptr, address string) {
	target, err := netip.ParseAddrPort(address)
	if err != nil || !target.Addr().Unmap().IsLoopback() {
		return
	}
	// Set the initial advertised window before connect. A fast local
	// sender can otherwise queue megabytes before the relay encounters
	// WAN backpressure, then wait for a large fraction to drain before
	// its next write wakes up. Leave socket buffers under kernel control.
	if !PinTCPBuffers() {
		// On a 64 KiB loopback MTU the peer can start with a multi-MiB
		// send buffer even with the smaller window. Advertise ordinary
		// Ethernet-sized segments. An explicit dial MSS is applied later.
		_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_MAXSEG, 1460)
		_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_WINDOW_CLAMP, wssMuxLoopbackWindow)
	}
	// Recent Linux kernels use a unit stride with IP_LOCAL_PORT_RANGE set. With a
	// nonzero socket range covering all usable ports, the namespace range
	// and its reservations still apply. Older kernels keep their default.
	allPorts := uint32(65535)<<16 | 1
	_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_LOCAL_PORT_RANGE, int(allPorts))
}

// setCongestion asks the kernel to run this socket under the named congestion
// control algorithm.
//
// The Optimize step already sets BBR system-wide, but that can silently not be
// in effect: the sysctl fails on a kernel without the bbr module, a container
// may not permit it, an operator may never have run Optimize, and a reboot or
// another tool can put it back to cubic. Setting it per socket makes the
// tunnel's own connections use BBR whatever the system default happens to be.
//
// Best effort by design: a kernel that does not have the algorithm returns an
// error, and the connection is perfectly usable on whatever it falls back to —
// so the error is deliberately not propagated.
func setCongestion(fd uintptr, algo string) {
	_ = unix.SetsockoptString(int(fd), unix.IPPROTO_TCP, unix.TCP_CONGESTION, algo)
}
