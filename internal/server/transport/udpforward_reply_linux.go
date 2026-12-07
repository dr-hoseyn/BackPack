//go:build linux

package transport

import (
	"encoding/binary"
	"net"
	"net/netip"

	"golang.org/x/sys/unix"
)

func enableUDPReplyPaths(conn *net.UDPConn) ([]byte, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return nil, err
	}
	var optionErr error
	if err := raw.Control(func(fd uintptr) { optionErr = enablePktInfo(int(fd)) }); err != nil {
		return nil, err
	}
	if optionErr != nil {
		return nil, optionErr
	}
	// Linux can send both messages for a mapped IPv4 address on a dual-stack socket.
	return make([]byte, unix.CmsgSpace(unix.SizeofInet4Pktinfo)+unix.CmsgSpace(unix.SizeofInet6Pktinfo)), nil
}

func enablePktInfo(fd int) error {
	address, err := unix.Getsockname(fd)
	if err != nil {
		return err
	}
	if _, ipv6 := address.(*unix.SockaddrInet6); ipv6 {
		if err := unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_RECVPKTINFO, 1); err != nil {
			return err
		}
		only, err := unix.GetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_V6ONLY)
		if err != nil || only != 0 {
			return err
		}
	}
	return unix.SetsockoptInt(fd, unix.IPPROTO_IP, unix.IP_PKTINFO, 1)
}

func parseUDPReplyPath(control []byte, ipv4 bool) udpReplyPath {
	for len(control) != 0 {
		header, data, remaining, err := unix.ParseOneSocketControlMessage(control)
		if err != nil {
			break
		}
		control = remaining
		if ipv4 && header.Level == unix.IPPROTO_IP && header.Type == unix.IP_PKTINFO && len(data) >= unix.SizeofInet4Pktinfo {
			// ipi_spec_dst is the kernel's local address, including a usable
			// source for datagrams delivered to a broadcast address.
			source := netip.AddrFrom4([4]byte(data[4:8]))
			if !source.IsUnspecified() {
				return udpReplyPath{source: source}
			}
		}
		if !ipv4 && header.Level == unix.IPPROTO_IPV6 && header.Type == unix.IPV6_PKTINFO && len(data) >= unix.SizeofInet6Pktinfo {
			source := netip.AddrFrom16([16]byte(data[:16]))
			if source.IsUnspecified() || source.IsMulticast() {
				break // let the kernel choose a unicast source
			}
			path := udpReplyPath{source: source}
			if source.IsLinkLocalUnicast() {
				path.ifIndex = binary.NativeEndian.Uint32(data[16:20])
			}
			return path
		}
	}
	return udpReplyPath{}
}

func (path udpReplyPath) controlMessage() []byte {
	switch {
	case path.source.Is4():
		return unix.PktInfo4(&unix.Inet4Pktinfo{Spec_dst: path.source.As4()})
	case path.source.Is6():
		return unix.PktInfo6(&unix.Inet6Pktinfo{Addr: path.source.As16(), Ifindex: path.ifIndex})
	default:
		return nil
	}
}
