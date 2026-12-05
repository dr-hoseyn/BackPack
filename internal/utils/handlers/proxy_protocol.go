package handlers

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
)

const proxyProtocolV2FixedSize = 16

// MaxProxyProtocolV2HeaderSize includes the fixed header and both TCP endpoints.
const MaxProxyProtocolV2HeaderSize = proxyProtocolV2FixedSize + 2*net.IPv6len + 4

// AppendProxyProtocolV2 appends the TCP connection's PROXY v2 header.
func AppendProxyProtocolV2(buf []byte, from net.Conn) ([]byte, error) {
	// Add Proxy Protocol v2 header to the connection.
	//
	// src is the real client; dst is the address that client connected to —
	// the tunnel's own forwarded listener, i.e. from.LocalAddr(). It is NOT
	// to.RemoteAddr(): that is the next hop across the tunnel, which is both
	// the wrong thing to advertise and, on the datagram transports (KCP/UDP),
	// a *net.UDPAddr — the cast failed, WriteProxyProtocol returned an error,
	// and every forwarded connection over KCP was dropped before a byte moved.
	// from.LocalAddr() is the accepted listener socket, always a TCP address.
	srcAddr, ok := from.RemoteAddr().(*net.TCPAddr)
	if !ok || srcAddr == nil {
		return buf, fmt.Errorf("source connection address is not a TCP address")
	}
	dstAddr, ok := from.LocalAddr().(*net.TCPAddr)
	if !ok || dstAddr == nil {
		return buf, fmt.Errorf("destination connection address is not a TCP address")
	}

	src, dst := srcAddr.IP.To4(), dstAddr.IP.To4()
	family := byte(0x11) // IPv4 over TCP
	if src == nil || dst == nil {
		src, dst = srcAddr.IP.To16(), dstAddr.IP.To16()
		if src == nil || dst == nil {
			return buf, fmt.Errorf("failed to build Proxy Protocol v2 header: invalid IP address")
		}
		family = 0x21 // IPv6 over TCP, including IPv4-mapped addresses
	}

	addressSize := len(src) + len(dst) + 4
	start := len(buf)
	buf = append(buf, make([]byte, proxyProtocolV2FixedSize+addressSize)...)
	header := buf[start:]
	copy(header, "\r\n\r\n\x00\r\nQUIT\n")
	header[12] = 0x21 // version 2, PROXY command
	header[13] = family
	binary.BigEndian.PutUint16(header[14:], uint16(addressSize))
	pos := proxyProtocolV2FixedSize + copy(header[proxyProtocolV2FixedSize:], src)
	pos += copy(header[pos:], dst)
	binary.BigEndian.PutUint16(header[pos:], uint16(srcAddr.Port))
	binary.BigEndian.PutUint16(header[pos+2:], uint16(dstAddr.Port))
	return buf, nil
}

func WriteProxyProtocol(from, to net.Conn) error {
	header, err := AppendProxyProtocolV2(nil, from)
	if err != nil {
		return err
	}
	n, err := to.Write(header)
	if err == nil && n != len(header) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return fmt.Errorf("failed to send Proxy Protocol v2 header: %w", err)
	}
	return nil
}
