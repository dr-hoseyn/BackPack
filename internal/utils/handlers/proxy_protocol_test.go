package handlers

import (
	"bytes"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"testing"
)

type proxyHeaderTestConn struct {
	net.Conn
	src, dst net.Addr
	write    func([]byte) (int, error)
}

func (c *proxyHeaderTestConn) RemoteAddr() net.Addr        { return c.src }
func (c *proxyHeaderTestConn) LocalAddr() net.Addr         { return c.dst }
func (c *proxyHeaderTestConn) Write(p []byte) (int, error) { return c.write(p) }

func proxyHeaderTestAddress(ip string, port int) *net.TCPAddr {
	return &net.TCPAddr{IP: net.ParseIP(ip), Port: port}
}

func TestProxyProtocolV2PreservesSourceAndListenerAddresses(t *testing.T) {
	const signature = "0d0a0d0a000d0a515549540a"
	for _, tt := range []struct {
		name, src, dst, payload string
	}{
		{"IPv4", "192.0.2.1", "198.51.100.2", "2111000cc0000201c6336402123401bb"},
		{"IPv6", "2001:db8::1", "2001:db8::2", "2121002420010db800000000000000000000000120010db8000000000000000000000002123401bb"},
		{"mixed", "192.0.2.1", "2001:db8::2", "2121002400000000000000000000ffffc000020120010db8000000000000000000000002123401bb"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			src := &proxyHeaderTestConn{src: proxyHeaderTestAddress(tt.src, 0x1234), dst: proxyHeaderTestAddress(tt.dst, 443)}
			want, err := hex.DecodeString(signature + tt.payload)
			if err != nil {
				t.Fatal(err)
			}
			var got bytes.Buffer
			if err := WriteProxyProtocol(src, &proxyHeaderTestConn{write: got.Write}); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Bytes(), want) {
				t.Fatalf("header = %x, want %x", got.Bytes(), want)
			}
		})
	}
}

func TestProxyProtocolV2RejectsAShortHeaderWrite(t *testing.T) {
	src := &proxyHeaderTestConn{src: proxyHeaderTestAddress("192.0.2.1", 1234), dst: proxyHeaderTestAddress("198.51.100.2", 443)}
	dst := &proxyHeaderTestConn{write: func(p []byte) (int, error) { return len(p) - 1, nil }}
	if err := WriteProxyProtocol(src, dst); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("incomplete header returned %v, want %v", err, io.ErrShortWrite)
	}
}

func BenchmarkProxyProtocolV2Writer(b *testing.B) {
	src := &proxyHeaderTestConn{src: proxyHeaderTestAddress("192.0.2.1", 1234), dst: proxyHeaderTestAddress("198.51.100.2", 443)}
	dst := &proxyHeaderTestConn{write: func(p []byte) (int, error) { return len(p), nil }}
	b.ReportAllocs()
	for b.Loop() {
		if err := WriteProxyProtocol(src, dst); err != nil {
			b.Fatal(err)
		}
	}
}
