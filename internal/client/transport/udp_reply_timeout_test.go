package transport

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/utils/network"
)

type udpReplyBenchBackend struct {
	net.Conn
	remaining int
	payload   []byte
}

func (c *udpReplyBenchBackend) SetReadDeadline(time.Time) error { return nil }
func (c *udpReplyBenchBackend) RemoteAddr() net.Addr            { return nil }

func (c *udpReplyBenchBackend) Read(p []byte) (int, error) {
	if c.remaining == 0 {
		return 0, io.EOF
	}
	c.remaining--
	return copy(p, c.payload), nil
}

type udpReplyBenchTunnel struct {
	net.Conn
	want  int
	count int
}

func (c *udpReplyBenchTunnel) SetWriteDeadline(time.Time) error { return nil }

func (c *udpReplyBenchTunnel) Write(p []byte) (int, error) {
	if len(p) != c.want+2 || int(binary.BigEndian.Uint16(p)) != c.want || p[len(p)-1] != 1 {
		return 0, fmt.Errorf("incorrect UDP frame of %d bytes", len(p))
	}
	c.count++
	return len(p), nil
}

func BenchmarkUDPBackendReplyFraming(b *testing.B) {
	for _, size := range []int{1200, 16384, 65000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			backend := &udpReplyBenchBackend{remaining: b.N, payload: make([]byte, size)}
			backend.payload[size-1] = 1
			tunnel := &udpReplyBenchTunnel{want: size}
			logger := silentLogger()
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			backendToTunnel(tunnel, backend, logger, time.Now(), new(atomic.Int64))
			b.StopTimer()
			if tunnel.count != b.N {
				b.Fatalf("wrote %d datagrams, want %d", tunnel.count, b.N)
			}
		})
	}
}

func TestUDPBackendReplyFramesPreservePacketBoundaries(t *testing.T) {
	listener, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	backend, err := net.DialUDP("udp4", nil, listener.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	user, stream := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		backendToTunnel(stream, backend, silentLogger(), time.Now(), new(atomic.Int64))
	}()
	defer func() {
		user.Close()
		backend.Close()
		<-done
	}()
	_ = user.SetReadDeadline(time.Now().Add(5 * time.Second))
	_ = listener.SetWriteDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, network.MaxDatagram)
	for idx, size := range []int{0, 1, 1200, 16384, 65000, 0, 7} {
		want := bytes.Repeat([]byte{byte(idx + 1)}, size)
		if _, err := listener.WriteToUDP(want, backend.LocalAddr().(*net.UDPAddr)); err != nil {
			t.Fatal(err)
		}
		n, err := network.ReadDatagram(user, buf)
		if err != nil || !bytes.Equal(buf[:n], want) {
			t.Fatalf("reply %d received %d/%d bytes, error %v", idx, n, size, err)
		}
	}
}

type udpReplyDeadlineConn struct {
	net.Conn
	limit chan time.Time
}

func (c udpReplyDeadlineConn) SetWriteDeadline(deadline time.Time) error {
	c.limit <- deadline
	// Keep the socket behavior while shortening the production timeout.
	return c.Conn.SetWriteDeadline(time.Now().Add(25 * time.Millisecond))
}

func TestUDPBackendReplyStopsWhenTunnelWriteStalls(t *testing.T) {
	backend, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	user, stream := net.Pipe()
	defer user.Close()
	replies := udpReplyDeadlineConn{Conn: stream, limit: make(chan time.Time, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		udpForwardContext(ctx, time.Second, replies, backend.LocalAddr().String(), silentLogger(), nil, 0, false)
	}()
	defer func() { cancel(); <-done }()

	_ = user.SetWriteDeadline(time.Now().Add(time.Second))
	if err := network.WriteDatagram(user, []byte("request")); err != nil {
		t.Fatal(err)
	}
	_ = backend.SetReadDeadline(time.Now().Add(time.Second))
	var request [32]byte
	n, from, err := backend.ReadFromUDP(request[:])
	if err != nil || string(request[:n]) != "request" {
		t.Fatalf("backend request = %q, %v", request[:n], err)
	}

	started := time.Now()
	if _, err := backend.WriteToUDP([]byte("reply"), from); err != nil {
		t.Fatal(err)
	}
	// The tunnel peer keeps its side open without reading the reply.
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("blocked reply kept the UDP relay open without a write deadline")
	}
	select {
	case deadline := <-replies.limit:
		if deadline.Sub(started) < udpBackendIdle || time.Until(deadline) > udpBackendIdle {
			t.Fatalf("unexpected reply write deadline: %v", deadline)
		}
	default:
		t.Fatal("reply completed without setting its write deadline")
	}
}
