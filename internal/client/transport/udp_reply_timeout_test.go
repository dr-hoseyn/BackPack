package transport

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/utils/network"
)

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
