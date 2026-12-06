//go:build linux

package transport

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/utils/network"
)

func TestWSSMuxForwardedUDPRepliesFromTheAddressThePeerUsed(t *testing.T) {
	fw, err := newUDPForwarder(quietLogger(), "0.0.0.0:0", "9000")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	stop := context.AfterFunc(ctx, fw.close)
	defer stop()
	fw.batchReads = true
	flows := make(chan net.Conn, 3)
	done := make(chan struct{})
	go func() {
		defer close(done)
		fw.run(func(c net.Conn, _ string) bool {
			flows <- c
			return true
		})
	}()
	defer func() { fw.Close(); <-done }()

	peer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	port := uint16(fw.conn.LocalAddr().(*net.UDPAddr).Port)
	first := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), port)
	second := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.2"), port)
	buf := make([]byte, 16)
	exchange := func(target netip.AddrPort, flow net.Conn, request string) net.Conn {
		t.Helper()
		if _, err := peer.WriteToUDPAddrPort([]byte(request), target); err != nil {
			t.Fatal(err)
		}
		if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if flow == nil {
			select {
			case flow = <-flows:
			case <-time.After(2 * time.Second):
				t.Fatalf("no separate UDP flow admitted for %s", target)
			}
		}
		n, err := network.ReadDatagram(flow, buf)
		if err != nil || string(buf[:n]) != request {
			t.Fatalf("request for %s yielded %q, %v", target, buf[:n], err)
		}
		if err := network.WriteDatagram(flow, buf[:n]); err != nil {
			t.Fatal(err)
		}
		n, source, err := peer.ReadFromUDPAddrPort(buf)
		if err != nil || source != target || string(buf[:n]) != request {
			t.Fatalf("request to %s received reply %q from %s, error %v", target, buf[:n], source, err)
		}
		return flow
	}
	secondFlow := exchange(second, nil, "second")
	firstFlow := exchange(first, nil, "first")
	exchange(second, secondFlow, "second again")
	exchange(first, firstFlow, "first again")
	select {
	case <-flows:
		t.Fatal("a repeat datagram opened an extra flow")
	default:
	}
}
