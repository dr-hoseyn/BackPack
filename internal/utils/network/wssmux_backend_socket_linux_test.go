//go:build linux

package network

import (
	"errors"
	"net"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestWSMuxLoopbackBackendUsesBothPortParities(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	conn, err := DialWSMuxLoopbackBackend(t.Context(), listener.Addr().String(), time.Second, time.Second, 32<<10, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	raw, err := conn.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var portRange int
	var optionErr error
	if err := raw.Control(func(fd uintptr) {
		portRange, optionErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_LOCAL_PORT_RANGE)
	}); err != nil {
		t.Fatal(err)
	}
	if errors.Is(optionErr, unix.ENOPROTOOPT) {
		t.Skip("per-socket port range unavailable")
	}
	if optionErr != nil || uint32(portRange) != 0xffff0001 {
		t.Fatalf("loopback backend socket range %#x, error %v", uint32(portRange), optionErr)
	}
}
