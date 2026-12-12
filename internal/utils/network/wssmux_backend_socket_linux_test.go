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

func TestWSMuxLoopbackWindowScope(t *testing.T) {
	old := PinTCPBuffers()
	t.Cleanup(func() { SetPinTCPBuffers(old) })
	for _, tc := range []struct {
		address string
		pin     bool
		want    int
	}{
		{"127.0.0.1:8000", false, 16 << 10},
		{"[::1]:8000", false, 16 << 10},
		{"[::ffff:127.0.0.1]:8000", false, 16 << 10},
		{"127.0.0.1:8000", true, 128 << 10},
		{"192.0.2.1:8000", false, 128 << 10},
		{"example.org:8000", false, 128 << 10},
	} {
		t.Run(tc.address, func(t *testing.T) {
			SetPinTCPBuffers(tc.pin)
			fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer unix.Close(fd)
			if err := unix.SetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_WINDOW_CLAMP, 128<<10); err != nil {
				t.Fatal(err)
			}
			if err := unix.SetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_MAXSEG, 4096); err != nil {
				t.Fatal(err)
			}
			configureWSMuxLoopback(uintptr(fd), tc.address)
			wantMSS := 4096
			if tc.want == 16<<10 {
				wantMSS = 1460
			}
			if got, err := unix.GetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_MAXSEG); err != nil || got != wantMSS {
				t.Fatalf("pinned=%t, MSS=%d, want %d, error %v", tc.pin, got, wantMSS, err)
			}
			if got, err := unix.GetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_WINDOW_CLAMP); err != nil || got != tc.want {
				t.Fatalf("pinned=%t, clamp=%d, want %d, error %v", tc.pin, got, tc.want, err)
			}
		})
	}
}
