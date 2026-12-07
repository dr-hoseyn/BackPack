//go:build linux

package transport

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
	"golang.org/x/sys/unix"
)

func TestWSSMuxAcceptedTunnelConnectionsInheritOptInTCPBuffers(t *testing.T) {
	const receive, send = 8 << 10, 12 << 10
	previousPin := network.PinTCPBuffers()
	t.Cleanup(func() { network.SetPinTCPBuffers(previousPin) })
	s := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", t.Context())
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	readBuffers := func(pin bool, receive, send int) [2]int {
		t.Helper()
		network.SetPinTCPBuffers(pin)
		s.config.SO_RCVBUF, s.config.SO_SNDBUF = receive, send
		ln, err := s.listenTunnel()
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		listener := ln.(*net.TCPListener)
		deadline, _ := ctx.Deadline()
		if err := listener.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		client, err := (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		accepted, err := listener.AcceptTCP()
		if err != nil {
			t.Fatal(err)
		}
		defer accepted.Close()
		raw, err := accepted.SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		var buffers [2]int
		if err := raw.Control(func(fd uintptr) {
			for i, option := range []int{unix.SO_RCVBUF, unix.SO_SNDBUF} {
				size, err := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, option)
				if err != nil {
					t.Errorf("read TCP socket option %d: %v", option, err)
				}
				buffers[i] = size
			}
		}); err != nil {
			t.Fatal(err)
		}
		return buffers
	}

	defaults := readBuffers(false, 0, 0)
	if got := readBuffers(false, receive, send); got != defaults {
		t.Errorf("buffers without pinning = %v, want kernel defaults %v", got, defaults)
	}
	if got, want := readBuffers(true, receive, send), ([2]int{2 * receive, 2 * send}); got != want {
		t.Errorf("pinned buffers = %v, want %v", got, want)
	}
	if got, want := readBuffers(true, receive, 0), ([2]int{2 * receive, defaults[1]}); got != want {
		t.Errorf("receive-only pinning = %v, want %v", got, want)
	}
}

func TestWSSMuxForwardedTCPKeepsConfiguredSocketOptions(t *testing.T) {
	for _, tc := range []struct {
		name     string
		idle     time.Duration
		wantIdle int
		nodelay  bool
	}{
		{"configured", 43 * time.Second, 43, false},
		{"default", 0, 15, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			s := listenerRecoveryServer(t, config.WSSMUX, freeAddr(t), ctx)
			t.Cleanup(func() {
				cancel()
				s.listeners.wait(context.Background())
			})
			addr := freeAddr(t)
			s.config.Ports = []string{addr}
			s.config.KeepAlive = tc.idle
			s.config.Nodelay = tc.nodelay
			g := s.newGen(ctx)
			s.forwarder(g).run()
			user := dialRetry(t, addr)
			defer user.Close()

			var local LocalTCPConn
			eventually(t, time.Second, func() bool {
				var ok bool
				local, ok = g.localChannel.pop()
				return ok
			}, "forwarded connection was not queued")
			defer local.conn.Close()
			if !local.pairing.claim() {
				t.Fatal("forwarded connection expired before socket inspection")
			}
			raw, err := local.conn.(*net.TCPConn).SyscallConn()
			if err != nil {
				t.Fatal(err)
			}
			wantNodelay := 0
			if tc.nodelay {
				wantNodelay = 1
			}
			if err := raw.Control(func(fd uintptr) {
				for _, opt := range []struct{ level, name, want int }{
					{unix.SOL_SOCKET, unix.SO_KEEPALIVE, 1},
					{unix.IPPROTO_TCP, unix.TCP_KEEPIDLE, tc.wantIdle},
					{unix.IPPROTO_TCP, unix.TCP_NODELAY, wantNodelay},
				} {
					got, err := unix.GetsockoptInt(int(fd), opt.level, opt.name)
					if err != nil || got != opt.want {
						t.Errorf("socket option %d/%d = %d, %v; want %d", opt.level, opt.name, got, err, opt.want)
					}
				}
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
