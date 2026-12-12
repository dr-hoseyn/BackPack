//go:build linux

package handlers

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/backpack/backpack/internal/utils/network"
	"golang.org/x/sys/unix"
)

// Linux can grow the clamp after connect. Recreate that state without
// depending on the guest's RTT, TCP autotuning defaults or scheduler.
func TestWSMuxBackendRestoresWindowBeforeWrite(t *testing.T) {
	old := network.PinTCPBuffers()
	t.Cleanup(func() { network.SetPinTCPBuffers(old) })
	network.SetPinTCPBuffers(false)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	c, err := network.DialWSMuxLoopbackBackend(t.Context(), listener.Addr().String(), time.Second, time.Second, 32<<10, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	raw, err := c.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	clamp := func(value int) int {
		t.Helper()
		var got int
		var opErr error
		if e := raw.Control(func(fd uintptr) {
			if value != 0 {
				opErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_WINDOW_CLAMP, value)
				if opErr != nil {
					return
				}
			}
			got, opErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_WINDOW_CLAMP)
		}); e != nil || opErr != nil {
			t.Fatalf("window clamp: %v, %v", e, opErr)
		}
		return got
	}
	initial := clamp(0)
	for _, tc := range []struct {
		name                  string
		size                  int
		backend, pin, restore bool
	}{
		{"small", quietMuxRelayBufferSize - 1, true, false, false},
		{"server", quietMuxRelayBufferSize, false, false, false},
		{"pinned", quietMuxRelayBufferSize, true, true, false},
		{"bulk", quietMuxRelayBufferSize, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			network.SetPinTCPBuffers(tc.pin)
			raised := clamp(128 << 10)
			if raised <= initial {
				t.Fatalf("window did not grow: %d -> %d", initial, raised)
			}
			// Use fixed-size reads over a real TCP descriptor to make the
			// boundary independent of TCP packet splitting.
			source := &windowReadConn{Conn: c, size: tc.size}
			local := &muxRelayTCP{Conn: source, tcp: c, backend: tc.backend}
			b := newMuxRelayCopyBuffer(NewMuxRelayBufferBudget(2))
			defer b.release()
			b.frameSize = 32 << 10
			writes := 0
			sink := &windowWriteConn{write: func(p []byte) (int, error) {
				writes++
				if len(p) != tc.size || !bytes.Equal(p, bytes.Repeat([]byte{byte(writes)}, tc.size)) {
					t.Fatal("out of order or corrupt relay write")
				}
				want := raised
				if tc.restore {
					want = initial
				}
				if got := clamp(0); got != want {
					t.Fatalf("window before write %d = %d, want %d", writes, got, want)
				}
				// Model another autotune increase during this transfer.
				clamp(128 << 10)
				return len(p), nil
			}}
			ok, err := copyBuffered(local, sink, &b, quietLogger(), nil, 0, false)
			if !ok || err != io.EOF || writes != 2 {
				t.Fatalf("copy reusable=%t err=%v writes=%d", ok, err, writes)
			}
		})
	}
}

type windowReadConn struct {
	net.Conn
	size, reads int
}

func (c *windowReadConn) Read(p []byte) (int, error) {
	c.reads++
	for i := range p[:c.size] {
		p[i] = byte(c.reads)
	}
	if c.reads == 2 {
		return c.size, io.EOF
	}
	return c.size, nil
}

type windowWriteConn struct {
	net.Conn
	write func([]byte) (int, error)
}

func (c *windowWriteConn) Write(p []byte) (int, error) { return c.write(p) }
