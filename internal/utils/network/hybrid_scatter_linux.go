//go:build linux

package network

import (
	"io"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// Read into the TLS destination first and keep only the excess for
// subsequent calls. The parent serializes readers with readMu.
type hybridScatter struct {
	raw      syscall.RawConn
	callback func(uintptr) bool
	input    [2][]byte
	ready    []byte
	n        int
	err      error
}

func newHybridScatter(conn net.Conn) *hybridScatter {
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return nil
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return nil
	}
	r := &hybridScatter{raw: raw}
	r.input[1] = make([]byte, 64<<10)
	r.callback = r.readv
	return r
}

func (r *hybridScatter) readv(fd uintptr) bool {
	for {
		r.n, r.err = unix.Readv(int(fd), r.input[:])
		if r.err != unix.EINTR {
			return r.err != unix.EAGAIN
		}
	}
}

func (r *hybridScatter) Read(p []byte) (int, error) {
	if len(r.ready) > 0 {
		n := copy(p, r.ready)
		r.ready = r.ready[n:]
		return n, nil
	}
	r.input[0] = p
	err := r.raw.Read(r.callback)
	r.input[0] = nil
	if err != nil {
		return 0, err
	}
	if r.err != nil {
		return 0, r.err
	}
	if r.n == 0 {
		return 0, io.EOF
	}
	if r.n > len(p) {
		r.ready = r.input[1][:r.n-len(p)]
	}
	return min(r.n, len(p)), nil
}
