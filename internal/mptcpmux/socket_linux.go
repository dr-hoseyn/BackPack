package mptcpmux

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Linux UAPI linux/mptcp.h and linux/tcp.h. Request only the stable
// tcp_info prefix ending with tcpi_bytes_received. The header's num_subflows
// includes the initial subflow, unlike mptcpi_subflows.
const (
	mptcpInfo    = 1
	mptcpTCPInfo = 2
	headerSize   = 16
	recordSize   = 136
	maxPaths     = 32
)

func socketControl(c syscall.Conn, fn func(int) error) error {
	raw, err := c.SyscallConn()
	if err != nil {
		return err
	}
	var result error
	if err = raw.Control(func(fd uintptr) { result = fn(int(fd)) }); err != nil {
		return err
	}
	return result
}

func protocol(fd int) error {
	p, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_PROTOCOL)
	if err != nil {
		return err
	}
	if p != unix.IPPROTO_MPTCP {
		return fmt.Errorf("mptcpmux: refused socket protocol %d, require IPPROTO_MPTCP", p)
	}
	return nil
}

// Go may silently retry listen(2) with IPPROTO_TCP.
func CheckListener(l net.Listener) error {
	tcp, ok := l.(*net.TCPListener)
	if !ok {
		return fmt.Errorf("mptcpmux: unexpected listener %T", l)
	}
	return socketControl(tcp, protocol)
}

// x/sys has no typed getter for these in/out socket options.
func option(fd, name int, b []byte) (int, error) {
	n := uint32(len(b))
	_, _, errno := unix.Syscall6(unix.SYS_GETSOCKOPT, uintptr(fd), unix.SOL_MPTCP, uintptr(name),
		uintptr(unsafe.Pointer(&b[0])), uintptr(unsafe.Pointer(&n)), 0)
	if errno != 0 {
		return 0, fmt.Errorf("SOL_MPTCP option %d: %w", name, errno)
	}
	if int(n) > len(b) {
		return 0, errors.New("invalid MPTCP option length")
	}
	return int(n), nil
}

func Inspect(c *net.TCPConn) ([]Path, error) {
	return InspectInto(c, nil)
}

// InspectInto reuses caller-owned scratch for admission sampling. The
// returned records are invalidated by the next use of the same slice.
func InspectInto(c *net.TCPConn, scratch []Path) ([]Path, error) {
	var paths []Path
	err := socketControl(c, func(fd int) error {
		if err := protocol(fd); err != nil {
			return err
		}
		var info [16]byte
		n, err := option(fd, mptcpInfo, info[:])
		if err != nil {
			return err
		}
		// Require REMOTE_KEY_RECEIVED and reject FALLBACK even when the kernel
		// still exposes MPTCP_INFO for a downgraded socket.
		if n < 12 || binary.NativeEndian.Uint32(info[8:])&3 != 2 {
			return errors.New("MPTCP fallback or missing peer key")
		}
		var data [headerSize + maxPaths*recordSize]byte
		binary.NativeEndian.PutUint32(data[:], headerSize)
		binary.NativeEndian.PutUint32(data[12:], recordSize)
		n, err = option(fd, mptcpTCPInfo, data[:])
		if err != nil {
			return err
		}
		paths, err = parsePathsInto(data[:n], scratch)
		return err
	})
	return paths, err
}

func parsePaths(b []byte) ([]Path, error) {
	return parsePathsInto(b, nil)
}

func parsePathsInto(b []byte, scratch []Path) ([]Path, error) {
	order := binary.NativeEndian
	if len(b) < headerSize || order.Uint32(b) != headerSize || order.Uint32(b[12:]) != recordSize {
		return nil, errors.New("invalid MPTCP_TCPINFO header")
	}
	count := order.Uint32(b[4:])
	if count > maxPaths || len(b) != headerSize+int(count)*recordSize {
		return nil, errors.New("truncated MPTCP_TCPINFO")
	}
	paths := scratch[:0]
	if cap(paths) < int(count) {
		paths = make([]Path, 0, count)
	}
	for b = b[headerSize:]; len(b) > 0; b = b[recordSize:] {
		if b[0] != 1 { // TCP_ESTABLISHED
			continue
		}
		paths = append(paths, Path{
			// Stable Linux tcp_info prefix. Current loss and timeout
			// state are distinct from lifetime retransmission totals.
			Retransmits: b[2], Unacked: order.Uint32(b[24:]), Lost: order.Uint32(b[32:]),
			RTTUS: order.Uint32(b[68:]), Retrans: order.Uint32(b[100:]),
			Acked: order.Uint64(b[120:]), Received: order.Uint64(b[128:]),
		})
	}
	if len(paths) == 0 {
		return nil, errors.New("no established MPTCP subflow")
	}
	return paths, nil
}

func cpuSeconds() float64 {
	var usage unix.Rusage
	if unix.Getrusage(unix.RUSAGE_SELF, &usage) != nil {
		return 0
	}
	return float64(usage.Utime.Nano()+usage.Stime.Nano()) / 1e9
}

// Linux exposes failed MP_JOIN handshakes at network namespace scope.
// Keep the original counter names so operators can correlate with nstat.
func joinErrors() map[string]uint64 {
	data, err := os.ReadFile("/proc/net/netstat")
	if err != nil {
		return nil
	}
	lines := strings.Split(string(data), "\n")
	for i, line := range lines {
		if !strings.HasPrefix(line, "MPTcpExt:") || i+1 >= len(lines) {
			continue
		}
		names, values := strings.Fields(line), strings.Fields(lines[i+1])
		if len(names) != len(values) || values[0] != "MPTcpExt:" {
			return nil
		}
		counters := make(map[string]uint64)
		for j, name := range names {
			switch name {
			case "MPFallbackTokenInit", "MPJoinNoTokenFound", "MPJoinSynAckHMacFailure", "MPJoinAckHMacFailure", "MPJoinRejected":
				if n, err := strconv.ParseUint(values[j], 10, 64); err == nil {
					counters[name] = n
				}
			}
		}
		return counters
	}
	return nil
}
