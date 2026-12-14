package mptcpmux

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Legacy Linux MPTCP_TCPINFO uses the stable prefix ending with
// tcpi_bytes_received. The header's num_subflows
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
		return fmt.Errorf("%w: socket protocol %d, require IPPROTO_MPTCP", errFallback, p)
	}
	return nil
}

// Go may silently retry listen(2) with IPPROTO_TCP.
func CheckListener(l net.Listener) error {
	tcp, ok := l.(*net.TCPListener)
	if !ok {
		return fmt.Errorf("mptcpmux: unexpected listener %T", l)
	}
	err := socketControl(tcp, protocol)
	observeFallback(err)
	return err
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
	var result []Path
	err := socketControl(c, func(fd int) error {
		if err := protocol(fd); err != nil {
			return err
		}
		// FULL_INFO (6.5+) returns both arrays under one socket lock.
		// Older kernels retain strict verification without temporal estimates.
		paths, err := fullPaths(fd, scratch)
		if !errors.Is(err, unix.ENOPROTOOPT) && !errors.Is(err, unix.EOPNOTSUPP) {
			if err == nil {
				result = paths
			}
			return err
		}
		var info [16]byte
		n, err := option(fd, mptcpInfo, info[:])
		if err != nil {
			return err
		}
		// Require REMOTE_KEY_RECEIVED and reject FALLBACK even when the kernel
		// still exposes MPTCP_INFO for a downgraded socket.
		if err = verifyInfo(info[:n]); err != nil {
			return err
		}
		var data [headerSize + maxPaths*recordSize]byte
		binary.NativeEndian.PutUint32(data[:], headerSize)
		binary.NativeEndian.PutUint32(data[12:], recordSize)
		n, err = option(fd, mptcpTCPInfo, data[:])
		if err != nil {
			return err
		}
		result, err = parsePathsInto(data[:n], scratch)
		return err
	})
	return result, err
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
		paths = append(paths, readPath(b[:recordSize]))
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

func verifyInfo(info []byte) error {
	if len(info) < 12 {
		return errors.New("short MPTCP_INFO")
	}
	flags := binary.NativeEndian.Uint32(info[8:])
	if flags&1 != 0 {
		return errFallback
	}
	if flags&2 == 0 {
		return errors.New("missing MPTCP peer key")
	}
	return nil
}

// linux/mptcp.h permits requesting just the id prefix of subflow_info.
// Pin the two arrays: the embedded UAPI pointers are integers, invisible
// to the Go stack copier. Never retain kernel tokens or address tuples.
const fullRecord = 232 // through tcpi_snd_wnd
func fullPaths(fd int, scratch []Path) ([]Path, error) {
	var header [40 + 16]byte
	var ids [maxPaths]uint32
	var records [maxPaths][fullRecord]byte
	var pins runtime.Pinner
	pins.Pin(&ids)
	pins.Pin(&records)
	defer pins.Unpin()
	o := binary.NativeEndian
	o.PutUint32(header[4:], fullRecord)
	o.PutUint32(header[12:], 4)
	o.PutUint32(header[20:], maxPaths)
	o.PutUint64(header[24:], uint64(uintptr(unsafe.Pointer(&ids))))
	o.PutUint64(header[32:], uint64(uintptr(unsafe.Pointer(&records))))
	n, err := option(fd, 4, header[:])
	if err != nil {
		return nil, err
	}
	return parseFullInto(header[:n], &ids, &records, scratch)
}

func parseFull(h []byte, ids *[maxPaths]uint32, records *[maxPaths][fullRecord]byte) ([]Path, error) {
	return parseFullInto(h, ids, records, nil)
}
func parseFullInto(h []byte, ids *[maxPaths]uint32, records *[maxPaths][fullRecord]byte, scratch []Path) ([]Path, error) {
	o := binary.NativeEndian
	if len(h) < 52 || o.Uint32(h) < fullRecord || o.Uint32(h[4:]) != fullRecord || o.Uint32(h[8:]) < 4 || o.Uint32(h[12:]) != 4 || o.Uint32(h[16:]) > maxPaths {
		return nil, errors.New("invalid MPTCP_FULL_INFO")
	}
	if err := verifyInfo(h[40:]); err != nil {
		return nil, err
	}
	count := int(o.Uint32(h[16:]))
	paths := scratch[:0]
	if cap(paths) < count {
		paths = make([]Path, 0, count)
	}
	for i := range count {
		if records[i][0] != 1 {
			continue
		}
		for _, old := range paths {
			if old.ID == ids[i] {
				return nil, errors.New("duplicate subflow id")
			}
		}
		p := readPath(records[i][:])
		p.Identified, p.ID = true, ids[i]
		paths = append(paths, p)
	}
	if len(paths) == 0 {
		return nil, errors.New("no established MPTCP subflow")
	}
	return paths, nil
}

func readPath(b []byte) Path {
	o := binary.NativeEndian
	p := Path{Retransmits: b[2], CAState: b[1], InFlight: o.Uint32(b[24:]), Lost: o.Uint32(b[32:]), RTT: o.Uint32(b[68:]), RTTVar: o.Uint32(b[72:]), CWND: o.Uint32(b[80:]), Retrans: o.Uint32(b[100:]), Acked: o.Uint64(b[120:]), Received: o.Uint64(b[128:])}
	if len(b) >= fullRecord {
		p.Queue = o.Uint32(b[144:])
		p.Segments = o.Uint32(b[156:])
		p.Delivery = o.Uint64(b[160:])
		p.Reordered = o.Uint32(b[220:])
		p.Window = o.Uint32(b[228:])
	}
	return p
}

func configureCC(tcp *net.TCPConn, requested string) (string, error) {
	var actual string
	err := socketControl(tcp, func(fd int) error {
		if requested != "" {
			if err := unix.SetsockoptString(fd, unix.IPPROTO_TCP, unix.TCP_CONGESTION, requested); err != nil {
				return err
			}
		}
		name, err := unix.GetsockoptString(fd, unix.IPPROTO_TCP, unix.TCP_CONGESTION)
		actual = strings.TrimRight(name, "\x00")
		if requested != "" {
			if err != nil {
				return err
			}
			if actual != requested {
				return errors.New("congestion control was not applied")
			}
		}
		return nil
	})
	return actual, err
}
