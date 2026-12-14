package network

import (
	"fmt"
	"net"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Only enabled by the single-subflow lab profile. RTT and limited
// times are in microseconds, pacing and delivery in bytes per second.
type deliveryPoint struct {
	AppLimited                                        bool
	MS, Queued, SendBuf                               int
	RTT, Cwnd, MSS, Window, Unacked, NotSent, Retrans uint32
	Acked, Pacing, Delivery, RwndUS, SendLimitedUS    uint64
}

func deliverySample(c *net.TCPConn, mp bool) (deliveryPoint, error) {
	var point deliveryPoint
	raw, e := c.SyscallConn()
	if e != nil {
		return point, e
	}
	var err error
	e = raw.Control(func(fd uintptr) {
		var info *unix.TCPInfo
		if mp {
			type query struct {
				Header [4]uint32
				Info   unix.TCPInfo
			}
			var q query
			q.Header[0] = 16 // mptcp_subflow_data header size
			q.Header[3] = uint32(unsafe.Sizeof(q.Info))
			n := uint32(unsafe.Sizeof(q))
			_, _, eno := unix.Syscall6(unix.SYS_GETSOCKOPT, fd, unix.SOL_MPTCP, 2, uintptr(unsafe.Pointer(&q)), uintptr(unsafe.Pointer(&n)), 0)
			if eno != 0 || q.Header[1] != 1 || n < 16+uint32(unsafe.Offsetof(q.Info.Snd_wnd))+4 {
				err = fmt.Errorf("MPTCP_TCPINFO: %v %d %v", q.Header, n, eno)
				return
			}
			info = &q.Info
		} else {
			info, err = unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
			if err != nil {
				return
			}
		}
		// Linux TCP_INFO byte 7, bit 0 on the amd64 lab guest.
		point.AppLimited = (*[8]byte)(unsafe.Pointer(info))[7]&1 != 0
		point.Queued, err = unix.IoctlGetInt(int(fd), unix.TIOCOUTQ)
		if err != nil {
			return
		}
		point.SendBuf, err = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF)
		point.RTT, point.Cwnd, point.MSS, point.Window = info.Rtt, info.Snd_cwnd, info.Snd_mss, info.Snd_wnd
		point.Unacked, point.NotSent, point.Retrans = info.Unacked, info.Notsent_bytes, info.Total_retrans
		point.Acked, point.Pacing, point.Delivery = info.Bytes_acked, info.Pacing_rate, info.Delivery_rate
		point.RwndUS, point.SendLimitedUS = info.Rwnd_limited, info.Sndbuf_limited
	})
	if e != nil {
		return point, e
	}
	return point, err
}

// Bound storage and join the sampler before returning the slice.
func traceUpload(c *net.TCPConn, mp bool) func() ([]deliveryPoint, error) {
	start := time.Now()
	points := make([]deliveryPoint, 0, 210)
	stop, done := make(chan struct{}), make(chan struct{})
	var err error
	take := func() {
		var v deliveryPoint
		if err == nil {
			v, err = deliverySample(c, mp)
			v.MS = int(time.Since(start).Milliseconds())
			points = append(points, v)
		}
	}
	take()
	go func() {
		defer close(done)
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for len(points) < cap(points)-1 && err == nil {
			select {
			case <-stop:
				return
			case <-tick.C:
				take()
			}
		}
	}()
	return func() ([]deliveryPoint, error) {
		close(stop)
		<-done
		take()
		return points, err
	}
}
