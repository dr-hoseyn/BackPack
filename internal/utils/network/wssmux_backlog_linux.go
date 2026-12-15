//go:build linux

package network

import (
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	wssMuxBacklogEnv            = "BP_WSSMUX_LIMIT_TCP_BACKLOG"
	wssMuxUnsentLimit           = 256 << 10
	wssMuxBacklogSampleInterval = 100 * time.Millisecond
)

// Read the current network namespace's default once. If it is unavailable,
// avoid imposing a limit over an unknown operator setting.
var systemTCPNotSentLowat = sync.OnceValue(func() uint64 {
	raw, err := os.ReadFile("/proc/sys/net/ipv4/tcp_notsent_lowat")
	if err != nil {
		return 0
	}
	value, _ := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 32)
	return value
})

func newWSMuxBacklogTuner(conn net.Conn) func(time.Time) {
	setting := os.Getenv(wssMuxBacklogEnv)
	if conn == nil || (setting != "" && setting != "1") {
		return nil
	}
	socket, ok := tcpMuxPressureConn(conn).(syscall.Conn)
	if !ok {
		return nil
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return nil
	}
	var original int
	var optionErr error
	if err := raw.Control(func(fd uintptr) {
		original, optionErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT)
	}); err != nil || optionErr != nil {
		return nil
	}
	effective := uint64(uint32(original))
	if effective == 0 {
		effective = systemTCPNotSentLowat()
	}
	if effective <= wssMuxUnsentLimit {
		return nil
	}

	var tuner wssMuxBacklogTuner
	var now time.Time
	current := original
	sample := func(fd uintptr) {
		info, _ := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		value := tuner.threshold(info, now, original, current)
		if current != value && unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, value) == nil {
			current = value
			tuner.limited = current == wssMuxUnsentLimit
		}
	}
	var nextSample time.Time
	// The smux writer owns the sampler and changes the socket only between
	// frames. Idle carriers need no sampling goroutine or timer.
	return func(at time.Time) {
		if at.Before(nextSample) {
			return
		}
		now = at
		nextSample = now.Add(wssMuxBacklogSampleInterval)
		_ = raw.Control(sample)
	}
}

type wssMuxBacklogTuner struct {
	last                        time.Time
	busy, receiveLimited, acked uint64
	limited, constrained        bool
}

// A wide peer window does not protect the sender from a slow link.
// When a full frame faces a predicted delay of one sample or more, wake
// the writer in smaller increments. Leave TCP's in-flight window alone.
const wssMuxSlowLinkLimit = 64 << 10

func (t *wssMuxBacklogTuner) threshold(info *unix.TCPInfo, now time.Time, original, current int) int {
	if t.update(info, now) {
		return wssMuxUnsentLimit
	}
	if info == nil || info.Snd_wnd <= wssMuxUnsentLimit/2 || info.Notsent_bytes == 0 {
		return original
	}
	if current == wssMuxSlowLinkLimit {
		// At a wakeup the queue can be below the activation watermark.
		if tcpMuxQueueDelay(info) >= wssMuxBacklogSampleInterval/2 {
			return wssMuxSlowLinkLimit
		}
	} else if info.Notsent_bytes >= wssMuxSlowLinkLimit && !wssMuxRecovering(info) &&
		tcpMuxQueueDelay(info) >= wssMuxBacklogSampleInterval {
		return wssMuxSlowLinkLimit
	}
	return original
}

// Recovery may outlast outstanding retransmissions. Do not treat its
// inflated queue delay as a new link limit. Historical totals do not count.
func wssMuxRecovering(info *unix.TCPInfo) bool {
	const tcpCALoss = 4 // TCP_CA_Loss in Linux uapi/linux/tcp.h
	return info.Ca_state == tcpCARecovery || info.Ca_state == tcpCALoss ||
		info.Lost != 0 || info.Retrans != 0 || info.Retransmits != 0
}

func (t *wssMuxBacklogTuner) update(info *unix.TCPInfo, now time.Time) bool {
	wasConstrained := t.constrained
	t.constrained = false
	last, busy, receiveLimited, acked := t.last, t.busy, t.receiveLimited, t.acked
	if info == nil {
		t.last = time.Time{}
		return false
	}
	t.last, t.busy, t.receiveLimited, t.acked = now, info.Busy_time, info.Rwnd_limited, info.Bytes_acked
	elapsed := now.Sub(last)
	if last.IsZero() || elapsed < wssMuxBacklogSampleInterval || elapsed > 500*time.Millisecond {
		return false
	}
	if info.Busy_time < busy || info.Rwnd_limited < receiveLimited || info.Bytes_acked < acked {
		return false
	}
	// A small or missing window field alone is insufficient. The timing
	// counters below must also confirm persistent receive-window pressure.
	if info.Snd_wnd > wssMuxUnsentLimit/2 || wssMuxRecovering(info) {
		return false
	}
	busy = info.Busy_time - busy
	receiveLimited = info.Rwnd_limited - receiveLimited
	// Require receive-window pressure during most of this interval's busy
	// time and at least 50 ms of it. A small window alone can be transient.
	if receiveLimited < 50_000 || receiveLimited < busy/2 {
		return false
	}
	const fastBytesPerSecond = 4_000_000
	if info.Bytes_acked-acked >= uint64(elapsed.Microseconds())*fastBytesPerSecond/1_000_000 {
		return false
	}
	// The writer may wake just below the limit between frames. Leave one
	// maximum smux frame of margin when observing the queue at that point.
	t.constrained = t.limited || info.Notsent_bytes >= wssMuxUnsentLimit-(64<<10)
	// A single interval may just capture a brief pause in a fast transfer.
	// Require two constrained intervals to engage, and restore on the first
	// interval that stops qualifying.
	return t.constrained && (t.limited || wasConstrained)
}
