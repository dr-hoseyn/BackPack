//go:build linux

package network

import (
	"net"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// Bound bytes waiting to enter TCP, while leaving the congestion window and
// socket-buffer autotuning available to fill a high-bandwidth, high-RTT path.
// https://kernel.org/doc/html/latest/networking/ip-sysctl.html#tcp-notsent-lowat
// The returned tuner is called only by the session's single heartbeat writer.
func limitTCPMuxBacklog(conn net.Conn) func() {
	current := 512 << 10
	raw := setTCPMuxBacklog(conn, current)
	if raw == nil {
		return nil
	}
	return func() {
		_ = raw.Control(func(fd uintptr) {
			info, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
			if err != nil {
				return
			}
			next := tcpMuxQueueReserve(info)
			// Ignore small pacing fluctuations rather than changing the
			// socket's wake-up threshold on every heartbeat.
			if next >= current+current/4 || next <= current-current/4 {
				if unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, next) == nil {
					current = next
				}
			}
		})
	}
}

func setTCPMuxBacklog(conn net.Conn, limit int) syscall.RawConn {
	socket, ok := conn.(syscall.Conn)
	if !ok {
		return nil
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return nil
	}
	var optionErr error
	if err := raw.Control(func(fd uintptr) {
		optionErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, limit)
	}); err != nil || optionErr != nil {
		return nil
	}
	return raw
}

func tcpMuxQueueReserve(info *unix.TCPInfo) int {
	const floor, ceiling, step = 512 << 10, 2 << 20, 128 << 10
	rate, rtt := info.Pacing_rate, uint64(info.Min_rtt)
	if rate == 0 || rate == ^uint64(0) || rtt == 0 || info.Min_rtt == ^uint32(0) {
		return floor
	}
	// Keep one eighth of the paced bandwidth-delay product ready to send.
	// Check the cap before multiplying, including for large kernel counters.
	if rate >= uint64(ceiling)*8_000_000/rtt {
		return ceiling
	}
	reserve := int(rate * rtt / 8_000_000)
	return max(floor, (reserve+step-1)/step*step)
}

func readMuxTCPInfo(conn net.Conn) *unix.TCPInfo {
	socket, ok := conn.(syscall.Conn)
	if !ok {
		return nil
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return nil
	}
	var info *unix.TCPInfo
	_ = raw.Control(func(fd uintptr) {
		sample, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		if err == nil {
			info = sample
		}
	})
	return info
}

func tcpMuxSocketPressure(conn net.Conn) (int, bool) {
	return tcpMuxPressureFromInfo(readMuxTCPInfo(conn), false)
}

func tcpMuxPressureFromInfo(info *unix.TCPInfo, wssMux bool) (int, bool) {
	if info == nil {
		return 0, false
	}
	// An unused TCP window costs more on a high-RTT path. Bound the scale
	// so a badly queued carrier can still yield even on a very slow route.
	stepUS := min(max(int(info.Min_rtt/2), 5_000), 50_000)
	// With roughly a bulk frame already queued, use finer WSSMux pressure
	// buckets so moderate queue delay can steer an admission on a high-RTT path.
	if wssMux && info.Notsent_bytes >= 32<<10 {
		stepUS = min(stepUS, 10_000)
	}
	step := time.Duration(stepUS) * time.Microsecond
	return min(int(tcpMuxQueueDelay(info)/step), 64), info.Notsent_bytes != 0 || tcpMuxRetransmissionStalled(info)
}

const wsMuxWriterSampleMaxAge = 10 * time.Millisecond

// wssMuxTCPInfoCache shares an immutable writer sample with admission.
// The transmit tuner keeps taking its own samples at its original cadence.
type wssMuxTCPInfoCache struct {
	mu      sync.Mutex
	info    *unix.TCPInfo
	sampled time.Time
}

type wssMuxTelemetryConn struct {
	net.Conn
	tcpInfo wssMuxTCPInfoCache
}

// WSMuxSharedTelemetry lets the writer and admission scheduler share recent
// samples from this carrier. Application I/O still uses the wrapped connection.
func WSMuxSharedTelemetry(conn net.Conn) net.Conn {
	return &wssMuxTelemetryConn{Conn: conn}
}

func wssMuxTelemetrySocket(conn net.Conn) (syscall.RawConn, *wssMuxTCPInfoCache) {
	conn = tcpMuxPressureConn(conn)
	var cache *wssMuxTCPInfoCache
	if carrier, ok := conn.(*wssMuxTelemetryConn); ok {
		cache = &carrier.tcpInfo
		conn = tcpMuxPressureConn(carrier.Conn)
	}
	socket, ok := conn.(syscall.Conn)
	if !ok {
		return nil, nil
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return nil, nil
	}
	return raw, cache
}

func (c *wssMuxTCPInfoCache) publish(info *unix.TCPInfo, now time.Time) {
	c.mu.Lock()
	c.info, c.sampled = info, now
	c.mu.Unlock()
}

func (c *wssMuxTCPInfoCache) recent(now time.Time) *unix.TCPInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	if age := now.Sub(c.sampled); age >= 0 && age < wsMuxWriterSampleMaxAge {
		return c.info
	}
	return nil
}

// newTCPMuxPressureReader captures the socket and callback once per carrier.
// muxPressureSampler serializes calls, including access to the sampled TCP info.
func newTCPMuxPressureReader(conn net.Conn, observeRTT func(time.Duration)) func() (int, bool) {
	raw, cache := wssMuxTelemetrySocket(conn)
	if raw == nil {
		return nil
	}

	var info *unix.TCPInfo
	var recovery wsMuxLossRecovery
	var rttSample wsMuxRTTSample
	read := func(fd uintptr) {
		sampled, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		if err == nil {
			info = sampled
		}
	}
	return func() (int, bool) {
		var sampled *unix.TCPInfo
		var now time.Time
		if cache != nil {
			now = time.Now()
			sampled = cache.recent(now)
		}
		if sampled == nil {
			if err := raw.Control(read); err == nil {
				sampled = info
			}
			info = nil
			now = time.Now()
		}
		if sampled == nil {
			recovery = wsMuxLossRecovery{}
			if observeRTT != nil {
				observeRTT(0)
			}
			return 0, false
		}
		if observeRTT != nil {
			observeRTT(rttSample.observe(sampled, now))
		}
		// Release the socket reference before calculating the pressure.
		return recovery.pressure(sampled, now)
	}
}

type wsMuxRTTSample struct {
	retransmissions uint32
	recoveryUntil   time.Time
}

func (s *wsMuxRTTSample) observe(info *unix.TCPInfo, now time.Time) time.Duration {
	const recoveryWindow = time.Second
	// A retransmission can inflate SRTT at several consecutive admissions.
	// Keep the congestion scheduler in charge until it has had time to recover.
	if info.Total_retrans != s.retransmissions || tcpMuxRetransmissionStalled(info) {
		s.retransmissions = info.Total_retrans
		s.recoveryUntil = now.Add(recoveryWindow)
	}
	if now.Before(s.recoveryUntil) {
		return 0
	}
	return time.Duration(info.Rtt) * time.Microsecond
}

type wsMuxLossRecovery struct {
	lastSeen time.Time
}

// TCP_CA_Recovery is the fast-recovery state in Linux's UAPI tcp.h.
const tcpCARecovery = 3

func (r *wsMuxLossRecovery) pressure(info *unix.TCPInfo, now time.Time) (int, bool) {
	pressure, queued := tcpMuxPressureFromInfo(info, true)
	// Retrans counts outstanding retransmitted segments. Use it as evidence
	// of fast recovery only while the kernel reports TCP_CA_Recovery.
	// Lost counts segments still marked lost. Retransmits, the RTO retry
	// count, is already handled by tcpMuxRetransmissionStalled.
	if info != nil && info.Unacked > 0 &&
		(info.Lost > 0 || (info.Ca_state == tcpCARecovery && info.Retrans > 0)) {
		if !r.lastSeen.IsZero() && now.Sub(r.lastSeen) <= 200*time.Millisecond {
			pressure = max(pressure, 1)
		}
		r.lastSeen = now
	} else {
		r.lastSeen = time.Time{}
	}
	return pressure, queued
}

func sampleMuxTCP(conn net.Conn) MuxTCPSnapshot {
	if info := readMuxTCPInfo(conn); info != nil {
		return MuxTCPSnapshot{
			Available: true, NotSentBytes: info.Notsent_bytes, TotalRetrans: info.Total_retrans, RTTUS: info.Rtt,
			MinRTTUS: info.Min_rtt, QueueDelay: tcpMuxQueueDelay(info),
		}
	}
	return MuxTCPSnapshot{}
}

func tcpMuxQueueDelay(info *unix.TCPInfo) time.Duration {
	// Small stream-open frames can all be in flight on a blackholed path:
	// Notsent_bytes is zero, but new users still wait for retransmission.
	if tcpMuxRetransmissionStalled(info) {
		return time.Second
	}
	// RTT inflation without a send backlog can be a delayed ACK from the
	// previous small request. It does not queue the next user's bytes.
	if info.Notsent_bytes == 0 {
		return 0
	}
	// Persist probes identify a known closed receiver window without
	// treating absent Snd_wnd fields on older kernels as a closed window.
	if info.Snd_wnd == 0 && info.Probes > 0 {
		return time.Second
	}
	var micros uint64
	if info.Min_rtt > 0 && info.Rtt > info.Min_rtt {
		micros = uint64(info.Rtt - info.Min_rtt)
	}
	rate := info.Delivery_rate
	if info.Rtt > 0 {
		if rate == 0 {
			rate = uint64(info.Snd_cwnd) * uint64(info.Snd_mss) * 1_000_000 / uint64(info.Rtt)
		}
		// A recent high delivery rate cannot bypass today's smaller
		// receive window. Do not replace a genuinely slow rate by cwnd/RTT.
		if info.Snd_wnd > 0 {
			windowRate := uint64(info.Snd_wnd) * 1_000_000 / uint64(info.Rtt)
			if rate == 0 || windowRate < rate {
				rate = windowRate
			}
		}
	}
	if rate > 0 {
		micros += uint64(info.Notsent_bytes) * 1_000_000 / rate
	}
	if micros > 1_000_000 {
		micros = 1_000_000
	}
	return time.Duration(micros) * time.Microsecond
}

func tcpMuxRetransmissionStalled(info *unix.TCPInfo) bool {
	return info.Unacked > 0 && info.Retransmits > 0
}
