package network

import (
	"net"
	"sync"
	"time"
)

// TCPMuxPressure estimates the extra delay ahead of a fresh stream. The
// scheduler samples each carrier at most five times a second, without adding
// work to each application read or write.
func TCPMuxPressure(conn net.Conn) func() int {
	conn = tcpMuxPressureConn(conn)
	return tcpMuxPressureSampler(func() (int, bool) { return tcpMuxSocketPressure(conn) })
}

// WSMuxPressure observes a congestion change before another short-connection
// burst can reuse a stale healthy sample. Only admission requests sample it;
// this does not poll idle carriers or add work to application copies.
func WSMuxPressure(conn net.Conn) func() int {
	return muxPressure(conn, 50*time.Millisecond)
}

// WSMuxPressureWithCache provides the normal sampler and a nonblocking check
// for a fresh, uncongested observation. The check never reads the socket.
func WSMuxPressureWithCache(conn net.Conn) (sample func() int, cachedHealthy func() bool) {
	return muxPressureWithCache(conn, 50*time.Millisecond)
}

func muxPressure(conn net.Conn, interval time.Duration) func() int {
	pressure, _ := muxPressureWithCache(conn, interval)
	return pressure
}

func muxPressureWithCache(conn net.Conn, interval time.Duration) (func() int, func() bool) {
	sample := newTCPMuxPressureReader(tcpMuxPressureConn(conn))
	if sample == nil {
		return func() int { return 0 }, func() bool { return true }
	}
	return muxPressureSamplerWithCache(sample, interval)
}

func tcpMuxPressureConn(conn net.Conn) net.Conn {
	// Inspect the actual TCP socket underneath TLS/deadline wrappers. Never
	// unwrap the I/O path: application bytes still pass through encryption.
	for range 8 {
		switch wrapper := conn.(type) {
		case *muxUpgradeConn:
			conn = wrapper.Conn
		case interface{ UnderlyingConn() net.Conn }:
			conn = wrapper.UnderlyingConn()
		case interface{ NetConn() net.Conn }:
			conn = wrapper.NetConn()
		default:
			return conn
		}
	}
	// A malformed wrapper chain is not evidence of congestion.
	return nil
}

func tcpMuxPressureSampler(sample func() (int, bool)) func() int {
	return muxPressureSampler(sample, 200*time.Millisecond)
}

func muxPressureSampler(sample func() (int, bool), interval time.Duration) func() int {
	pressure, _ := muxPressureSamplerWithCache(sample, interval)
	return pressure
}

func muxPressureSamplerWithCache(sample func() (int, bool), interval time.Duration) (func() int, func() bool) {
	var mu sync.Mutex
	var sampled time.Time
	var penalty int
	var backlogged bool
	pressure := func() int {
		mu.Lock()
		defer mu.Unlock()
		now := time.Now()
		if sampled.IsZero() || now.Sub(sampled) >= interval {
			sampled = now
			next, queued := sample()
			// The last rate sample may come from an idle heartbeat. Confirm
			// the backlog at the next sample before displacing warm capacity.
			if queued && !backlogged {
				next = min(next, 8)
			}
			penalty, backlogged = next, queued
		}
		return penalty
	}
	cachedHealthy := func() bool {
		if !mu.TryLock() {
			return false
		}
		defer mu.Unlock()
		return penalty == 0 && !sampled.IsZero() && time.Since(sampled) < interval
	}
	return pressure, cachedHealthy
}
