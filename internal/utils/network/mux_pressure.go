package network

import (
	"net"
	"sync"
	"sync/atomic"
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
func WSMuxPressure(conn net.Conn) (pressure func() int, rtt func() time.Duration) {
	var smoothed atomic.Int64
	pressure = muxPressureWithRTT(conn, 50*time.Millisecond, func(sample time.Duration) {
		current := time.Duration(smoothed.Load())
		switch {
		case sample == 0, current == 0:
			smoothed.Store(int64(sample))
		default:
			smoothed.Store(int64(current + (sample-current)/4))
		}
	})
	return pressure, func() time.Duration { return time.Duration(smoothed.Load()) }
}

func muxPressure(conn net.Conn, interval time.Duration) func() int {
	return muxPressureWithRTT(conn, interval, nil)
}

func muxPressureWithRTT(conn net.Conn, interval time.Duration, observeRTT func(time.Duration)) func() int {
	sample := newTCPMuxPressureReader(tcpMuxPressureConn(conn), observeRTT)
	if sample == nil {
		return func() int { return 0 }
	}
	return muxPressureSampler(sample, interval)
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
	var mu sync.Mutex
	var sampled time.Time
	var penalty int
	var backlogged bool
	return func() int {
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
}
