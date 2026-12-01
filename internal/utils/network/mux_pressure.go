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

const wsMuxSampleInterval = 50 * time.Millisecond

// WSMuxPressure observes a congestion change before another short-connection
// burst can reuse a stale healthy sample. Only admission requests sample it;
// this does not poll idle carriers or add work to application copies.
func WSMuxPressure(conn net.Conn, rankRTT bool) (pressure func() int, rtt func() time.Duration) {
	if !rankRTT {
		return muxPressure(conn, wsMuxSampleInterval), nil
	}
	var estimate muxRTTEstimate
	sample := newTCPMuxPressureReader(tcpMuxPressureConn(conn), estimate.observe)
	if sample == nil {
		return func() int { return 0 }, nil
	}
	return muxPressureSampler(sample, wsMuxSampleInterval), estimate.rtt
}

type muxRTTEstimate struct {
	smoothed  time.Duration
	published atomic.Int64
	direction int
}

// Kernel SRTT already smooths packet timings. An EWMA and a small deadband on
// the published estimate keep ordinary fluctuations out of carrier ranking.
// The pressure sampler serializes observations and clears failed samples.
func (e *muxRTTEstimate) observe(sample time.Duration) {
	const deadband = 4 * time.Millisecond
	if sample == 0 || e.smoothed == 0 {
		e.smoothed = sample
		e.published.Store(int64(sample))
		e.direction = 0
		return
	}
	e.smoothed += (sample - e.smoothed) / 4
	published := e.rtt()
	direction := 0
	switch {
	case e.smoothed-published >= deadband && sample-published >= deadband:
		direction = 1
	case published-e.smoothed >= deadband && published-sample >= deadband:
		direction = -1
	}
	// A spike must be followed by another measurement in the same direction.
	// The EWMA alone can remain elevated after a single extreme observation.
	if direction != 0 && direction == e.direction {
		e.published.Store(int64(e.smoothed))
		direction = 0
	}
	e.direction = direction
}

func (e *muxRTTEstimate) rtt() time.Duration {
	return time.Duration(e.published.Load())
}

func muxPressure(conn net.Conn, interval time.Duration) func() int {
	sample := newTCPMuxPressureReader(tcpMuxPressureConn(conn), nil)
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
