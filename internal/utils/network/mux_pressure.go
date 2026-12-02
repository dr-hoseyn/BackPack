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

const (
	wsMuxSampleInterval = 50 * time.Millisecond
	// Allow an idle slot in a 128-carrier pool more than a full turn at the
	// normal admission rate, but stop reusing an estimate indefinitely.
	wsMuxRTTMaxAge = 5 * time.Second
)

var wsMuxRTTEpoch = time.Now()

// WSMuxPressure observes a congestion change before another short-connection
// burst can reuse a stale healthy sample. Only admission requests sample it;
// this does not poll idle carriers or add work to application copies.
func WSMuxPressure(conn net.Conn, rankRTT bool) (pressure func() int, rtt func(time.Time) time.Duration) {
	if !rankRTT {
		return muxPressure(conn, wsMuxSampleInterval), nil
	}
	pressureAt, rtt := WSMuxPressureAt(conn, true)
	return func() int {
		pressure, _ := pressureAt(time.Now())
		return pressure
	}, rtt
}

// WSMuxPressureAt shares a scheduler pass's timestamp and reports whether a
// new TCP observation could have changed the RTT estimate.
func WSMuxPressureAt(conn net.Conn, rankRTT bool) (func(time.Time) (int, bool), func(time.Time) time.Duration) {
	var estimate muxRTTEstimate
	var observe func(time.Duration)
	var rtt func(time.Time) time.Duration
	if rankRTT {
		observe, rtt = estimate.observe, estimate.rtt
	}
	sample := newTCPMuxPressureReader(tcpMuxPressureConn(conn), observe)
	if sample == nil {
		return func(time.Time) (int, bool) { return 0, false }, nil
	}
	return muxPressureSamplerAt(sample, wsMuxSampleInterval), rtt
}

type muxRTTEstimate struct {
	smoothed  time.Duration
	published atomic.Int64
	observed  atomic.Int64
	direction int
}

// Kernel SRTT already smooths packet timings. An EWMA and a small deadband on
// the published estimate keep ordinary fluctuations out of carrier ranking.
// The pressure sampler serializes observations and clears failed samples.
func (e *muxRTTEstimate) observe(sample time.Duration) {
	e.observeAt(sample, time.Now())
}

func (e *muxRTTEstimate) observeAt(sample time.Duration, now time.Time) {
	const deadband = 4 * time.Millisecond
	if sample <= 0 {
		e.smoothed, e.direction = 0, 0
		e.published.Store(0)
		e.observed.Store(0)
		return
	}
	stamp := int64(now.Sub(wsMuxRTTEpoch)) + 1
	previous := e.observed.Load()
	if previous == 0 || stamp-previous >= int64(wsMuxRTTMaxAge) {
		e.smoothed = sample
		e.published.Store(int64(sample))
		e.direction = 0
		e.observed.Store(stamp)
		return
	}
	e.smoothed += (sample - e.smoothed) / 4
	published := time.Duration(e.published.Load())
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
	e.observed.Store(stamp)
}

// A negative result distinguishes an expired estimate from an unavailable one.
func (e *muxRTTEstimate) rtt(now time.Time) time.Duration {
	stamp := e.observed.Load()
	if stamp == 0 {
		return 0
	}
	if int64(now.Sub(wsMuxRTTEpoch))+1-stamp >= int64(wsMuxRTTMaxAge) {
		return -1
	}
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
	read := muxPressureSamplerAt(sample, interval)
	return func() int {
		pressure, _ := read(time.Now())
		return pressure
	}
}

func muxPressureSamplerAt(sample func() (int, bool), interval time.Duration) func(time.Time) (int, bool) {
	var mu sync.Mutex
	var sampled time.Time
	var penalty int
	var backlogged bool
	return func(now time.Time) (int, bool) {
		mu.Lock()
		defer mu.Unlock()
		refreshed := sampled.IsZero() || now.Sub(sampled) >= interval
		if refreshed {
			sampled = now
			next, queued := sample()
			// The last rate sample may come from an idle heartbeat. Confirm
			// the backlog at the next sample before displacing warm capacity.
			if queued && !backlogged {
				next = min(next, 8)
			}
			penalty, backlogged = next, queued
		}
		return penalty, refreshed
	}
}
