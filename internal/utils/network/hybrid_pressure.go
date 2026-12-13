package network

import (
	"net"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
)

// HybridPressure feeds Linux subflow health to the existing carrier queue.
// It only influences new stream placement. Linux owns packet scheduling,
// retransmission and path recovery on the live MPTCP socket.
func HybridPressure(conn net.Conn, rankRTT bool) (func() int, func(time.Time) time.Duration) {
	raw, ok := tcpMuxPressureConn(conn).(*net.TCPConn)
	if !ok {
		if rankRTT {
			return WSMuxPressureWithRTT(conn)
		}
		return WSMuxPressure(conn), nil
	}
	tcp := newTCPMuxPressureReader(raw, nil)
	var health hybridHealth
	var estimate muxRTTEstimate
	scratch := make([]mptcpmux.Path, 0, 2)
	// muxPressureSampler serializes the sample and scratch reuse. No
	// kernel polling when the carrier is idle or during stream copies.
	pressure := muxPressureSampler(func() (int, bool) {
		backlog, queued := 0, false
		if tcp != nil {
			backlog, queued = tcp()
		}
		paths, err := mptcpmux.InspectInto(raw, scratch)
		if err != nil {
			if rankRTT {
				estimate.observe(0)
			}
			return backlog, queued
		}
		scratch = paths[:0]
		penalty, rtt := health.observe(paths, time.Now())
		if rankRTT {
			estimate.observe(rtt)
		}
		return max(backlog, penalty), queued
	}, wsMuxSampleInterval)
	if rankRTT {
		return pressure, estimate.rtt
	}
	return pressure, nil
}

type hybridHealth struct{ lastMulti time.Time }

// Never subtract counters by subflow index. Linux may renumber subflows
// after withdrawal. Ignore idle siblings when computing in-flight latency.
func (h *hybridHealth) observe(paths []mptcpmux.Path, now time.Time) (int, time.Duration) {
	if len(paths) == 0 {
		return 0, 0
	}
	penalty := 0
	if len(paths) > 1 {
		h.lastMulti = now
	} else if !h.lastMulti.IsZero() && now.Sub(h.lastMulti) < wsMuxRTTMaxAge {
		// A recently degraded carrier should yield to a healthy sibling,
		// but a steady single-path connection is still eligible.
		penalty = 4
	}
	var fastest, slowest, activeMin time.Duration
	for _, p := range paths {
		rtt := time.Duration(p.RTTUS) * time.Microsecond
		if rtt > 0 && (fastest == 0 || rtt < fastest) {
			fastest = rtt
		}
		if p.Unacked == 0 {
			continue
		}
		if p.Retransmits != 0 {
			penalty = max(penalty, 16)
		} else if p.Lost != 0 {
			penalty = max(penalty, 8)
		}
		if rtt > 0 && (activeMin == 0 || rtt < activeMin) {
			activeMin = rtt
		}
		slowest = max(slowest, rtt)
	}
	if slowest == 0 {
		return penalty, fastest
	}
	// Avoid a busy carrier with a large delay spread between active
	// subflows. A slow idle backup alone contributes no penalty.
	skew := slowest - activeMin
	return max(penalty, min(6, int(skew/(10*time.Millisecond)))), slowest
}
