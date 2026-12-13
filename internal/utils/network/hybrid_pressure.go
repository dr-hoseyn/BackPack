package network

import (
	"net"
	"os"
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
	adaptive := os.Getenv("BP_HYBRID_HEALTH") == "1"
	var trend hybridTrend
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
			trend = hybridTrend{}
			if rankRTT {
				estimate.observe(0)
			}
			return backlog, queued
		}
		scratch = paths[:0]
		now := time.Now()
		penalty, rtt := health.observe(paths, now)
		if adaptive {
			penalty = max(penalty, trend.observe(paths, now))
		}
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

// Follow one active path only. Never infer loss by subtracting lifetime
// counters across subflows. Two consecutive elevated samples distinguish
// persistent delay from a single burst. Reset after an observation gap.
type hybridTrend struct {
	at       time.Time
	baseline time.Duration
	elevated bool
}

func (h *hybridTrend) observe(paths []mptcpmux.Path, now time.Time) int {
	if len(paths) != 1 || paths[0].Unacked == 0 || paths[0].RTTUS == 0 {
		*h = hybridTrend{}
		return 0
	}
	rtt := time.Duration(paths[0].RTTUS) * time.Microsecond
	if h.at.IsZero() || now.Sub(h.at) >= wsMuxRTTMaxAge {
		*h = hybridTrend{at: now, baseline: rtt}
		return 0
	}
	h.at = now
	delta := rtt - h.baseline
	high := delta >= max(25*time.Millisecond, h.baseline/4)
	penalty := 0
	if high && h.elevated {
		penalty = min(6, int(delta/(10*time.Millisecond)))
	}
	h.elevated = high
	// Slowly relearn a sustained route change. Recover quickly after a spike.
	if delta > 0 {
		h.baseline += delta / 16
	} else {
		h.baseline = rtt
	}
	return penalty
}

// HybridPoolPressure supplements a sizing sample when the generic TCP
// queue alone cannot see a subflow in loss recovery. No background polling.
func HybridPoolPressure(conn net.Conn) (available, pressured bool) {
	raw, ok := tcpMuxPressureConn(conn).(*net.TCPConn)
	if !ok {
		return false, false
	}
	var scratch [2]mptcpmux.Path
	paths, err := mptcpmux.InspectInto(raw, scratch[:0])
	return err == nil, err == nil && hybridStalled(paths)
}

func hybridStalled(paths []mptcpmux.Path) bool {
	// A healthy active sibling can still carry traffic.
	stalled := false
	for _, p := range paths {
		if p.Unacked == 0 {
			continue
		}
		if p.Retransmits == 0 && p.Lost == 0 {
			return false
		}
		stalled = true
	}
	return stalled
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
