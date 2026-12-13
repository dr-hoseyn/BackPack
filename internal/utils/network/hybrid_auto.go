package network

import (
	"net"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
)

// Use the fastest established path. A slow idle backup is not evidence
// that every stream on the carrier is delayed.
func hybridDelay(conn net.Conn) (time.Duration, bool) {
	raw, ok := tcpMuxPressureConn(conn).(*net.TCPConn)
	if !ok {
		return 0, false
	}
	var scratch [2]mptcpmux.Path
	paths, err := mptcpmux.InspectInto(raw, scratch[:0])
	if err != nil {
		return 0, false
	}
	var best uint32
	for _, p := range paths {
		if p.RTTUS > 0 && (best == 0 || p.RTTUS < best) {
			best = p.RTTUS
		}
	}
	return time.Duration(best) * time.Microsecond, hybridStalled(paths)
}

const hybridLongRTT = 60 * time.Millisecond

// A session's sender is the only observer. Admission goroutines read the
// published bit, never mutable config. Do not retain connection histories.
type hybridSenderTrend struct {
	next    time.Time
	changes int
}

func (s *hybridSenderTrend) observe(flag *atomic.Bool, rtt time.Duration, stalled bool, initial bool) {
	high := rtt >= hybridLongRTT || stalled
	low := rtt > 0 && rtt <= 35*time.Millisecond && !stalled
	if high == flag.Load() || (!low && !high) {
		s.changes = 0
		return
	}
	s.changes++
	if initial || s.changes >= 2 {
		flag.Store(high)
		s.changes = 0
	}
}

func tuneHybridSender(carrier net.Conn, flag *atomic.Bool, previous func(time.Time)) func(time.Time) {
	trend := hybridSenderTrend{}
	sample := func(now time.Time, initial bool) {
		rtt, stalled := hybridDelay(carrier)
		trend.observe(flag, rtt, stalled, initial)
		trend.next = now.Add(time.Second)
	}
	sample(time.Now(), true)
	return func(now time.Time) {
		if previous != nil {
			previous(now)
		}
		if !now.Before(trend.next) {
			sample(now, false)
		}
	}
}

// HybridWindow is collected once per sizing tick from active carriers.
// Count every stream but bound expensive socket inspection independently.
type HybridWindow struct {
	streams, probes, measured, delayed int
}

func (w *HybridWindow) Add(c net.Conn, streams int) {
	if streams <= 0 {
		return
	}
	w.streams += streams
	if w.probes >= 16 {
		return
	}
	w.probes++
	rtt, stalled := hybridDelay(c)
	if rtt == 0 && !stalled {
		return
	}
	w.measured++
	if rtt >= hybridLongRTT || stalled {
		w.delayed++
	}
}

// HybridPool is owned by a single pool maintainer. Only two consecutive
// agreeing samples change the preference. The caller retains its dial,
// CPU, idle retirement and route circuit breaker limits.
type HybridPool struct {
	candidate, target int
	last              time.Time
}

func (p *HybridPool) Target(now time.Time, w HybridWindow, mbps, floor, ceiling int) (int, bool) {
	if w.measured == 0 || w.streams == 0 || w.streams > 64 {
		*p = HybridPool{}
		return 0, false
	}
	target := 2
	switch {
	case w.measured >= 2 && w.delayed == w.measured:
		// If every sampled carrier is delayed, limit head-of-line
		// blocking between independent streams. Keep the smaller
		// preference for mixed observations or a lone measurement.
		// A dedicated carrier for every one of 16 streams improved
		// throughput but extended loss-recovery pauses in the lab.
		target = min(14, w.streams)
	case w.delayed*2 >= w.measured:
		target = min(10, w.streams)
	case mbps >= 128 && mbps/w.streams >= 32:
		target = min(3, w.streams)
	}
	target = max(floor, min(ceiling, target))
	if now.Sub(p.last) > 3*time.Second || p.last.IsZero() {
		p.candidate = 0
		p.target = floor
	}
	if p.candidate == target {
		p.target = target
	}
	p.last, p.candidate = now, target
	return p.target, true
}
