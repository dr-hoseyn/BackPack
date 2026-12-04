package transport

import (
	"sync"
	"time"
)

func muxIdleLongEnough(slots, activity <-chan struct{}, idleSince *time.Time, timeout time.Duration) bool {
	// Each relay publishes completion before returning its slot. Once
	// there are no slots in use, the final completion is visible here.
	if len(slots) != 0 {
		return false
	}
	select {
	case <-activity:
		*idleSince = time.Now()
		return false
	default:
		return time.Since(*idleSince) >= timeout
	}
}

// Do not recycle warm TCP capacity during ongoing transfers: that reserve is
// what keeps fresh users away from a busy connection's loss-recovery queue.
// Idle-session timers share this sampler, so no goroutine or per-byte clock
// read is added. A first observation starts the quiet period conservatively.
type muxIdleTraffic struct {
	mu      sync.Mutex
	in, out uint64
	since   time.Time
}

func (p *muxIdleTraffic) quiet(now time.Time, in, out uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.since.IsZero() || in != p.in || out != p.out {
		p.in, p.out, p.since = in, out, now
		return false
	}
	return now.Sub(p.since) >= 30*time.Second
}
