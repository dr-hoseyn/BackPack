package mptcpmux

import (
	"errors"
	"net"
	"sync/atomic"
	"time"
)

// The watcher is the only writer. Admission and snapshots read immutable
// samples without touching a socket or retaining retired subflow histories.
const samplePeriod = 2 * time.Second

type Estimate struct {
	TX            uint64 `json:"tx_bytes_s"`
	RX            uint64 `json:"rx_bytes_s"`
	RetransPPM    uint32 `json:"retransmit_ppm"`
	State         string `json:"health"`
	Weight        int    `json:"weight"`
	baseline      uint64
	normalRTT     uint32
	blocked, slow int
}

type sample struct {
	at                                time.Time
	paths                             []Path
	surviving, reliable               int
	delay, congestion                 int
	capacity                          int
	created, retired, stalls, resumed uint64
	pending                           time.Time
	resumeMS                          int64
}

func (s *sample) find(id uint32) *Path {
	if s != nil {
		for i := range s.paths {
			if s.paths[i].Identified && s.paths[i].ID == id {
				return &s.paths[i]
			}
		}
	}
	return nil
}

// Directional counters can be asymmetric. Demand (queued or unacked
// bytes) is essential: a completely silent path is never a stall.
func estimate(p *Path, old *Path, elapsed time.Duration) {
	p.Estimate = Estimate{State: "healthy", Weight: 100, normalRTT: p.RTT}
	valid := old != nil && elapsed > 0 && elapsed <= 3*samplePeriod && p.Acked >= old.Acked &&
		p.Received >= old.Received && p.Retrans >= old.Retrans && p.Segments >= old.Segments
	if valid {
		p.TX = rate(p.Acked-old.Acked, elapsed)
		p.RX = rate(p.Received-old.Received, elapsed)
		p.RetransPPM = uint32(min(uint64(1000000), uint64(p.Retrans-old.Retrans)*1000000/uint64(max(1, p.Segments-old.Segments))))
		p.baseline = old.baseline
		if p.Queue > 0 || p.InFlight > 0 {
			if p.TX == 0 && p.Window != 0 {
				p.blocked = min(3, old.blocked+1)
			}
			if p.Queue > 0 && p.TX < p.baseline/2 {
				p.slow = min(3, old.slow+1)
			}
		}
		if p.TX > 0 {
			if p.baseline == 0 {
				p.baseline = p.TX
			} else {
				p.baseline = (7*p.baseline + p.TX) / 8
			}
		}
		if old.normalRTT > 0 {
			p.normalRTT = uint32((7*uint64(old.normalRTT) + uint64(p.RTT)) / 8)
		}
	}
	switch {
	case p.blocked >= 2:
		p.State, p.Weight = "stalled", 0
	case p.Identified && p.Window == 0 && (p.Queue > 0 || p.InFlight > 0):
		p.State, p.Weight = "receiver_limited", 5
	case p.CAState >= 2 || p.Lost > 0 || p.RetransPPM >= 10000 || p.Queue >= 256<<10 || p.CWND > 0 && p.InFlight >= p.CWND:
		p.State, p.Weight = "congested", 20
	case p.slow >= 2:
		p.State, p.Weight = "degraded", 35
	case uint64(p.RTT) > 2*uint64(p.normalRTT)+5000:
		p.State, p.Weight = "latency_spike", 75
	case p.blocked == 1:
		p.State, p.Weight = "pending", 60
	}
	// Ramp back up after a bad interval. A single spike never retires a path.
	if valid {
		p.Weight = min(p.Weight, old.Weight+20)
	}
}

func rate(delta uint64, elapsed time.Duration) uint64 {
	// Reject implausible counter discontinuities rather than overflowing an EWMA.
	return uint64(min(1e12, float64(delta)/elapsed.Seconds()))
}

func measure(prev *sample, paths []Path, now time.Time) *sample {
	s := &sample{at: now, paths: paths, delay: 10000, congestion: 1000}
	var elapsed time.Duration
	if prev != nil {
		elapsed = now.Sub(prev.at)
		if elapsed <= 0 {
			return prev
		}
		s.created, s.retired, s.stalls, s.resumed = prev.created, prev.retired, prev.stalls, prev.resumed
		s.pending, s.resumeMS = prev.pending, prev.resumeMS
		for _, p := range prev.paths {
			if p.Identified && s.find(p.ID) == nil {
				s.retired++
			}
		}
	}
	progress := false
	for i := range paths {
		p := &paths[i]
		var old *Path
		if p.Identified {
			old = prev.find(p.ID)
			if old == nil {
				s.created++
			}
		}
		estimate(p, old, elapsed)
		if p.Weight == 0 {
			if old != nil && old.Weight > 0 {
				s.stalls++
			}
			continue
		}
		if p.TX > 0 || p.RX > 0 {
			progress = true
		}
		s.surviving++
		if p.Weight >= 60 {
			s.reliable++
		}
		// Penalize pressure even when a short SRTT suggests a fast link.
		cost := 100 - p.Weight + int(min(100, p.Queue/4096)) + int(min(100, uint64(p.InFlight)*50/uint64(max(1, p.CWND)))) + int(p.RetransPPM/20000)
		delay := int(min(2000, (uint64(p.RTT)+2*uint64(p.RTTVar))/1000))
		if p.RTT == 0 {
			delay = 2000
		}
		s.delay = min(s.delay, delay+cost*4)
		s.congestion = min(s.congestion, cost)
		speed := max(p.TX, p.RX, min(p.Delivery, uint64(1e12)))
		s.capacity += int(min(10000, speed/125000+1)) * p.Weight / 100
	}
	if prev != nil && (s.stalls > prev.stalls || s.retired > prev.retired) && s.pending.IsZero() {
		s.pending = now
	}
	if !s.pending.IsZero() && now.After(s.pending) && progress {
		s.resumed++
		s.resumeMS = now.Sub(s.pending).Milliseconds()
		s.pending = time.Time{}
	}
	return s
}

func ValidateScheduler(mode string, port int) error {
	if port < 0 || port > 65535 {
		return errors.New("invalid mptcp_interactive_port")
	}
	switch mode {
	case "", "adaptive", "min-rtt", "throughput", "congestion", "backup":
		return nil
	}
	return errors.New("invalid mptcp_scheduler")
}

// Admission ranks whole verified sockets for new streams. Linux decides
// which subflow transmits a byte and when reinjection is safe.
type Admission struct {
	mode     string
	current  *atomic.Pointer[sample]
	selected atomic.Uint64
}

func NewAdmission(conn net.Conn, mode string) *Admission {
	c, ok := conn.(*connection)
	if !ok {
		return nil
	}
	if mode == "" {
		mode = "adaptive"
	}
	a := &Admission{mode: mode, current: &c.latest}
	c.admission.Store(a)
	return a
}

func (a *Admission) Selected() { a.selected.Add(1) }

func (a *Admission) Cost(now time.Time, interactive bool, load, bulk int) int {
	s := a.current.Load()
	if s == nil || now.Before(s.at) || now.Sub(s.at) > 3*samplePeriod {
		return 800000
	}
	if s.surviving == 0 {
		return 900000
	}
	// Inverse effective capacity yields proportional distribution as slots
	// fill. Quantize small differences so readiness order breaks close ties.
	load = min(load, 50000)
	throughput := min(100000, (load+1)*1024/max(1, s.capacity))
	penalty := s.congestion * 8
	if s.congestion >= 75 {
		penalty += 150000
	}
	var score int
	switch a.mode {
	case "min-rtt":
		score = s.delay + load/8
	case "throughput":
		score = throughput
	case "congestion":
		score = s.congestion*16 + load
	case "backup":
		score = s.delay + load
		if s.reliable < 2 {
			score += 10000
		}
	default:
		if interactive {
			score = s.delay*4 + min(bulk, 1000)*100 + load
		} else {
			score = s.delay + throughput + min(bulk, 1000)*8
		}
	}
	return 1 + penalty + score
}
