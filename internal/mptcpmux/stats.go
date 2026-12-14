package mptcpmux

import (
	"sync"
	"sync/atomic"
	"time"
)

// Path counters cover only the lifetime of a live kernel subflow. Its index
// in the kernel list can change when another subflow exits.
type Path struct {
	Estimate
	ID          uint32 `json:"id"`
	Identified  bool   `json:"identified"`
	RTT         uint32 `json:"rtt_us"`
	RTTVar      uint32 `json:"rtt_variation_us"`
	CWND        uint32 `json:"cwnd_segments"`
	InFlight    uint32 `json:"unacked_segments"`
	Lost        uint32 `json:"lost_segments"`
	Queue       uint32 `json:"notsent_bytes"`
	Delivery    uint64 `json:"delivery_bytes_s"`
	Reordered   uint32 `json:"reorder_events"`
	Window      uint32 `json:"send_window_bytes"`
	Segments    uint32 `json:"data_segments_out"`
	CAState     uint8  `json:"ca_state"`
	Acked       uint64 `json:"acked_bytes"`
	Received    uint64 `json:"received_bytes"`
	Retrans     uint32 `json:"retransmissions"`
	Retransmits uint8  `json:"rto_retries"`
}

type Socket struct {
	Scheduler     string `json:"scheduler,omitempty"`
	Decisions     uint64 `json:"admissions"`
	Created       uint64 `json:"observed_creations"`
	Retired       uint64 `json:"observed_retirements"`
	Stalls        uint64 `json:"stall_events"`
	Resumed       uint64 `json:"progress_after_event"`
	ResumeMS      int64  `json:"last_progress_delay_ms"`
	ActivePaths   int    `json:"usable_paths"`
	SampleAgeMS   int64  `json:"sample_age_ms"`
	Local         string `json:"local"`
	Remote        string `json:"remote"`
	Subflows      []Path `json:"subflows"`
	Streams       int    `json:"streams"`
	ReceiveUsed   int    `json:"receive_used"`
	ReceiveLimit  int    `json:"receive_limit"`
	Congestion    string `json:"congestion_control,omitempty"`
	Backpressured bool   `json:"receive_backpressured"`
}

type Stats struct {
	NamespaceJoinErrors map[string]uint64 `json:"namespace_join_errors,omitempty"`
	Active              int               `json:"active"`
	Sockets             []Socket          `json:"sockets,omitempty"`
	Fallbacks           uint64            `json:"fallbacks"`
	Rejected            uint64            `json:"negotiation_failures"`
	TLSFailures         uint64            `json:"tls_failures"`
	Errors              uint64            `json:"connection_errors"`
	Reconnects          uint64            `json:"reconnects"`
	Unknown             int               `json:"unverified"`
	CPUSeconds          float64           `json:"cpu_seconds,omitempty"`
}

var (
	live                                                    sync.Map
	fallbacks                                               atomic.Uint64
	rejected, handshakeFailures, connectionErrors, controls atomic.Uint64
)

func ControlEstablished() { controls.Add(1) }
func DialFailed()         { connectionErrors.Add(1) }

func Snapshot() *Stats {
	s := &Stats{Fallbacks: fallbacks.Load(), NamespaceJoinErrors: joinErrors(), Rejected: rejected.Load(), TLSFailures: handshakeFailures.Load(), Errors: connectionErrors.Load(), CPUSeconds: cpuSeconds()}
	if n := controls.Load(); n > 0 {
		s.Reconnects = n - 1
	}
	live.Range(func(k, _ any) bool {
		c := k.(*connection)
		paths, err := Inspect(c.tcp)
		if err != nil {
			s.Unknown++
			return true
		}
		socket := Socket{Congestion: c.congestion, Local: c.LocalAddr().String(), Remote: c.RemoteAddr().String(), Subflows: paths}
		if a := c.admission.Load(); a != nil {
			socket.Scheduler = a.mode
			socket.Decisions = a.selected.Load()
		}
		if v := c.latest.Load(); v != nil {
			socket.SampleAgeMS = time.Since(v.at).Milliseconds()
			socket.Created, socket.Retired, socket.Stalls, socket.Resumed, socket.ResumeMS = v.created, v.retired, v.stalls, v.resumed, v.resumeMS
			socket.ActivePaths = v.surviving
			for i := range paths {
				path := &paths[i]
				if old := v.find(path.ID); path.Identified && old != nil && path.Acked >= old.Acked && path.Received >= old.Received && time.Since(v.at) <= 3*samplePeriod {
					path.Estimate = old.Estimate
				} else {
					estimate(path, nil, 0)
				}
			}
		}
		if session := c.session.Load(); session != nil {
			socket.Streams = session.NumStreams()
			socket.ReceiveUsed, socket.ReceiveLimit = session.ReceiveBufferUsage()
			socket.Backpressured = session.ReceiveBackpressured()
		}
		s.Sockets = append(s.Sockets, socket)
		s.Active++
		return true
	})
	return s
}
