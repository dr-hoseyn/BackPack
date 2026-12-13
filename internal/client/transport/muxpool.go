package transport

import (
	"net"
	"sync"
	"time"

	"github.com/backpack/backpack/internal/utils/network"

	"github.com/xtaci/smux"
)

// Sampling once per pool tick keeps bookkeeping out of each stream's hot path.
// Entries live exactly as long as the session handler, including reconnects.
type muxPoolSessions struct {
	mu       sync.Mutex
	sessions map[*smux.Session]muxRetirement
}

type muxRetirement struct {
	supported bool
	localIdle bool
	socket    net.Conn
}

func (p *muxPoolSessions) add(session *smux.Session, retirement, localIdle bool, socket net.Conn) func() {
	p.mu.Lock()
	if p.sessions == nil {
		p.sessions = make(map[*smux.Session]muxRetirement)
	}
	p.sessions[session] = muxRetirement{supported: retirement, localIdle: localIdle, socket: socket}
	p.mu.Unlock()
	return func() {
		p.mu.Lock()
		delete(p.sessions, session)
		p.mu.Unlock()
	}
}

func (p *muxPoolSessions) hasLiveCarrier() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for session := range p.sessions {
		if !session.IsClosed() {
			return true
		}
	}
	return false
}

func (p *muxPoolSessions) snapshot() (active, total int, retirement, localIdle bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	retirement = len(p.sessions) > 0
	localIdle = retirement
	for session, policy := range p.sessions {
		total++
		if session.NumStreams() > 0 {
			active++
		}
		retirement = retirement && policy.supported
		localIdle = localIdle && policy.localIdle
	}
	return
}

// Sample a bounded set of active carriers on sizing ticks. Copy the sockets
// before calling TCP_INFO so sessions can register and exit independently.
func (p *muxPoolSessions) tcpPressure(hybrid bool) (sampled, pressured bool) {
	var sockets [16]net.Conn
	n := 0
	p.mu.Lock()
	for session, policy := range p.sessions {
		if policy.socket != nil && session.NumStreams() > 0 {
			sockets[n] = policy.socket
			n++
			if n == len(sockets) {
				break
			}
		}
	}
	p.mu.Unlock()

	var measured, busy int
	for _, socket := range sockets[:n] {
		sample := network.SampleMuxTCP(socket)
		var seen, stalled bool
		if hybrid {
			seen, stalled = network.HybridPoolPressure(socket)
		}
		if !sample.Available && !seen {
			continue
		}
		measured++
		threshold := min(50*time.Millisecond, max(10*time.Millisecond, time.Duration(sample.MinRTTUS)*time.Microsecond/2))
		if stalled || sample.QueueDelay >= threshold {
			busy++
		}
	}
	return measured > 0, busy > 0 && busy*2 >= measured
}
