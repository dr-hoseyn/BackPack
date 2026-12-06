package transport

import (
	"context"
	"io"
	"maps"
	"net/netip"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
)

// wsMuxDrain keeps the scheduler's hot path independent of filesystem IO.
// When the operator removes the file, all carriers resume normal admission.
type wsMuxDrain struct {
	peers atomic.Pointer[map[netip.AddrPort]struct{}]
	// Counts change with sessionCounter under the transport's counterMutex.
	liveByPeer map[netip.AddrPort]int32
	draining   int32
	retiring   <-chan struct{} // counted out but still holds its physical slot
	wakeup     chan struct{}
}

func (d *wsMuxDrain) marked(peer netip.AddrPort) bool {
	peers := d.peers.Load()
	if peers == nil {
		return false
	}
	_, marked := (*peers)[peer]
	return marked
}

func (d *wsMuxDrain) countCarrier(peer netip.AddrPort, delta int32) {
	if !peer.IsValid() {
		return
	}
	if live := d.liveByPeer[peer] + delta; live != 0 {
		d.liveByPeer[peer] = live
	} else {
		delete(d.liveByPeer, peer)
	}
	if d.marked(peer) {
		d.draining += delta
	}
}

func (d *wsMuxDrain) watch(ctx context.Context, path string, log *logrus.Logger, apply func(map[netip.AddrPort]struct{})) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			peers, ok := readWSMuxDrain(path, log)
			if !ok {
				continue
			}
			// The watcher is the only writer after initialization.
			// Compare operator data before taking the admission lock.
			previous := d.peers.Load()
			if (previous == nil && peers == nil) || (previous != nil && peers != nil && maps.Equal(*previous, peers)) {
				continue
			}
			apply(peers)
		}
	}
}

// A nil map means the marker is absent. The queue lock orders the policy
// change against assignments, and counterMutex orders it against live counts.
func (d *wsMuxDrain) store(peers map[netip.AddrPort]struct{}) {
	d.draining = 0
	for peer := range peers {
		d.draining += d.liveByPeer[peer]
	}
	if peers == nil {
		d.peers.Store(nil)
	} else {
		d.peers.Store(&peers)
	}
}

func (s *WsMuxTransport) applyDrain(g *wsMuxGen, peers map[netip.AddrPort]struct{}) {
	g.localChannel.applyDrain(func() {
		s.counterMutex.Lock()
		defer s.counterMutex.Unlock()
		g.drain.store(peers)
	})
	g.notifyDrainCapacity()
}

// Closing can happen under the seat lock or before a worker even starts.
// Neither the wire close nor the caller should wait for a queue reconciliation.
func (g *wsMuxGen) releaseAdmissionSlot(released chan struct{}) {
	<-g.admissionSlots
	if released != nil {
		close(released)
	}
	if g.capacityRequests != nil {
		g.capacityRequests.notify()
	}
	g.notifyDrainCapacity()
}

func (g *wsMuxGen) notifyDrainCapacity() {
	if g.drain != nil {
		select {
		case g.drain.wakeup <- struct{}{}:
		default:
		}
	}
}

func (g *wsMuxGen) hasAdmissionHeadroom() bool {
	return g.admissionSlots == nil || len(g.admissionSlots) < cap(g.admissionSlots)
}

// Read only while holding counterMutex. A premature request while draining
// at the ceiling can put the client's route into an admission cooldown.
func (g *wsMuxGen) capacityForNewUser(live int32) (eligible int32, canRequest bool) {
	if g.drain == nil || g.drain.draining == 0 {
		return live, true
	}
	return live - g.drain.draining, g.hasAdmissionHeadroom()
}

func (s *WsMuxTransport) reconcileDrainCapacity(g *wsMuxGen) {
	for {
		select {
		case <-g.ctx.Done():
			return
		case <-g.drain.wakeup:
			s.recheckDrainCapacity(g)
		}
	}
}

func (s *WsMuxTransport) recheckDrainCapacity(g *wsMuxGen) {
	created := g.localChannel.latestQueuedAdmission()
	if created == 0 {
		return
	}
	s.counterMutex.Lock()
	hasHeadroom := g.hasAdmissionHeadroom()
	eligible := atomic.LoadInt32(&s.sessionCounter) - g.drain.draining
	draining := g.drain.draining
	streams := atomic.LoadInt32(&s.streamCounter)
	s.counterMutex.Unlock()
	deadline := created + pairingTimeout.Milliseconds()
	if g.ctx.Err() != nil || nowMillis() >= deadline || !muxNeedsCapacity(streams, eligible, s.config.MuxCon, s.logger) {
		return
	}
	if hasHeadroom {
		g.capacityRequests.offerOnce(deadline)
	} else if draining > 0 {
		g.localChannel.wakeIdleDrainingCarrier()
	}
}

func readWSMuxDrain(path string, log *logrus.Logger) (map[netip.AddrPort]struct{}, bool) {
	info, err := os.Stat(path)
	if os.IsNotExist(err) {
		return nil, true
	}
	if err != nil {
		log.Debugf("read WSSMux drain peers: %v", err)
		return nil, false
	}
	if !info.Mode().IsRegular() {
		return nil, false
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer file.Close()
	const maxSize = 16 << 10
	body, err := io.ReadAll(io.LimitReader(file, maxSize+1))
	if err != nil || len(body) > maxSize {
		log.Debug("invalid WSSMux drain peers file")
		return nil, false
	}
	peers := make(map[netip.AddrPort]struct{})
	for _, addr := range strings.Fields(string(body)) {
		peer, err := netip.ParseAddrPort(addr)
		if err != nil {
			log.Debugf("invalid WSSMux drain peer: %q", addr)
			return nil, false
		}
		peers[peer] = struct{}{}
	}
	return peers, true
}
