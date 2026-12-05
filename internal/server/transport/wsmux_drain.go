package transport

import (
	"context"
	"io"
	"maps"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/xtaci/smux"
)

// wsMuxDrain keeps the scheduler's hot path independent of filesystem IO.
// When the operator removes the file, all carriers resume normal admission.
type wsMuxDrain struct {
	peers    atomic.Pointer[map[netip.AddrPort]struct{}]
	mu       sync.Mutex
	carriers map[*smux.Session]wsMuxDrainCarrier
}

type wsMuxDrainCarrier struct {
	owner  context.Context
	marked func() bool
}

// track covers a carrier's worker lifetime, including when it is off the ready
// list opening a stream or using all of its stream slots.
func (d *wsMuxDrain) track(carrier pooledMuxSession) func() {
	d.mu.Lock()
	if d.carriers == nil {
		d.carriers = make(map[*smux.Session]wsMuxDrainCarrier)
	}
	session := carrier.Session
	d.carriers[session] = wsMuxDrainCarrier{owner: carrier.owner, marked: carrier.draining}
	d.mu.Unlock()
	return func() {
		d.mu.Lock()
		delete(d.carriers, session)
		d.mu.Unlock()
	}
}

func (d *wsMuxDrain) capacity() (eligible int32, draining bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if peers := d.peers.Load(); peers == nil || len(*peers) == 0 {
		return 0, false
	}
	for session, carrier := range d.carriers {
		if session.IsClosed() || carrier.owner.Err() != nil {
			continue
		}
		if carrier.marked != nil && carrier.marked() {
			draining = true
		} else {
			eligible++
		}
	}
	return eligible, draining
}

func (d *wsMuxDrain) forPeer(remote string) func() bool {
	peer, err := netip.ParseAddrPort(remote)
	if err != nil {
		return nil
	}
	return func() bool {
		peers := d.peers.Load()
		if peers == nil {
			return false
		}
		_, marked := (*peers)[peer]
		return marked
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

// A nil map means the marker is absent. Apply the result under the same queue
// lock as pop so the change has a defined order relative to assignments.
func (d *wsMuxDrain) store(peers map[netip.AddrPort]struct{}) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if peers == nil {
		d.peers.Store(nil)
		return
	}
	d.peers.Store(&peers)
}

func (s *WsMuxTransport) applyDrain(g *wsMuxGen, peers map[netip.AddrPort]struct{}) {
	g.localChannel.applyDrain(func() { g.drain.store(peers) })
	s.recheckDrainCapacity(g)
}

// Keep serving streams on drained carriers within the physical ceiling.
// Only extra requests caused by the drain policy require a free local slot.
func (g *wsMuxGen) drainCapacity() (eligible int32, draining bool) {
	if g.drain == nil || (g.admissionSlots != nil && len(g.admissionSlots) == cap(g.admissionSlots)) {
		return 0, false
	}
	return g.drain.capacity()
}

func (s *WsMuxTransport) recheckDrainCapacity(g *wsMuxGen) {
	if eligible, draining := g.drainCapacity(); draining {
		created := g.localChannel.latestQueuedAdmission()
		if created != 0 && muxNeedsCapacity(atomic.LoadInt32(&s.streamCounter), eligible, s.config.MuxCon, s.logger) {
			s.retryCapacityRequest(g, created+pairingTimeout.Milliseconds())
		}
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
