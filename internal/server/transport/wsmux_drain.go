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

func (d *wsMuxDrain) watch(ctx context.Context, path string, log *logrus.Logger, q *muxLocalQueue) {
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
			q.applyDrain(func() { d.store(peers) })
		}
	}
}

// A nil map means the marker is absent. Apply the result under the same queue
// lock as pop so the change has a defined order relative to assignments.
func (d *wsMuxDrain) store(peers map[netip.AddrPort]struct{}) {
	if peers == nil {
		d.peers.Store(nil)
		return
	}
	d.peers.Store(&peers)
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
