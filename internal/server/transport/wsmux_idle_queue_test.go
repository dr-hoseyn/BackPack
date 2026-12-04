package transport

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/metrics"
)

func TestWSSMuxIdleRetirementPreservesCapacityForQueuedUsers(t *testing.T) {
	for _, tt := range []struct {
		name      string
		localIdle bool
	}{
		{name: "peer uses aggregate traffic"},
		{name: "peer negotiated local idle", localIdle: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := listenerRecoveryServer(t, config.WSSMUX, "127.0.0.1:0", t.Context())
			g := s.newGen(s.run.context())
			s.countGeneration(g.ctx, &s.sessionCounter, 2)
			in, out := metrics.Traffic()
			g.idleTraffic.quiet(time.Now().Add(-time.Minute), in, out)
			entry := pooledMuxSession{owner: g.ctx, localIdle: tt.localIdle, idleFloor: 1}

			// A recently accepted user may still be queued even though no
			// payload has passed through the tunnel during the idle window.
			request := LocalTCPConn{timeCreated: nowMillis(), remoteAddr: "127.0.0.1:8081"}
			if !g.localChannel.push(request, nil) {
				t.Fatal("could not queue user")
			}
			if s.retireIdleCarrier(g, entry) || atomic.LoadInt32(&s.sessionCounter) != 2 {
				t.Fatal("WSSMux retired spare capacity while a user was waiting")
			}
			if queued, ok := g.localChannel.pop(); !ok || queued.remoteAddr != request.remoteAddr {
				t.Fatal("retirement check consumed the waiting user")
			}
			if !s.retireIdleCarrier(g, entry) || atomic.LoadInt32(&s.sessionCounter) != 1 {
				t.Fatal("excess carrier did not retire after the queue emptied")
			}
			if s.retireIdleCarrier(g, entry) || atomic.LoadInt32(&s.sessionCounter) != 1 {
				t.Fatal("retirement dropped below the negotiated pool floor")
			}
		})
	}
}
