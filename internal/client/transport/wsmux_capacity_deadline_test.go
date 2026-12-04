package transport

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils/network"
)

func TestWSSMuxCoalescedCapacityUsesTheLatestRequestDeadline(t *testing.T) {
	for _, tt := range []struct {
		name        string
		newRequests int
		wantDials   uint64
	}{
		{name: "only expired demand"},
		{name: "fresh demand still waiting", newRequests: 8, wantDials: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// The invalid address lets us count a real dial attempt
				// without leaving the synthetic clock's test bubble.
				const addr = "missing-port"
				client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX,
					Endpoints: network.NewEndpoints(addr), EdgeIP: "127.0.0.1",
					ConnPoolSize: 1, MaxSessions: 1, DialTimeOut: time.Second}, silentLogger())
				defer func() { client.state.Stop(); client.state.Wait() }()
				atomic.StoreInt32(&client.poolConnections, 1)

				request := client.control().asked
				request(time.Now())
				synctest.Wait()
				time.Sleep(controlwire.ForwardPairingTimeout - 100*time.Millisecond)
				for range tt.newRequests {
					request(time.Now())
				}
				synctest.Wait()

				// Free capacity after the first request has expired but
				// before the newly arrived requests expire.
				time.Sleep(200 * time.Millisecond)
				atomic.StoreInt32(&client.poolConnections, 0)
				client.notifyPoolSlotRelease()
				synctest.Wait()

				var dials uint64
				for _, route := range client.dataRoutes.snapshot([]string{addr}) {
					dials += route.Attempts
				}
				if dials != tt.wantDials {
					t.Fatalf("started %d dials after freeing capacity, want %d", dials, tt.wantDials)
				}
			})
		})
	}
}
