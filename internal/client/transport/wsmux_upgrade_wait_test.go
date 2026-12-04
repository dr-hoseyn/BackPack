package transport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
)

func TestWSSMuxCapacityRequestSurvivesDeferralAtTheUpgradeGate(t *testing.T) {
	for _, name := range []string{"active recovery probe", "cached admission limit"} {
		t.Run(name, func(t *testing.T) {
			received := make(chan time.Time, 10)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				received <- time.Now()
				w.Header().Set(network.WSMuxCapacityHeader, "exhausted")
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			addr := server.Listener.Addr().String()
			client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
				Endpoints: network.NewEndpoints(addr), Token: "upgrade-gate-test-token",
				ConnPoolSize: 1, MaxSessions: 4, DialTimeOut: time.Second}, silentLogger())
			defer func() { cancel(); client.WaitStopped() }()
			atomic.StoreInt32(&client.poolConnections, 1)

			// The route looks available when the request starts, but the
			// dial cannot reach its final route check until a slot opens.
			for range cap(client.upgradeSlots) {
				client.upgradeSlots <- struct{}{}
			}
			waitForPending := func(want int32) {
				t.Helper()
				for atomic.LoadInt32(&client.dialingConnections) != want {
					select {
					case <-ctx.Done():
						t.Fatalf("pending dials never reached %d", want)
					case <-time.After(time.Millisecond):
					}
				}
			}
			client.control().asked(time.Now())
			waitForPending(1)

			started := time.Now()
			testingProbe := name == "active recovery probe"
			blocked := wsMuxDataRoute{retryAt: started}
			if !testingProbe {
				blocked = wsMuxDataRoute{fullUntil: started.Add(300 * time.Millisecond)}
			}
			client.dataRoutes.mu.Lock()
			client.dataRoutes.routes = map[string]wsMuxDataRoute{addr: blocked}
			client.dataRoutes.mu.Unlock()
			if testingProbe {
				probe, err := client.dataRoutes.begin(addr, started, time.Time{})
				if err != nil || !probe {
					t.Fatalf("recovery probe was not admitted: probe=%t, err=%v", probe, err)
				}
			}
			<-client.upgradeSlots
			waitForPending(0)
			if testingProbe {
				select {
				case <-received:
					t.Fatal("data upgrade bypassed the running probe")
				default:
				}
				client.dataRoutes.finish(addr, started, time.Time{}, true, nil)
			}
			select {
			case at := <-received:
				if at.Before(blocked.fullUntil) {
					t.Fatal("data upgrade bypassed the admission cooldown")
				}
			case <-ctx.Done():
				t.Fatal("the request was lost when the upgrade was deferred")
			}
			client.state.Wait()
			if extra := len(received); extra != 0 {
				t.Fatalf("the request sent %d extra upgrades after receiving a response", extra)
			}
		})
	}
}
