package transport

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils/network"
)

func TestWSSMuxCapacityRequestSurvivesARecoveryProbe(t *testing.T) {
	upgrades := make(chan struct{}, 10)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upgrades <- struct{}{}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	addr := server.Listener.Addr().String()
	client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX,
		Endpoints: network.NewEndpoints(addr), Token: "probe-capacity-test-token",
		ConnPoolSize: 1, MaxSessions: 4, DialTimeOut: time.Second}, silentLogger())
	defer func() { client.state.Stop(); client.state.Wait() }()

	// The floor is full. A probe started for earlier demand has claimed the
	// only route, so the floor maintainer cannot answer this new demand.
	atomic.StoreInt32(&client.poolConnections, 1)
	started := time.Now()
	client.dataRoutes.routes = map[string]wsMuxDataRoute{addr: {retryAt: started}}
	probe, err := client.dataRoutes.begin(addr, started, time.Time{})
	if err != nil || !probe {
		t.Fatalf("failed to start a recovery probe: %v", err)
	}
	request := client.control().asked
	for range 8 {
		request(time.Now())
	}
	select {
	case <-upgrades:
		t.Fatal("data upgrade started while the only route was being probed")
	case <-time.After(100 * time.Millisecond):
	}

	client.dataRoutes.finish(addr, started, time.Time{}, probe, nil)
	select {
	case <-upgrades:
	case <-time.After(time.Second):
		t.Fatal("finishing the recovery probe left the capacity request unanswered")
	}
	client.state.Wait()
	if extra := len(upgrades); extra != 0 {
		t.Fatalf("the coalesced request launched %d extra dials", extra)
	}
}

func TestWSSMuxCapacityRequestExpiresDuringRecoveryProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const addr = "missing-port"
		client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX,
			Endpoints: network.NewEndpoints(addr), EdgeIP: "127.0.0.1",
			ConnPoolSize: 1, MaxSessions: 4, DialTimeOut: time.Second}, silentLogger())
		defer func() { client.state.Stop(); client.state.Wait() }()

		started := time.Now()
		client.dataRoutes.routes = map[string]wsMuxDataRoute{addr: {retryAt: started}}
		probe, err := client.dataRoutes.begin(addr, started, time.Time{})
		if err != nil || !probe {
			t.Fatalf("failed to start a recovery probe: %v", err)
		}
		client.control().asked(time.Now())
		synctest.Wait()
		time.Sleep(controlwire.ForwardPairingTimeout + time.Millisecond)
		client.dataRoutes.finish(addr, started, time.Time{}, probe, nil)
		client.state.Wait()
		if got := client.dataRoutes.snapshot([]string{addr}); len(got) != 1 || got[0].Attempts != 1 {
			t.Fatalf("the expired request started a dial after probe completion: %+v", got)
		}
	})
}
