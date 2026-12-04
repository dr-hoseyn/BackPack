package transport

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
)

func TestWSSMuxCapacityRequestExpiresWhileWaitingForTLSUpgradeSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const addr = "missing-port"
		client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX,
			Endpoints: network.NewEndpoints(addr), EdgeIP: "127.0.0.1",
			ConnPoolSize: 1, MaxSessions: 4, DialTimeOut: 10 * time.Second}, silentLogger())
		defer func() { client.state.Stop(); client.state.Wait() }()
		for range cap(client.upgradeSlots) {
			client.upgradeSlots <- struct{}{}
		}

		const receiptDelay = time.Second
		client.control().asked(time.Now().Add(-receiptDelay))
		synctest.Wait()
		if got := atomic.LoadInt32(&client.dialingConnections); got != 1 {
			t.Fatalf("queued request reserved %d pending dials, want 1", got)
		}
		time.Sleep(controlwire.ForwardPairingTimeout - receiptDelay + time.Millisecond)
		synctest.Wait()
		if got := atomic.LoadInt32(&client.dialingConnections); got != 0 {
			t.Fatalf("expired request kept %d pending dials reserved", got)
		}

		<-client.upgradeSlots
		synctest.Wait()
		if routes := client.dataRoutes.snapshot([]string{addr}); len(routes) != 0 {
			t.Fatalf("expired request attempted an upgrade after a slot became free: %+v", routes)
		}
	})
}

func TestWSSMuxCapacityRequestExpiresDuringRouteAdmission(t *testing.T) {
	const addr = "missing-port"
	client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX,
		Endpoints: network.NewEndpoints(addr), EdgeIP: "127.0.0.1",
		ConnPoolSize: 1, DialTimeOut: time.Second}, silentLogger())
	client.dataRoutes.mu.Lock()
	unlock := sync.OnceFunc(client.dataRoutes.mu.Unlock)
	defer unlock()
	// This route is ready for one recovery probe as soon as the gate
	// can take the lock.
	client.dataRoutes.routes = map[string]wsMuxDataRoute{
		addr: {retryAt: time.Now().Add(-time.Second)},
	}

	startBy := time.Now().Add(400 * time.Millisecond)
	result := make(chan error, 1)
	go func() {
		conn, err := client.dialTunnelBefore(t.Context(), &network.WSMuxOptions{}, startBy)
		if conn != nil {
			conn.Close()
		}
		result <- err
	}()
	for len(client.upgradeSlots) == 0 {
		if !time.Now().Before(startBy) {
			t.Fatal("the dial never took a TLS slot")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(time.Until(startBy) + 10*time.Millisecond)
	unlock()

	select {
	case err := <-result:
		if !errors.Is(err, errWSMuxUpgradeExpired) {
			t.Fatalf("the expired request reached the dialer: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("the expired request never returned")
	}
	if len(client.upgradeSlots) != 0 || !client.dataRoutes.available(addr, time.Now()) {
		t.Fatal("the expired request still holds an upgrade slot or recovery probe")
	}
	if routes := client.dataRoutes.snapshot([]string{addr}); len(routes) != 0 {
		t.Fatalf("the local wait produced a route outcome: %+v", routes)
	}
}

func TestWSSMuxStartedUpgradeKeepsItsHandshakeBudget(t *testing.T) {
	const token = "upgrade-start-deadline-test-token"
	started, respond := make(chan struct{}, 1), make(chan struct{})
	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		select {
		case <-respond:
		case <-r.Context().Done():
			return
		}
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			http.Error(w, "proof unavailable", http.StatusInternalServerError)
			return
		}
		headers := http.Header{}
		headers.Set(network.WSSServerProofHeader, proof)
		if conn, err := upgrader.Upgrade(w, r, headers); err == nil {
			conn.Close()
		}
	}))
	defer peer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
		Endpoints: network.NewEndpoints(peer.Listener.Addr().String()), Token: token,
		ConnPoolSize: 1, DialTimeOut: 3 * time.Second}, silentLogger())
	startBy := time.Now().Add(700 * time.Millisecond)
	done := make(chan error, 1)
	go func() {
		conn, err := client.dialTunnelBefore(ctx, &network.WSMuxOptions{}, startBy)
		if err == nil {
			conn.Close()
		}
		done <- err
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("upgrade never reached the peer: %v", err)
	case <-ctx.Done():
		t.Fatal("upgrade never reached the peer")
	}
	time.Sleep(time.Until(startBy) + 10*time.Millisecond)
	close(respond)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("slot wait deadline interrupted a started upgrade: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("started upgrade did not finish")
	}
}
