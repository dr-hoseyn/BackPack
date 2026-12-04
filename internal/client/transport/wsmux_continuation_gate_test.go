package transport

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
)

func TestWSSMuxTriesAnotherContinuationWhenTheFirstLosesItsRoute(t *testing.T) {
	const token = "continuation-gate-test-token"
	primary := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer primary.Close()

	firstBackup := make(chan struct{})
	var backupAttempts atomic.Int32
	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	backup := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if backupAttempts.Add(1) == 1 {
			close(firstBackup)
			<-r.Context().Done()
			return
		}
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			t.Error(err)
			return
		}
		headers := http.Header{network.WSSServerProofHeader: []string{proof}}
		conn, err := upgrader.Upgrade(w, r, headers)
		if err == nil {
			conn.Close()
		}
	}))
	defer backup.Close()

	primaryAddr, backupAddr := primary.Listener.Addr().String(), backup.Listener.Addr().String()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
		Endpoints: network.NewEndpoints(primaryAddr, backupAddr), Token: token,
		ConnPoolSize: 1, DialTimeOut: 4 * time.Second}, silentLogger())
	client.upgradeSlots = make(chan struct{}, 1)
	result := make(chan error, 1)
	go func() {
		conn, err := client.dialTunnel(ctx, &network.WSMuxOptions{})
		if conn != nil {
			defer conn.Close()
			if got := conn.RemoteAddr().String(); got != backupAddr {
				err = fmt.Errorf("dial reached %s, want backup %s", got, backupAddr)
			}
		}
		result <- err
	}()

	select {
	case <-firstBackup:
	case <-ctx.Done():
		t.Fatal("backup never reached its first quick attempt")
	}
	// Take the slot as soon as the backup's quick attempt releases it.
	select {
	case client.upgradeSlots <- struct{}{}:
	case <-ctx.Done():
		t.Fatal("the last quick attempt never released the upgrade slot")
	}
	release := sync.OnceFunc(func() { <-client.upgradeSlots })
	defer release()

	// Let the round reach the continuation. An implementation which
	// records the retry at selection time exposes that state immediately.
	route := func(addr string) wsMuxDataRoute {
		client.dataRoutes.mu.Lock()
		defer client.dataRoutes.mu.Unlock()
		return client.dataRoutes.routes[addr]
	}
	until := time.Now().Add(150 * time.Millisecond)
	for route(primaryAddr).lastFullContinuation.IsZero() && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	first := route(primaryAddr)
	if probe, err := client.dataRoutes.begin(primaryAddr, time.Now(), first.started); !probe || err != nil {
		t.Fatalf("the sibling could not claim the preferred route: probe=%t, err=%v", probe, err)
	}
	release()

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("still-eligible backup did not receive the continuation: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("continuation did not finish")
	}
	if !route(primaryAddr).lastFullContinuation.IsZero() || route(backupAddr).lastFullContinuation.IsZero() {
		t.Fatal("full continuation was credited to a route that did not use it")
	}
}
