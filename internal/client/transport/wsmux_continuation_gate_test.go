package transport

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
)

func TestWSSMuxParallelContinuationClaimsTheNextEligibleRoute(t *testing.T) {
	now := time.Now()
	primaryStarted := now.Add(-3 * time.Second)
	backupStarted := now.Add(-2 * time.Second)
	lastStarted := now.Add(-time.Second)
	routes := wsMuxDataRoutes{routes: map[string]wsMuxDataRoute{
		"primary": {started: primaryStarted, retryAt: now.Add(time.Second)},
		"backup":  {started: backupStarted, retryAt: now.Add(time.Second)},
		"last":    {started: lastStarted, retryAt: now.Add(time.Second), lastFullContinuation: lastStarted},
	}}
	addrs := []string{"primary", "backup", "last"}
	started := []time.Time{primaryStarted, backupStarted, lastStarted}
	if count := routes.selectContinuations(addrs, started, now, false); count != 3 || addrs[0] != "primary" {
		t.Fatalf("initial continuation selection = %v, count %d", addrs, count)
	}

	// Another dial claims the original route before this round reserves its slots.
	if probe, err := routes.begin("primary", now, primaryStarted); !probe || err != nil {
		t.Fatalf("sibling did not claim the primary: probe=%t, err=%v", probe, err)
	}
	count := routes.selectContinuations(addrs, started, now, true)
	if !slices.Equal(addrs[:count], []string{"backup", "last"}) ||
		!slices.Equal(started[:count], []time.Time{backupStarted, lastStarted}) {
		t.Fatalf("eligible continuations with slots = %v, starts %v", addrs[:count], started[:count])
	}
	if _, err := routes.begin("backup", now, backupStarted); !errors.Is(err, errWSMuxCooldown) {
		t.Fatalf("the full-window route was not reserved: %v", err)
	}
	if probe, err := routes.begin("last", now, lastStarted); !probe || err != nil {
		t.Fatalf("the other slot could not admit the last route: probe=%t, err=%v", probe, err)
	}
}

func TestWSSMuxParallelUpgradeReleasesTheFinishedLegsSlot(t *testing.T) {
	for _, tt := range []struct {
		name        string
		primarySlow bool
	}{
		{name: "backup finishes first", primarySlow: true},
		{name: "primary finishes first"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const token = "parallel-upgrade-slot-test"
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			endpoint := func(stall bool) (string, <-chan struct{}) {
				t.Helper()
				started := make(chan struct{})
				var requests atomic.Int32
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if requests.Add(1) == 1 {
						<-r.Context().Done()
						return
					}
					close(started)
					if stall {
						<-r.Context().Done()
						return
					}
					http.Error(w, "upgrade rejected", http.StatusForbidden)
				}))
				t.Cleanup(server.Close)
				return server.Listener.Addr().String(), started
			}
			primary, primaryStarted := endpoint(tt.primarySlow)
			backup, backupStarted := endpoint(!tt.primarySlow)
			pool := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
				Endpoints: network.NewEndpoints(primary, backup), Token: token,
				ConnPoolSize: 1, DialTimeOut: 8 * time.Second}, silentLogger())
			pool.upgradeSlots = make(chan struct{}, 2)

			healthy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				proof, err := network.WSSServerAnswer(r.TLS, token)
				if err != nil {
					t.Error(err)
					return
				}
				upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
				headers := http.Header{network.WSSServerProofHeader: []string{proof}}
				if conn, err := upgrader.Upgrade(w, r, headers); err == nil {
					conn.Close()
				}
			}))
			t.Cleanup(healthy.Close)
			independent := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX,
				Endpoints: network.NewEndpoints(healthy.Listener.Addr().String()), Token: token,
				ConnPoolSize: 1, DialTimeOut: time.Second}, silentLogger())
			independent.upgradeSlots = pool.upgradeSlots
			done := make(chan struct{})
			go func() {
				defer close(done)
				if conn, _ := pool.dialTunnel(ctx, &network.WSMuxOptions{}); conn != nil {
					conn.Close()
				}
			}()
			defer func() { cancel(); <-done }()

			for _, started := range []<-chan struct{}{primaryStarted, backupStarted} {
				select {
				case <-started:
				case <-time.After(5 * time.Second):
					t.Fatal("both parallel continuations must reach their endpoints")
				}
			}

			wait, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			conn, err := independent.dialTunnel(wait, &network.WSMuxOptions{})
			if err != nil {
				t.Fatalf("the finished leg still blocked an independent upgrade: %v", err)
			}
			conn.Close()
			if got := len(pool.upgradeSlots); got != 1 {
				t.Fatalf("upgrade slots in use while one leg is still running = %d, want 1", got)
			}
			cancel()
			<-done
			if got := len(pool.upgradeSlots); got != 0 {
				t.Fatalf("upgrade slots in use after cancellation = %d, want 0", got)
			}
		})
	}
}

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
