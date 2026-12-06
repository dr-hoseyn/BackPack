package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
	"github.com/xtaci/smux"
)

func TestWSSMuxSpreadRecoversDataSessionOnControlRoute(t *testing.T) {
	stalled, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Close()
	var stalledAttempts atomic.Int32
	go func() {
		for {
			conn, err := stalled.Accept()
			if err != nil {
				return
			}
			stalledAttempts.Add(1)
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, _ = io.Copy(io.Discard, conn)
			_ = conn.Close()
		}
	}()
	releasePeer := make(chan struct{})
	closePeer := sync.OnceFunc(func() { close(releasePeer) })
	defer closePeer()
	var held atomic.Bool
	const token = "data-failover-test-token"
	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	healthy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/tunnel/") {
			http.NotFound(w, r)
			return
		}
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			http.Error(w, "proof unavailable", http.StatusInternalServerError)
			return
		}
		headers := http.Header{}
		headers.Set(network.WSSServerProofHeader, proof)
		headers.Set(network.WSMuxVersionHeader, "2")
		headers.Set(network.WSMuxPoolHeader, "2")
		if conn, err := upgrader.Upgrade(w, r, headers); err == nil {
			if !held.Swap(true) {
				<-releasePeer
			}
			conn.Close()
		}
	}))
	defer healthy.Close()

	controlAddr := healthy.Listener.Addr().String()
	endpoints := network.NewEndpoints(stalled.Addr().String(), controlAddr)
	endpoints.SetSpread(true)
	endpoints.Prefer(controlAddr)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	cfg := smux.DefaultConfig()
	client := NewWSMuxClient(ctx, &WsMuxConfig{
		Endpoints: endpoints, Token: token, Mode: config.WSSMUX, DialTimeOut: 10 * time.Second,
		MaxFrameSize: cfg.MaxFrameSize, MaxReceiveBuffer: cfg.MaxReceiveBuffer, MaxStreamBuffer: cfg.MaxStreamBuffer,
	}, logrus.New())
	mux := network.WSMuxOptions{PoolSize: 2}
	start := time.Now()
	conn, err := client.dialTunnel(ctx, &mux)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("fallback consumed the user's admission budget: %v", elapsed)
	}
	if got := conn.RemoteAddr().String(); got != controlAddr {
		t.Fatalf("data session connected to %s, want %s", got, controlAddr)
	}
	if endpoints.Current() != controlAddr || mux.NegotiatedVersion != 2 || !mux.Retirement ||
		conn.Subprotocol() != network.WSMuxBinaryProtocol {
		t.Fatalf("control preference or negotiated session options lost: %s, %+v", endpoints.Current(), mux)
	}
	// Close the fixture after the carrier enters the pool to exercise the
	// session exit hook as well as the upgrade.
	client.handleSession(conn, mux, closePeer)
	select {
	case <-client.poolLost:
		if client.poolConnections != 0 {
			t.Fatal("repair was notified before returning the open slot")
		}
	default:
		t.Fatal("closed data session did not notify the pool")
	}
	// Round robin starts the third dial on the failed route again. It
	// should go straight to the working route while the failure is fresh.
	for range 2 {
		replacement, err := client.dialTunnel(ctx, &mux)
		if err != nil {
			t.Fatal(err)
		}
		replacement.Close()
	}
	if got := stalledAttempts.Load(); got != 1 {
		t.Fatalf("pool repair retried the recently failed route: %d attempts", got)
	}
	// Repair can use the first route whose cooldown has expired while
	// the failed peer is still cooling down.
	client.dataRoutes.record(controlAddr, time.Now(), false)
	expireWSMuxRetry(&client.dataRoutes, controlAddr)
	replacement, err := client.dialTunnel(ctx, &mux)
	if err != nil {
		t.Fatalf("expired cooldown prevented a recovery probe: %v", err)
	}
	replacement.Close()
}

func TestWSSMuxSpreadRotatesFallbacksAfterDialFailure(t *testing.T) {
	const token = "spread-after-data-failure-test"
	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			t.Error(err)
			return
		}
		headers := http.Header{}
		headers.Set(network.WSSServerProofHeader, proof)
		if conn, err := upgrader.Upgrade(w, r, headers); err == nil {
			conn.Close()
		}
	})
	failed := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer failed.Close()
	first := failed.Listener.Addr().String()
	backups := make([]string, 4)
	for i := range backups {
		peer := httptest.NewTLSServer(handler)
		t.Cleanup(peer.Close)
		backups[i] = peer.Listener.Addr().String()
	}
	endpoints := network.NewEndpoints(first, backups...)
	endpoints.SetSpread(true)
	client := &WsMuxTransport{config: &WsMuxConfig{
		Endpoints: endpoints, Token: token, Mode: config.WSSMUX, DialTimeOut: 3 * time.Second,
	}}
	client.logger = silentLogger()

	counts := make(map[string]int)
	for cycle := range backups {
		// Expire the original route's cooldown before its next turn so each
		// cycle exercises an eligible first route that fails during the dial.
		if cycle > 0 {
			expireWSMuxRetry(&client.dataRoutes, first)
		}
		for range endpoints.Len() {
			conn, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{})
			if err != nil {
				t.Fatal(err)
			}
			counts[conn.RemoteAddr().String()]++
			conn.Close()
		}
	}
	for _, addr := range backups {
		if got, want := counts[addr], endpoints.Len(); got != want {
			t.Fatalf("backup %s carried %d dials, want %d across all backups; counts = %v", addr, got, want, counts)
		}
	}
	if endpoints.Current() != first {
		t.Fatal("data fallback moved the control preference")
	}
}

func TestWSSMuxSpreadBalancesHealthyRoutesWhileSiblingsCoolDown(t *testing.T) {
	const token = "spread-during-cooldown-test"
	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			t.Error(err)
			return
		}
		headers := http.Header{}
		headers.Set(network.WSSServerProofHeader, proof)
		if conn, err := upgrader.Upgrade(w, r, headers); err == nil {
			conn.Close()
		}
	})
	control, sibling := httptest.NewTLSServer(handler), httptest.NewTLSServer(handler)
	defer control.Close()
	defer sibling.Close()
	first, second := control.Listener.Addr().String(), sibling.Listener.Addr().String()
	const downA, downB = "127.0.0.1:0", "127.0.0.2:0"
	endpoints := network.NewEndpoints(downA, first, downB, second)
	endpoints.SetSpread(true)
	endpoints.Prefer(first)
	client := &WsMuxTransport{
		config: &WsMuxConfig{Endpoints: endpoints, Token: token, Mode: config.WSSMUX, DialTimeOut: time.Second},
	}
	client.logger = silentLogger()
	retryAt := time.Now().Add(time.Minute)
	client.dataRoutes.routes = map[string]wsMuxDataRoute{downA: {retryAt: retryAt}, downB: {fullUntil: retryAt}}

	counts := make(map[string]int)
	for range 12 {
		conn, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		counts[conn.RemoteAddr().String()]++
		conn.Close()
	}
	if counts[first] != 6 || counts[second] != 6 {
		t.Fatalf("healthy routes carried %d and %d connections, want six each", counts[first], counts[second])
	}
	if got := client.dataRoutes.snapshot([]string{downA, downB}); len(got) != 0 {
		t.Fatalf("data dials retried a route during cooldown: %+v", got)
	}
	if endpoints.Current() != first {
		t.Fatal("data fallback moved the control preference")
	}
}

func TestWSMuxRouteCooldownExpiresAndIgnoresAnOlderFailure(t *testing.T) {
	var routes wsMuxDataRoutes
	now := time.Now()
	routes.record("peer", now, false)
	if routes.available("peer", time.Now()) || !routes.available("peer", now.Add(3*wsMuxDataRetryDelay)) {
		t.Fatal("failed route did not enter or leave cooldown")
	}
	routes.record("peer", now.Add(time.Millisecond), true)
	routes.record("peer", now, false)
	if !routes.available("peer", time.Now()) {
		t.Fatal("an older attempt suppressed a route that already recovered")
	}
}

func TestWSSMuxSuccessfulUpgradeRecoversAnOverlappingRouteFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var routes wsMuxDataRoutes
		const addr = "data"
		first := time.Now()
		time.Sleep(time.Millisecond)
		second := time.Now()
		time.Sleep(time.Millisecond)
		third := time.Now()
		for _, started := range []time.Time{first, second, third} {
			if probe, err := routes.begin(addr, started, time.Time{}); err != nil || probe {
				t.Fatalf("healthy route rejected a parallel upgrade: %v", err)
			}
		}

		routes.finish(addr, second, time.Time{}, false, network.ErrWSMuxUnavailable)
		if routes.available(addr, time.Now()) {
			t.Fatal("a failed upgrade should start a cooldown")
		}
		time.Sleep(time.Millisecond)
		routes.finish(addr, first, time.Time{}, false, nil)
		if state := routes.routes[addr]; !state.available(time.Now()) || state.failureStreak != 0 || state.handshake <= 0 {
			t.Fatalf("successful upgrade did not recover the route: %+v", state)
		}
		routes.finish(addr, third, time.Time{}, false, context.DeadlineExceeded)
		if !routes.available(addr, time.Now()) {
			t.Fatal("an upgrade already in flight reopened the cooldown after a success")
		}

		time.Sleep(time.Millisecond)
		fresh := time.Now()
		routes.finish(addr, fresh, time.Time{}, false, network.ErrWSMuxUnavailable)
		if routes.available(addr, time.Now()) {
			t.Fatal("a new failure after recovery should start a new cooldown")
		}
	})
}

func TestWSSMuxOverlappingSuccessKeepsNewerCapacityCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var routes wsMuxDataRoutes
		const addr = "data"
		first := time.Now()
		time.Sleep(time.Millisecond)
		second := time.Now()
		routes.finish(addr, second, time.Time{}, false, network.ErrWSMuxCapacity)
		fullUntil := routes.routes[addr].fullUntil
		time.Sleep(time.Millisecond)
		routes.finish(addr, first, time.Time{}, false, nil)
		if got := routes.routes[addr].fullUntil; got.IsZero() || !got.Equal(fullUntil) || routes.available(addr, time.Now()) {
			t.Fatalf("an overlapping success changed the server's admission cooldown to %v", got)
		}
	})
}

func TestWSSMuxOverlappingSuccessReopensRouteDuringRecoveryProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var routes wsMuxDataRoutes
		const addr = "data"
		first := time.Now()
		if probe, err := routes.begin(addr, first, time.Time{}); err != nil || probe {
			t.Fatalf("first upgrade was not admitted: probe=%t, err=%v", probe, err)
		}
		time.Sleep(time.Millisecond)
		failed := time.Now()
		if probe, err := routes.begin(addr, failed, time.Time{}); err != nil || probe {
			t.Fatalf("parallel upgrade was not admitted: probe=%t, err=%v", probe, err)
		}
		routes.finish(addr, failed, time.Time{}, false, network.ErrWSMuxUnavailable)

		time.Sleep(time.Millisecond)
		recovery := time.Now()
		if probe, err := routes.begin(addr, recovery, failed); err != nil || !probe {
			t.Fatalf("recovery probe was not admitted: probe=%t, err=%v", probe, err)
		}
		if _, err := routes.begin(addr, recovery, failed); !errors.Is(err, errWSMuxCooldown) {
			t.Fatalf("a second recovery probe returned %v, want cooldown", err)
		}

		time.Sleep(time.Millisecond)
		routes.finish(addr, first, time.Time{}, false, nil)
		now := time.Now()
		if !routes.available(addr, now) || !routes.nextEligible([]string{addr}, now).Equal(now) {
			t.Fatal("a pending probe kept the recovered route unavailable")
		}
		if probe, err := routes.begin(addr, now, time.Time{}); err != nil || probe {
			t.Fatalf("recovered route rejected a regular dial: probe=%t, err=%v", probe, err)
		}
		routes.finish(addr, recovery, failed, true, context.DeadlineExceeded)
		if !routes.available(addr, time.Now()) {
			t.Fatal("the redundant probe's timeout reopened the route cooldown")
		}
	})
}

func TestWSSMuxFallsBackWithinOneBudgetAfterTwoStalledHandshakes(t *testing.T) {
	// TCP connects on the first two routes, but neither answers the TLS ClientHello.
	primary, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer primary.Close()
	second, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	const token = "failover-test-token"
	upgrader := websocket.Upgrader{}
	backup := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/channel" && !strings.HasPrefix(r.URL.Path, "/tunnel/") {
			http.NotFound(w, r)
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
	defer backup.Close()

	const dialBudget = 500 * time.Millisecond
	// Allow for scheduler delays and cleanup after a dial finishes.
	const maxElapsed = dialBudget + 40*time.Millisecond

	backupAddr := backup.Listener.Addr().String()
	primaryAddr := primary.Addr().String()
	newClient := func() *WsMuxTransport {
		client := &WsMuxTransport{
			config: &WsMuxConfig{
				Endpoints:   network.NewEndpoints(primaryAddr, second.Addr().String(), backupAddr),
				Token:       token,
				Mode:        config.WSSMUX,
				DialTimeOut: dialBudget,
			},
		}
		client.logger = logrus.New()
		client.upgradeSlots = make(chan struct{}, client.maxPendingDials())
		return client
	}

	t.Run("control", func(t *testing.T) {
		client := newClient()
		start := time.Now()
		conn, err := client.dialControl(t.Context())
		elapsed := time.Since(start)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if elapsed > maxElapsed {
			t.Errorf("control dial took %v, want at most %v", elapsed, maxElapsed)
		}
		if got := conn.RemoteAddr().String(); got != backupAddr {
			t.Fatalf("control connected to %s, want %s", got, backupAddr)
		}
		if got := client.config.Endpoints.Next(); got != backupAddr {
			t.Fatalf("data pool would dial %s, want %s", got, backupAddr)
		}
	})

	t.Run("data", func(t *testing.T) {
		client := newClient()
		start := time.Now()
		conn, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{PoolSize: 2})
		elapsed := time.Since(start)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if elapsed > maxElapsed {
			t.Errorf("data dial took %v, want at most %v", elapsed, maxElapsed)
		}
		if got := conn.RemoteAddr().String(); got != backupAddr {
			t.Fatalf("data connected to %s, want %s", got, backupAddr)
		}
		if got := client.config.Endpoints.Current(); got != primaryAddr {
			t.Fatalf("control preference is %s, want %s", got, primaryAddr)
		}
	})
}

func TestWSSMuxOrdinaryDataFallbackKeepsControlOnPrimary(t *testing.T) {
	testOrdinaryDataFallback(t, false)
}

func TestWSSMuxShortDialBudgetReservesTimeForBackup(t *testing.T) {
	testOrdinaryDataFallback(t, true)
}

func TestWSSMuxShortDialBudgetAllowsSlowPrimary(t *testing.T) {
	testWSSMuxSlowRoute(t, 2, 0, 650*time.Millisecond, 2, 0)
}

func TestWSSMuxShortDialBudgetAllowsSlowBackup(t *testing.T) {
	testWSSMuxSlowRoute(t, 2, 1, 340*time.Millisecond, 2, 0)
}

func TestWSSMuxShortDialBudgetWithThreeRoutes(t *testing.T) {
	t.Run("slow primary", func(t *testing.T) {
		// Still exceeds the first one-third share of the round, with room
		// for a real TLS handshake on a loaded race-detector runner.
		testWSSMuxSlowRoute(t, 3, 0, 550*time.Millisecond, 2, 0)
	})
	t.Run("slow first backup", func(t *testing.T) {
		testWSSMuxSlowRoute(t, 3, 1, 340*time.Millisecond, 2, 0)
	})
	t.Run("slow last backup", func(t *testing.T) {
		testWSSMuxSlowRoute(t, 3, 2, 290*time.Millisecond, 2, 0)
	})
	t.Run("one slot", func(t *testing.T) {
		testWSSMuxSlowRoute(t, 3, 2, 150*time.Millisecond, 1, 0)
	})
}

func TestWSSMuxShortDialBudgetAllowsSlowBackupWithOneUpgradeSlot(t *testing.T) {
	testWSSMuxSlowRoute(t, 2, 1, 340*time.Millisecond, 1, 0)
}

func TestWSSMuxShortDialBudgetSharesTimeAfterWaitingForSlot(t *testing.T) {
	// Waiting for the slot leaves about 620 ms in the one-second round.
	// A first attempt given half the original round would leave only 120 ms
	// for the backup. Splitting the time after the wait leaves about 310 ms,
	// including a margin for the real TLS upgrade under the race detector.
	testWSSMuxSlowRoute(t, 2, 1, 180*time.Millisecond, 0, 380*time.Millisecond)
}

func TestWSSMuxSlowBackupRemainsEligibleAfterBothQuickAttemptsTimeOut(t *testing.T) {
	testWSSMuxSlowRouteWithin(t, 2, 1, 1050*time.Millisecond, 2, 0, 3*time.Second, 1)
}

func TestWSSMuxOneUpgradeSlotKeepsFullContinuationBudget(t *testing.T) {
	testWSSMuxSlowRouteWithin(t, 2, 0, 1700*time.Millisecond, 1, 0, 4*time.Second, 1)
}

func TestWSSMuxOneUpgradeSlotGivesSlowBackupAContinuation(t *testing.T) {
	testWSSMuxSlowRouteWithin(t, 2, 1, 1100*time.Millisecond, 1, 0, 3500*time.Millisecond, 2)
}

func TestWSSMuxParallelContinuationsGiveEverySlowRouteAFullWindow(t *testing.T) {
	testWSSMuxSlowRouteWithin(t, 3, 2, 1150*time.Millisecond, 2, 0, 4*time.Second, 3)
}

func testWSSMuxSlowRoute(t *testing.T, routeCount, healthyIndex int, delay time.Duration, freeSlots int, releaseAfter time.Duration) {
	t.Helper()
	testWSSMuxSlowRouteWithin(t, routeCount, healthyIndex, delay, freeSlots, releaseAfter, time.Second, 1)
}

func testWSSMuxSlowRouteWithin(t *testing.T, routeCount, healthyIndex int, delay time.Duration, freeSlots int, releaseAfter, dialTimeout time.Duration, rounds int) {
	t.Helper()
	const token = "slow-primary-test-token"
	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	healthy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			t.Error(err)
			return
		}
		headers := http.Header{}
		headers.Set(network.WSSServerProofHeader, proof)
		headers.Set(network.WSMuxVersionHeader, "2")
		if conn, err := upgrader.Upgrade(w, r, headers); err == nil {
			_ = conn.Close()
		}
	}))
	defer healthy.Close()
	healthyAddr := healthy.Listener.Addr().String()
	var routes []string
	for range routeCount - 1 {
		stalled := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		t.Cleanup(stalled.Close)
		routes = append(routes, stalled.Listener.Addr().String())
	}
	routes = slices.Insert(routes, healthyIndex, healthyAddr)
	client := &WsMuxTransport{config: &WsMuxConfig{
		Endpoints: network.NewEndpoints(routes[0], routes[1:]...),
		Token:     token, Mode: config.WSSMUX, DialTimeOut: dialTimeout,
	}}
	client.logger = logrus.New()
	client.upgradeSlots = make(chan struct{}, client.maxPendingDials())
	busy := cap(client.upgradeSlots) - freeSlots
	for range busy {
		client.upgradeSlots <- struct{}{}
	}
	if releaseAfter > 0 {
		timer := time.AfterFunc(releaseAfter, func() { <-client.upgradeSlots })
		defer timer.Stop()
		busy--
	}
	mux := network.WSMuxOptions{Version: 2, PoolSize: 2}
	for round := 1; round <= rounds; round++ {
		conn, err := client.dialTunnel(t.Context(), &mux)
		if got := len(client.upgradeSlots); got != busy {
			t.Errorf("upgrade slots in use after round %d = %d, want %d", round, got, busy)
		}
		if err == nil {
			got := conn.RemoteAddr().String()
			conn.Close()
			if got != healthyAddr {
				t.Fatalf("connected to %s, want healthy route %s", got, healthyAddr)
			}
			return
		}
		if round == rounds {
			t.Fatalf("healthy route should connect within %d round(s): %v", rounds, err)
		}
		// Start the next round after both cooldowns. Keep each route's
		// history so the next round sees the previous continuation.
		client.dataRoutes.mu.Lock()
		for addr, route := range client.dataRoutes.routes {
			route.retryAt = time.Now().Add(-time.Second)
			client.dataRoutes.routes[addr] = route
		}
		client.dataRoutes.mu.Unlock()
	}
}

func testOrdinaryDataFallback(t *testing.T, stall bool) {
	t.Helper()
	const token = "ordinary-data-fallback-test-token"
	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	var rejectedData atomic.Int32
	primary := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/channel" {
			rejectedData.Add(1)
			if stall {
				<-r.Context().Done()
				return
			}
			http.Error(w, "data route unavailable", http.StatusServiceUnavailable)
			return
		}
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			t.Error(err)
			return
		}
		headers := http.Header{network.WSSServerProofHeader: []string{proof}}
		conn, err := upgrader.Upgrade(w, r, headers)
		if err != nil {
			return
		}
		defer conn.Close()
		kind, body, err := conn.ReadMessage()
		if err == nil {
			_ = conn.WriteMessage(kind, body)
		}
	}))
	defer primary.Close()

	backup := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/tunnel/") {
			t.Errorf("unexpected backup control request: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			t.Error(err)
			return
		}
		headers := http.Header{}
		headers.Set(network.WSSServerProofHeader, proof)
		headers.Set(network.WSMuxVersionHeader, "2")
		headers.Set(network.WSMuxPoolHeader, "2")
		if conn, err := upgrader.Upgrade(w, r, headers); err == nil {
			conn.Close()
		}
	}))
	defer backup.Close()

	primaryAddr, backupAddr := primary.Listener.Addr().String(), backup.Listener.Addr().String()
	endpoints := network.NewEndpoints(primaryAddr, backupAddr)
	client := &WsMuxTransport{config: &WsMuxConfig{
		Endpoints: endpoints, Token: token, Mode: config.WSSMUX, DialTimeOut: 500 * time.Millisecond,
	}}
	client.logger = logrus.New()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	control, err := client.dialControl(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	for range 2 {
		mux := network.WSMuxOptions{Version: 2, PoolSize: 2}
		data, err := client.dialTunnel(ctx, &mux)
		if err != nil {
			t.Fatal(err)
		}
		_ = data.Close()
		if got := data.RemoteAddr().String(); got != backupAddr || !mux.Retirement || mux.NegotiatedVersion != 2 {
			t.Fatalf("fallback data route = %s, negotiated options = %+v", got, mux)
		}
	}
	if !stall {
		stats := client.dataRoutes.snapshot([]string{primaryAddr})
		if len(stats) != 1 || stats[0].CapacityRejected != 0 || stats[0].Failures != 1 ||
			stats[0].LastFailure != "HTTP 503 from endpoint or proxy" {
			t.Fatalf("generic 503 must be reported separately from admission rejection: %+v", stats)
		}
	}
	wantPrimaryDials := int32(1)
	if stall {
		// The backup can win while the primary is still pending. Canceling
		// that attempt does not put the primary in a failure cooldown.
		wantPrimaryDials = 2
	}
	if got := rejectedData.Load(); got != wantPrimaryDials {
		t.Fatalf("primary data route was tried %d times, want %d", got, wantPrimaryDials)
	}
	if control.RemoteAddr().String() != primaryAddr || endpoints.Current() != primaryAddr {
		t.Fatal("data fallback moved the control route")
	}
	_ = control.SetReadDeadline(time.Now().Add(time.Second))
	if err := control.WriteMessage(websocket.BinaryMessage, []byte("control still connected")); err != nil {
		t.Fatal(err)
	}
	if _, reply, err := control.ReadMessage(); err != nil || string(reply) != "control still connected" {
		t.Fatalf("original control connection reply = %q, %v", reply, err)
	}

	t.Run("full primary leaves expired recovery probe available on backup", func(t *testing.T) {
		client.dataRoutes.recordResult(primaryAddr, time.Now(), network.ErrWSMuxCapacity, true)
		client.dataRoutes.record(backupAddr, time.Now(), false)
		expireWSMuxRetry(&client.dataRoutes, backupAddr)
		mux := network.WSMuxOptions{Version: 2, PoolSize: 2}
		data, err := client.dialTunnel(t.Context(), &mux)
		if err != nil {
			t.Fatal(err)
		}
		defer data.Close()
		if got := data.RemoteAddr().String(); got != backupAddr {
			t.Fatalf("connected to %s, want backup %s", got, backupAddr)
		}
	})

	t.Run("later backup remains reachable when cooldowns expire", func(t *testing.T) {
		refuse := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "route unavailable", http.StatusServiceUnavailable)
		})
		a, b := httptest.NewTLSServer(refuse), httptest.NewTLSServer(refuse)
		defer a.Close()
		defer b.Close()
		endpoints := network.NewEndpoints(primaryAddr, a.Listener.Addr().String(), b.Listener.Addr().String(), backupAddr)
		client := &WsMuxTransport{config: &WsMuxConfig{
			Endpoints: endpoints, Token: token, Mode: config.WSSMUX, DialTimeOut: 500 * time.Millisecond,
		}}
		client.logger = logrus.New()
		mux := network.WSMuxOptions{Version: 2, PoolSize: 2}
		first, err := client.dialTunnel(t.Context(), &mux)
		if first != nil {
			_ = first.Close()
			t.Fatal("first dial exceeded its three-attempt budget")
		}
		if err == nil {
			t.Fatal("failed dial returned no error")
		}
		// Emulate the cooldown expiring between dials while retaining the
		// fallback cursor, as happens when early alternatives fail slowly.
		client.dataRoutes.mu.Lock()
		for addr, state := range client.dataRoutes.routes {
			state.retryAt = time.Time{}
			client.dataRoutes.routes[addr] = state
		}
		client.dataRoutes.mu.Unlock()

		data, err := client.dialTunnel(t.Context(), &mux)
		if err != nil {
			t.Fatal(err)
		}
		defer data.Close()
		if got := data.RemoteAddr().String(); got != backupAddr {
			t.Fatalf("connected to %s, want last backup %s", got, backupAddr)
		}
	})
}

func TestWSSMuxLaterStartedSuccessKeepsAnActiveCapacityCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var routes wsMuxDataRoutes
		const addr = "data"

		rejected := time.Now()
		if probe, err := routes.begin(addr, rejected, time.Time{}); err != nil || probe {
			t.Fatalf("first upgrade was not admitted: probe=%t, err=%v", probe, err)
		}
		time.Sleep(time.Millisecond)
		accepted := time.Now()
		if probe, err := routes.begin(addr, accepted, time.Time{}); err != nil || probe {
			t.Fatalf("parallel upgrade was not admitted: probe=%t, err=%v", probe, err)
		}
		time.Sleep(time.Millisecond)
		routes.finish(addr, rejected, time.Time{}, false, network.ErrWSMuxCapacity)
		fullUntil := routes.routes[addr].fullUntil
		if !fullUntil.After(time.Now()) {
			t.Fatal("server rejection did not start a capacity cooldown")
		}

		time.Sleep(time.Millisecond)
		routes.finish(addr, accepted, time.Time{}, false, nil)
		state := routes.routes[addr]
		if !state.fullUntil.Equal(fullUntil) || state.handshake <= 0 {
			t.Fatalf("parallel success did not preserve the cooldown and sample the handshake: %+v", state)
		}
		if _, err := routes.begin(addr, time.Now(), time.Time{}); !errors.Is(err, network.ErrWSMuxCapacity) {
			t.Fatalf("capacity cooldown was bypassed: %v", err)
		}

		time.Sleep(time.Until(fullUntil))
		started := time.Now()
		if probe, err := routes.begin(addr, started, time.Time{}); err != nil || !probe {
			t.Fatalf("expired cooldown did not admit a recovery probe: probe=%t, err=%v", probe, err)
		}
		routes.finish(addr, started, time.Time{}, true, nil)
		if state := routes.routes[addr]; !state.fullUntil.IsZero() || !state.available(time.Now()) {
			t.Fatalf("successful probe did not clear the expired cooldown: %+v", state)
		}
	})
}

func TestWSSMuxLateCapacityRejectionStartsACooldownAfterAParallelSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var routes wsMuxDataRoutes
		const addr = "data"

		rejected := time.Now()
		if _, err := routes.begin(addr, rejected, time.Time{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
		accepted := time.Now()
		if _, err := routes.begin(addr, accepted, time.Time{}); err != nil {
			t.Fatal(err)
		}

		time.Sleep(time.Millisecond)
		routes.finish(addr, accepted, time.Time{}, false, nil)
		time.Sleep(time.Millisecond)
		routes.finish(addr, rejected, time.Time{}, false, network.ErrWSMuxCapacity)

		state := routes.routes[addr]
		if !state.fullUntil.After(time.Now()) || !state.retryAt.IsZero() || state.capacity != 1 || state.failures != 0 {
			t.Fatalf("late server admission rejection did not set a capacity cooldown: %+v", state)
		}
		if _, err := routes.begin(addr, time.Now(), time.Time{}); !errors.Is(err, network.ErrWSMuxCapacity) {
			t.Fatalf("new dial during the server's admission cooldown returned %v", err)
		}
	})
}

func TestWSSMuxLateParallelSuccessKeepsAnInFlightFailureFromReopeningTheRoute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var routes wsMuxDataRoutes
		const addr = "data"

		slow := time.Now()
		if _, err := routes.begin(addr, slow, time.Time{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
		fast := time.Now()
		if _, err := routes.begin(addr, fast, time.Time{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
		routes.finish(addr, fast, time.Time{}, false, nil)

		time.Sleep(time.Millisecond)
		failed := time.Now()
		if _, err := routes.begin(addr, failed, time.Time{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
		routes.finish(addr, slow, time.Time{}, false, nil)
		time.Sleep(time.Millisecond)
		routes.finish(addr, failed, time.Time{}, false, context.DeadlineExceeded)
		if state := routes.routes[addr]; !state.available(time.Now()) || state.failures != 1 {
			t.Fatalf("an in-flight failure reopened the route after the late success: %+v", state)
		}
	})
}

func TestWSSMuxCapacityDoesNotCountAsRouteFailure(t *testing.T) {
	var routes wsMuxDataRoutes
	now := time.Now()
	routes.recordResult("full", now, network.ErrWSMuxCapacity, true)
	routes.recordResult("backup", now.Add(-1500*time.Millisecond), nil, true)
	if _, err := routes.begin("full", now, time.Time{}); routes.available("full", now) || !errors.Is(err, network.ErrWSMuxCapacity) {
		t.Fatal("route with no capacity must cool down")
	}
	if got := routes.quickBudget("backup", 800*time.Millisecond, 5*time.Second); got < 2*time.Second || got > 3*time.Second {
		t.Fatalf("known slow route got a %v handshake budget", got)
	}
	stats := routes.snapshot([]string{"full"})
	if len(stats) != 1 || stats[0].CapacityRejected != 1 || stats[0].Failures != 0 {
		t.Fatalf("capacity response polluted reachability statistics: %+v", stats)
	}
}

func TestWSSMuxOverlappingCapacityRejectionUpdatesRouteCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var routes wsMuxDataRoutes
		const addr = "data"
		var started [4]time.Time
		for i := range started {
			started[i] = time.Now()
			if probe, err := routes.begin(addr, started[i], time.Time{}); err != nil || probe {
				t.Fatalf("healthy route rejected upgrade %d: %v", i, err)
			}
			time.Sleep(time.Millisecond)
		}

		// The transport error may finish first even if it started later.
		routes.finish(addr, started[1], time.Time{}, false, context.DeadlineExceeded)
		if got := routes.blockedReason([]string{addr}, time.Now()); !errors.Is(got, errWSMuxCooldown) {
			t.Fatalf("transport failure reported %v, want the route cooldown", got)
		}
		routes.finish(addr, started[0], time.Time{}, false, network.ErrWSMuxCapacity)
		state := routes.routes[addr]
		if !state.fullUntil.After(time.Now()) || !state.retryAt.IsZero() || state.failureStreak != 0 {
			t.Fatalf("explicit admission rejection did not replace the transient cooldown: %+v", state)
		}
		if got := routes.blockedReason([]string{addr}, time.Now()); !errors.Is(got, network.ErrWSMuxCapacity) {
			t.Fatalf("explicit rejection reported %v, want the capacity cooldown", got)
		}

		time.Sleep(time.Millisecond)
		routes.finish(addr, started[2], time.Time{}, false, network.ErrWSMuxCapacity)
		routes.finish(addr, started[3], time.Time{}, false, network.ErrWSMuxUnavailable)
		got := routes.routes[addr]
		if !got.fullUntil.Equal(state.fullUntil) || !got.retryAt.IsZero() || got.capacity != 2 || got.failures != 2 {
			t.Fatalf("other in-flight results changed admission cooldown or its counters: %+v", got)
		}
	})
}

func expireWSMuxRetry(routes *wsMuxDataRoutes, addr string) {
	routes.mu.Lock()
	defer routes.mu.Unlock()
	state := routes.routes[addr]
	state.retryAt = time.Now().Add(-time.Second)
	routes.routes[addr] = state
}

func TestWSSMuxCoolingPoolAllowsOneRecoveryProbe(t *testing.T) {
	probing := make(chan struct{}, 2)
	release := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probing <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	first, second := httptest.NewTLSServer(handler), httptest.NewTLSServer(handler)
	defer first.Close()
	defer second.Close()
	defer close(release)
	primary, backup := first.Listener.Addr().String(), second.Listener.Addr().String()
	client := &WsMuxTransport{
		config: &WsMuxConfig{
			Endpoints: network.NewEndpoints(primary, backup),
			Token:     "only-for-tests", Mode: config.WSSMUX, DialTimeOut: 2 * time.Second,
		},
	}
	client.logger = logrus.New()
	now := time.Now()
	client.dataRoutes.record(primary, now, false)
	client.dataRoutes.record(backup, now, false)
	if _, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{}); !errors.Is(err, errWSMuxCooldown) {
		t.Fatalf("all routes are cooling down: %v", err)
	}
	select {
	case <-probing:
		t.Fatal("an all-routes outage bypassed the cooldown")
	default:
	}
	expireWSMuxRetry(&client.dataRoutes, primary)
	done := make(chan error, 1)
	go func() {
		_, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{Version: 2, PoolSize: 2})
		done <- err
	}()
	select {
	case <-probing:
	case <-time.After(time.Second):
		t.Fatal("no recovery probe reached the server")
	}
	_, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{Version: 2, PoolSize: 2})
	if !errors.Is(err, errWSMuxCooldown) {
		t.Fatalf("parallel recovery probe was not suppressed: %v", err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("unavailable route unexpectedly succeeded")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("recovery probe exceeded its round budget")
	}
}

func TestWSSMuxSingleRouteWaitsForBackoffBeforeAnotherUpgrade(t *testing.T) {
	var upgrades atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upgrades.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	client := &WsMuxTransport{
		config: &WsMuxConfig{Endpoints: network.NewEndpoints(server.Listener.Addr().String()),
			Token: "data-cooldown-test-token", Mode: config.WSSMUX, DialTimeOut: time.Second},
	}
	client.logger = silentLogger()
	if _, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{}); !errors.Is(err, network.ErrWSMuxUnavailable) {
		t.Fatalf("initial upgrade error = %v", err)
	}
	for range 16 {
		if _, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{}); !errors.Is(err, errWSMuxCooldown) {
			t.Fatalf("failure cooldown returned %v", err)
		}
	}
	if got := upgrades.Load(); got != 1 {
		t.Fatalf("received %d upgrades during the cooldown, want 1", got)
	}
}

func TestWSSMuxRouteBackoffGrowsByFailedProbeAndResetsAfterSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var routes wsMuxDataRoutes
		const addr = "data"
		started := time.Now()
		time.Sleep(time.Millisecond)
		other := time.Now()
		time.Sleep(time.Millisecond)
		routes.finish(addr, started, time.Time{}, false, network.ErrWSMuxUnavailable)
		routes.finish(addr, other, time.Time{}, false, network.ErrWSMuxUnavailable)
		for _, delay := range []time.Duration{2, 4, 8, 16, 30, 30} {
			state := routes.routes[addr]
			limit := delay * time.Second
			if got := time.Until(state.retryAt); got < limit*3/4 || got > limit {
				t.Fatalf("backoff = %v, want jittered %v", got, limit)
			}
			if _, err := routes.begin(addr, time.Now(), time.Time{}); !errors.Is(err, errWSMuxCooldown) {
				t.Fatalf("probe admitted before retry time: %v", err)
			}
			time.Sleep(time.Until(state.retryAt))
			probe, err := routes.begin(addr, time.Now(), time.Time{})
			if err != nil || !probe {
				t.Fatalf("probe refused after retry time: %v", err)
			}
			routes.finish(addr, time.Now(), time.Time{}, probe, context.Canceled)
			probe, err = routes.begin(addr, time.Now(), time.Time{})
			if err != nil || !probe {
				t.Fatalf("cancellation did not release probe: %v", err)
			}
			routes.finish(addr, time.Now(), time.Time{}, probe, network.ErrWSMuxUnavailable)
		}
		time.Sleep(time.Until(routes.routes[addr].retryAt))
		probe, err := routes.begin(addr, time.Now(), time.Time{})
		if err != nil || !probe {
			t.Fatalf("recovery probe refused: %v", err)
		}
		routes.finish(addr, time.Now(), time.Time{}, probe, nil)
		if state := routes.routes[addr]; state.failureStreak != 0 || !state.retryAt.IsZero() || state.attempts != 9 {
			t.Fatalf("successful probe failed to reset route cooldown: %+v", state)
		}
	})
}

func TestWSSMuxQueuedDialUpdatesRouteAfterRecoveryProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const addr = "missing-port"
		client := &WsMuxTransport{
			config: &WsMuxConfig{Endpoints: network.NewEndpoints(addr), Mode: config.WSSMUX,
				EdgeIP: "127.0.0.1", DialTimeOut: time.Second},
			upgradeSlots: make(chan struct{}, 1),
		}
		client.logger = silentLogger()
		client.upgradeSlots <- struct{}{}
		done := make(chan error, 1)
		go func() {
			_, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{})
			done <- err
		}()
		synctest.Wait()

		// Another dial fails while this dial is waiting for an upgrade slot.
		time.Sleep(time.Millisecond)
		client.dataRoutes.record(addr, time.Now(), false)
		time.Sleep(time.Until(client.dataRoutes.routes[addr].retryAt))
		<-client.upgradeSlots
		if err := <-done; err == nil || !strings.Contains(err.Error(), "missing port") {
			t.Fatalf("queued recovery probe did not try the configured address: %v", err)
		}
		state := client.dataRoutes.routes[addr]
		if state.failureStreak != 2 || !state.retryAt.After(time.Now()) {
			t.Fatalf("failed recovery probe did not advance cooldown: %+v", state)
		}
	})
}

func TestWSSMuxTimeoutContinuationAdvancesBackoffOnce(t *testing.T) {
	stalled := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer stalled.Close()
	unavailable := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer unavailable.Close()
	primary := stalled.Listener.Addr().String()
	client := &WsMuxTransport{
		config: &WsMuxConfig{Endpoints: network.NewEndpoints(primary, unavailable.Listener.Addr().String()),
			Token: "data-cooldown-test-token", Mode: config.WSSMUX, DialTimeOut: 2 * time.Second},
	}
	client.logger = silentLogger()
	if conn, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{}); err == nil {
		conn.Close()
		t.Fatal("neither route should complete a data upgrade")
	}
	route := client.dataRoutes.routes[primary]
	if route.attempts != 2 || route.failures != 2 {
		t.Fatalf("expected a quick attempt and a failed continuation, got %+v", route)
	}
	if route.failureStreak != 1 {
		t.Fatalf("one failed round advanced the backoff %d times", route.failureStreak)
	}
	if remaining := time.Until(route.retryAt); remaining > wsMuxDataRetryDelay {
		t.Fatalf("first cooldown = %v, want at most %v", remaining, wsMuxDataRetryDelay)
	}
}

func TestWSSMuxPreservesFallbackAttemptsWhenTheFirstRouteBecomesUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const first = "first-without-port"
		backups := []string{"second-without-port", "third-without-port", "fourth-without-port", "fifth-without-port"}
		client := &WsMuxTransport{
			config: &WsMuxConfig{Endpoints: network.NewEndpoints(first, backups...), Mode: config.WSSMUX,
				EdgeIP: "127.0.0.1", DialTimeOut: 4 * time.Second},
			upgradeSlots: make(chan struct{}, 1),
		}
		client.logger = silentLogger()
		client.upgradeSlots <- struct{}{}
		done := make(chan error, 1)
		go func() {
			_, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{})
			done <- err
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("data dial did not wait for an upgrade slot")
		default:
		}

		// The first route is cooling down by the time the slot opens.
		// Missing ports make the actual attempts fail without network I/O.
		client.dataRoutes.record(first, time.Now(), false)
		<-client.upgradeSlots
		if err := <-done; err == nil || !strings.Contains(err.Error(), "missing port") {
			t.Fatalf("fallbacks did not reach the dialer: %v", err)
		}
		for i, addr := range backups {
			var want uint64 = 1
			if i == 3 {
				want = 0
			}
			if got := client.dataRoutes.routes[addr].attempts; got != want {
				t.Fatalf("backup %d attempted %d times, want %d", i+1, got, want)
			}
		}
	})
}

func TestWSSMuxRaceCountsOnlyAdmittedUpgrades(t *testing.T) {
	recorded := make(map[string]time.Time)
	conn, used, visited := raceWSMuxDataRoutes(t.Context(), "primary", []string{"blocked", "eligible"}, time.Second, 0,
		func(_ context.Context, addr string, _ time.Duration, _ *network.WSMuxOptions, started *time.Time) (*websocket.Conn, error) {
			if addr != "eligible" {
				return nil, errWSMuxCooldown
			}
			*started = time.Now()
			return nil, context.DeadlineExceeded
		},
		func(string, int) time.Duration { return time.Second }, &network.WSMuxOptions{}, func() {},
		func(addr string, started time.Time, _ error) { recorded[addr] = started })
	if conn != nil || used != 1 || visited != 2 || len(recorded) != 3 || recorded["eligible"].IsZero() {
		t.Fatalf("race used %d attempts, visited %d backups and recorded %v", used, visited, recorded)
	}
}

func TestWSSMuxRaceReleasesAnUnusedBackupSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &WsMuxTransport{upgradeSlots: make(chan struct{}, 2)}
		release, ok := client.reserveUpgradePair()
		if !ok {
			t.Fatal("could not reserve the two slots")
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		defer func() { cancel(); <-done }()
		started := make(chan struct{})
		go func() {
			defer close(done)
			raceWSMuxDataRoutes(ctx, "primary", nil, time.Second, 0,
				func(ctx context.Context, _ string, _ time.Duration, _ *network.WSMuxOptions, _ *time.Time) (*websocket.Conn, error) {
					close(started)
					<-ctx.Done()
					return nil, ctx.Err()
				},
				func(string, int) time.Duration { return time.Second }, &network.WSMuxOptions{}, release,
				func(string, time.Time, error) {})
		}()
		<-started
		if got := len(client.upgradeSlots); got != 1 {
			t.Fatalf("the only eligible continuation holds %d upgrade slots, want 1", got)
		}
		cancel()
		<-done
		if got := len(client.upgradeSlots); got != 0 {
			t.Fatalf("upgrade slots in use after cancellation = %d, want 0", got)
		}
	})
}

func TestWSSMuxUnresponsiveCarrierReturnsItsPoolSlot(t *testing.T) {
	const token = "wssmux-half-open-test"
	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			http.Error(w, "proof unavailable", http.StatusInternalServerError)
			return
		}
		headers := http.Header{}
		headers.Set(network.WSSServerProofHeader, proof)
		headers.Set(network.WSMuxVersionHeader, "2")
		conn, err := upgrader.Upgrade(w, r, headers)
		if err != nil {
			return
		}
		defer conn.Close()
		// Accept the WebSocket and read smux keepalives without responding
		// or closing the connection.
		_, _ = io.Copy(io.Discard, network.WSMuxStream(conn))
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := smux.DefaultConfig()
	client := NewWSMuxClient(ctx, &WsMuxConfig{
		Endpoints: network.NewEndpoints(server.Listener.Addr().String()), Token: token,
		Mode: config.WSSMUX, DialTimeOut: 2 * time.Second, MuxVersion: 2, ConnPoolSize: 1,
		MaxFrameSize: cfg.MaxFrameSize, MaxReceiveBuffer: cfg.MaxReceiveBuffer, MaxStreamBuffer: cfg.MaxStreamBuffer,
	}, silentLogger())
	client.smuxConfig.KeepAliveInterval = 20 * time.Millisecond
	client.smuxConfig.KeepAliveTimeout = 100 * time.Millisecond
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.tunnelDialer()
	}()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("silent carrier did not time out")
	}
	select {
	case <-client.poolLost:
		if got := atomic.LoadInt32(&client.poolConnections); got != 0 {
			t.Fatalf("loss notification advertised %d open carriers, want 0", got)
		}
	default:
		t.Fatal("carrier did not establish and then notify the pool of its loss")
	}
}

func TestWSSMuxContinuationBudgetSkipsASupersededRoute(t *testing.T) {
	const token = "continuation-budget-test"
	stall := func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}
	primary := httptest.NewTLSServer(http.HandlerFunc(stall))
	defer primary.Close()

	upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
	backup := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timer := time.NewTimer(1100 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
		proof, err := network.WSSServerAnswer(r.TLS, token)
		if err != nil {
			t.Error(err)
			return
		}
		headers := http.Header{}
		headers.Set(network.WSSServerProofHeader, proof)
		if conn, err := upgrader.Upgrade(w, r, headers); err == nil {
			conn.Close()
		}
	}))
	defer backup.Close()

	client := &WsMuxTransport{upgradeSlots: make(chan struct{}, 2)}
	changed := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Record a newer successful attempt while this earlier upgrade
		// remains in flight. Its timeout no longer owns the route.
		addr := r.Context().Value(http.LocalAddrContextKey).(net.Addr).String()
		client.dataRoutes.recordResult(addr, time.Now(), nil, true)
		stall(w, r)
	}))
	defer changed.Close()
	backupAddr := backup.Listener.Addr().String()
	client.config = &WsMuxConfig{
		Endpoints: network.NewEndpoints(primary.Listener.Addr().String(), backupAddr, changed.Listener.Addr().String()),
		Token:     token, Mode: config.WSSMUX, DialTimeOut: 4 * time.Second,
	}
	client.logger = silentLogger()

	conn, err := client.dialTunnel(t.Context(), &network.WSMuxOptions{})
	if err != nil {
		t.Fatalf("slow backup should fit in the remaining budget without the superseded route: %v", err)
	}
	defer conn.Close()
	if got := conn.RemoteAddr().String(); got != backupAddr {
		t.Fatalf("connected to %s, want the slow backup %s", got, backupAddr)
	}
}

func TestWSSMuxUsesRouteThatRecoversDuringFallback(t *testing.T) {
	const token = "wssmux-recovered-route-test"
	for _, first := range []bool{true, false} {
		name := "recovered backup"
		if first {
			name = "recovered preferred route"
		}
		t.Run(name, func(t *testing.T) {
			fallbackStarted := make(chan struct{})
			failFallback := make(chan struct{})
			finishFallback := sync.OnceFunc(func() { close(failFallback) })
			var fallbackAttempts atomic.Int32
			fallback := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if fallbackAttempts.Add(1) == 1 {
					close(fallbackStarted)
				}
				select {
				case <-failFallback:
					http.Error(w, "unavailable", http.StatusServiceUnavailable)
				case <-r.Context().Done():
				}
			}))
			defer fallback.Close()
			defer finishFallback()

			upgrader := websocket.Upgrader{Subprotocols: []string{network.WSMuxBinaryProtocol}}
			recovered := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				proof, err := network.WSSServerAnswer(r.TLS, token)
				if err != nil {
					t.Error(err)
					return
				}
				response := http.Header{network.WSSServerProofHeader: []string{proof}}
				if conn, err := upgrader.Upgrade(w, r, response); err == nil {
					conn.Close()
				}
			}))
			defer recovered.Close()

			recoveredAddr := recovered.Listener.Addr().String()
			fallbackAddr := fallback.Listener.Addr().String()
			var endpoints *network.Endpoints
			if first {
				endpoints = network.NewEndpoints(recoveredAddr, fallbackAddr)
			} else {
				// With spread enabled, the initially unavailable third
				// endpoint is filtered before the usable fallback is dialed.
				endpoints = network.NewEndpoints("primary-without-port", fallbackAddr, recoveredAddr)
				endpoints.SetSpread(true)
			}
			client := &WsMuxTransport{config: &WsMuxConfig{
				Endpoints: endpoints, Token: token, Mode: config.WSSMUX, DialTimeOut: 4 * time.Second,
			}}
			client.logger = silentLogger()
			client.dataRoutes.record(recoveredAddr, time.Now(), false)

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			type dialResult struct {
				conn *websocket.Conn
				err  error
			}
			finished := make(chan dialResult, 1)
			go func() {
				conn, err := client.dialTunnel(ctx, &network.WSMuxOptions{})
				finished <- dialResult{conn, err}
			}()
			select {
			case <-fallbackStarted:
			case <-ctx.Done():
				t.Fatal("fallback did not start")
			}
			expireWSMuxRetry(&client.dataRoutes, recoveredAddr)
			finishFallback()
			result := <-finished
			if result.err != nil || result.conn == nil {
				t.Fatalf("pending dial missed the recovered route: %v", result.err)
			}
			defer result.conn.Close()
			if got := result.conn.RemoteAddr().String(); got != recoveredAddr {
				t.Fatalf("connected to %s, want recovered route %s", got, recoveredAddr)
			}
			if got := fallbackAttempts.Load(); got != 1 {
				t.Fatalf("failed fallback retried %d times within the round", got)
			}
		})
	}
}
