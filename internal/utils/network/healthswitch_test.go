package network

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestHealthSteeringSwitchesIPv4ToIPv6AndBack(t *testing.T) {
	v4, v6 := "192.0.2.1:443", "[2001:db8::1]:443"
	e := NewEndpoints(v4, v6)
	e.steer.Store(true)
	choice := &healthChoice{candidate: -1, incumbent: -1}
	var moves [][2]string
	e.SetHealthRouting(t.Context(), nil, func(from, to string) {
		if e.Current() != to || e.Next() != to {
			t.Fatal("transport was asked to reconnect before the new address was published")
		}
		moves = append(moves, [2]string{from, to})
	}, false)
	// A still-connected but degraded IPv4 path needs three better samples.
	scores := []EndpointScore{{Reachable: true, Score: 200}, {Reachable: true, Score: 100}}
	for i := 0; i < 2; i++ {
		e.applyHealthScores(context.Background(), choice, scores, e.health.Load(), nil)
		if e.Current() != v4 || len(moves) != 0 {
			t.Fatal("one or two bad samples switched the tunnel")
		}
	}
	e.applyHealthScores(context.Background(), choice, scores, e.health.Load(), nil)
	if e.Current() != v6 || len(moves) != 1 || moves[0] != [2]string{v4, v6} {
		t.Fatalf("degraded IPv4 did not move the active tunnel to IPv6: %v", moves)
	}
	// A dead active IPv6 path falls back immediately, without waiting a streak.
	scores[1].Reachable = false
	e.applyHealthScores(context.Background(), choice, scores, e.health.Load(), nil)
	if e.Current() != v4 || len(moves) != 2 || moves[1] != [2]string{v6, v4} {
		t.Fatalf("dead IPv6 did not move the tunnel back to IPv4: %v", moves)
	}
	// Ordinary dial selection must not restart an already reconnecting runner.
	e.Prefer(v6)
	e.Rotate()
	if len(moves) != 2 {
		t.Fatal("a dial decision triggered an extra restart")
	}
}

func TestHealthSteeringRequiresConsecutiveEvidence(t *testing.T) {
	e := NewEndpoints("v4:443", "v6:443", "other:443")
	e.steer.Store(true)
	choice := &healthChoice{candidate: -1, incumbent: -1}
	good := []EndpointScore{{Reachable: true, Score: 200}, {Reachable: true, Score: 100}, {Reachable: true, Score: 180}}
	check := func(scores []EndpointScore) { e.applyHealthScores(context.Background(), choice, scores, nil, nil) }
	check(good)
	check(good)
	check(make([]EndpointScore, 3)) // all paths down breaks the evidence streak
	check(good)
	if e.Current() != "v4:443" {
		t.Fatal("unreachable measurement did not reset the improvement streak")
	}
	check(good)
	e.Prefer("other:443") // reconnect chose a new incumbent
	check(good)
	if e.Current() != "other:443" {
		t.Fatal("samples against a previous incumbent triggered a switch")
	}
	// A small gain must not cause a disruptive reconnect.
	near := []EndpointScore{{Reachable: true, Score: 200}, {Reachable: true, Score: 170}, {Reachable: true, Score: 180}}
	for i := 0; i < 4; i++ {
		check(near)
	}
	if e.Current() != "other:443" {
		t.Fatal("less than 15% improvement switched the tunnel")
	}
}

func TestHealthSteeringChangesWebSocketDataWithoutMovingControl(t *testing.T) {
	v4, v6 := "192.0.2.1:443", "[2001:db8::1]:443"
	e := NewEndpoints(v4, v6)
	e.SetHealthRouting(t.Context(), nil, nil, true)
	e.steer.Store(true)
	policy := e.health.Load()
	scores := []EndpointScore{{Reachable: true, Score: 200}, {Reachable: true, Score: 100}}
	choice := &healthChoice{}
	for range 3 {
		e.applyHealthScores(t.Context(), choice, scores, policy, nil)
	}
	if e.Current() != v4 || e.Next() != v6 {
		t.Fatalf("want IPv4 control and IPv6 data, got %s and %s", e.Current(), e.Next())
	}
	e.Rotate()
	if e.Current() != v6 {
		t.Fatal("control dial failure did not rotate to the alternate address")
	}
	e.Prefer(v6)
	scores[1].Reachable = false
	e.applyHealthScores(t.Context(), &healthChoice{}, scores, e.health.Load(), nil)
	if e.Current() != v6 || e.Next() != v4 {
		t.Fatalf("want IPv6 control and IPv4 data, got %s and %s", e.Current(), e.Next())
	}
}

func TestHealthFallbackCarrierStartsFromControlRoute(t *testing.T) {
	control, data := "192.0.2.1:443", "[2001:db8::1]:443"
	e := NewEndpoints(control, data)
	e.steer.Store(true)
	e.SetHealthRouting(t.Context(), nil, nil, true)
	old := e.health.Load()
	e.applyHealthScores(t.Context(), &healthChoice{}, []EndpointScore{{}, {Reachable: true, Score: 1}}, old, nil)
	if e.Current() != control || e.Next() != data {
		t.Fatal("test did not establish distinct WebSocket control and data routes")
	}

	e.SetHealthRouting(t.Context(), nil, nil, false)
	e.applyHealthScores(t.Context(), &healthChoice{}, []EndpointScore{{Reachable: true, Score: 1}, {}}, old, nil)
	if e.Current() != control || e.Next() != control {
		t.Fatalf("fallback inherited the old data route: control %s, data %s", e.Current(), e.Next())
	}

	e.SetHealthRouting(t.Context(), nil, nil, true)
	if e.Next() != control {
		t.Fatalf("new WebSocket carrier inherited the old data route: %s", e.Next())
	}
}

func TestHealthProbesStopWhenTheirCarrierRetires(t *testing.T) {
	e := NewEndpoints("primary:443", "backup:443")
	carrier, retire := context.WithCancel(t.Context())
	defer retire()
	started, finished := make(chan struct{}, 2), make(chan struct{}, 2)
	e.SetHealthRouting(carrier, func(ctx context.Context, addr string, _ int) EndpointScore {
		started <- struct{}{}
		<-ctx.Done()
		finished <- struct{}{}
		return EndpointScore{Addr: addr, Reachable: addr == "backup:443", Score: 1}
	}, func(_, _ string) { t.Error("retired carrier triggered a reconnect") }, false)

	ctx, cancel := context.WithCancel(t.Context())
	stopped := e.EnableHealthSteering(ctx, time.Millisecond, nil)
	defer func() { cancel(); <-stopped }()
	wait := func(ch <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for %s", what)
		}
	}
	for range 2 {
		wait(started, "probe start")
	}
	retire()
	for range 2 {
		wait(finished, "probe cancellation")
	}

	// A batch that completed concurrently with retirement must also be dropped,
	// even while the next carrier has yet to install its policy.
	e.applyHealthScores(t.Context(), &healthChoice{}, []EndpointScore{{}, {Reachable: true, Score: 1}}, e.health.Load(), nil)
	if e.Current() != "primary:443" {
		t.Fatal("retired carrier's scores changed the shared route")
	}
}

func TestHealthSwitchStopsWithContext(t *testing.T) {
	e := NewEndpoints("v4:443", "v6:443")
	e.steer.Store(true)
	e.SetHealthRouting(t.Context(), nil, func(_, _ string) { t.Fatal("switch callback ran after cancellation") }, false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e.applyHealthScores(ctx, &healthChoice{}, []EndpointScore{{}, {Reachable: true, Score: 1}}, e.health.Load(), nil)
	if e.Current() != "v4:443" {
		t.Fatal("cancelled scorer changed the active path")
	}
}

func TestWebSocketHealthBatchStartedBeforeControlReconnect(t *testing.T) {
	const primary, backup = "primary:443", "backup:443"
	for _, connected := range []string{primary, backup} {
		t.Run(connected, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				endpoints := NewEndpoints(primary, backup)
				started := make(chan struct{}, 2)
				cancelled := make(chan struct{}, 2)
				release := make(chan struct{})
				ctx, cancel := context.WithCancel(t.Context())
				endpoints.SetHealthRouting(ctx, func(ctx context.Context, addr string, _ int) EndpointScore {
					select {
					case started <- struct{}{}:
					default:
					}
					select {
					case <-release:
					case <-ctx.Done():
						cancelled <- struct{}{}
					}
					return EndpointScore{Addr: addr, Reachable: addr != connected, Score: 1}
				}, nil, true)
				const interval = time.Second
				stopped := endpoints.EnableHealthSteering(ctx, interval, nil)
				defer func() { cancel(); <-stopped }()
				<-started
				<-started

				// WSSMux pins the data route once its control upgrade succeeds.
				endpoints.Prefer(connected)
				synctest.Wait()
				if got := len(cancelled); got != 2 {
					t.Fatalf("reconnecting control cancelled %d/2 probes", got)
				}
				for range 2 {
					<-cancelled
				}
				close(release)
				synctest.Wait()
				if got := endpoints.Next(); got != connected {
					t.Fatalf("pre-reconnect measurement moved data to %s, want %s", got, connected)
				}

				// A full, fresh batch can independently steer new data dials.
				time.Sleep(interval)
				synctest.Wait()
				if got := endpoints.Next(); got == connected || endpoints.Current() != connected {
					t.Fatalf("fresh measurement left data at %s or moved control to %s", got, endpoints.Current())
				}
			})
		})
	}
}
