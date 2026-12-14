package transport

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
)

func TestWSSMuxGrowthRequiresSustainedLoadAndCPUHeadroom(t *testing.T) {
	for _, tt := range []struct {
		name                                      string
		eligible, sampled, pressure, rate, demand bool
		want                                      bool
	}{
		{name: "connection demand alone", eligible: true, sampled: true, demand: true},
		{name: "uncongested high-rate carrier", eligible: true, sampled: true, rate: true},
		{name: "high CPU or spare capacity", sampled: true, pressure: true, rate: true, demand: true},
		{name: "persistently queued TCP", eligible: true, sampled: true, pressure: true, want: true},
		{name: "high throughput with sustained server demand", eligible: true, sampled: true, rate: true, demand: true, want: true},
		{name: "throughput fallback without TCP telemetry", eligible: true, rate: true, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var g wssMuxPoolGrowth
			for i := 1; i <= 4; i++ {
				got := g.sustained(tt.eligible, tt.sampled, tt.pressure, tt.rate, tt.demand)
				if want := tt.want && i == 3; got != want {
					t.Fatalf("interval %d: grow = %v, want %v", i, got, want)
				}
			}
			g.sustained(false, tt.sampled, tt.pressure, tt.rate, tt.demand)
			if g.sustained(tt.eligible, tt.sampled, tt.pressure, tt.rate, tt.demand) {
				t.Fatal("an interruption did not reset the sustained-load window")
			}
		})
	}
}

func TestWSSMuxCPUHeadroomRequiresValidSamples(t *testing.T) {
	var cpu wssMuxCPU
	now := time.Now()
	capacity := float64(runtime.GOMAXPROCS(0))
	if cpu.sample(now, 0) {
		t.Fatal("baseline alone reported headroom")
	}
	if cpu.sample(now.Add(time.Second), capacity) {
		t.Fatal("saturated CPU reported headroom")
	}
	if !cpu.sample(now.Add(2*time.Second), capacity*1.5) {
		t.Fatal("half utilized CPU did not report headroom")
	}
	if cpu.sample(now.Add(3*time.Second), 0) {
		t.Fatal("a decreasing CPU counter reported headroom")
	}
}

func TestWSSMuxCarrierFlappingCannotKeepWarmupDialing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var open, pending, taken int32
		lost, ready := make(chan struct{}, 1), make(chan struct{}, 1)
		var attempts atomic.Int32
		go poolSizer{
			ctx: ctx, log: silentLogger(), size: 2, maxSize: 2, mux: true,
			open: &open, pending: &pending, taken: &taken, sessionLost: lost, sessionReady: ready,
			spawn: func(fn func()) { fn() },
			dial:  func() { attempts.Add(1) },
		}.maintain()
		synctest.Wait()
		lost <- struct{}{}
		synctest.Wait()
		before := attempts.Load()
		for range 8 {
			ready <- struct{}{}
			lost <- struct{}{}
			synctest.Wait()
		}
		if extra := attempts.Load() - before; extra != 0 {
			t.Fatalf("repeated carrier events launched %d extra dials before the next tick", extra)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if repairs := attempts.Load() - before; repairs != 2 {
			t.Fatalf("the next tick launched %d repairs, want 2", repairs)
		}
	})
}

func TestWSSMuxRefillsTheWarmPoolAsReplacementCarriersBecomeReady(t *testing.T) {
	for _, tt := range []struct {
		name        string
		anotherLoss bool
	}{
		{name: "healthy replacements"},
		{name: "replacement drops", anotherLoss: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const floor, pendingLimit = 4, 2
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX, ConnPoolSize: floor}, silentLogger())
				atomic.StoreInt32(&client.poolConnections, floor)
				var taken, attempts int32
				dials := make(chan func(), floor)
				go poolSizer{
					ctx: ctx, log: silentLogger(), size: floor, maxSize: floor, maxPending: pendingLimit, mux: true,
					adaptiveWS: true, open: &client.poolConnections, pending: &client.dialingConnections, taken: &taken,
					sessionLost: client.poolLost, sessionReady: client.poolReady, dialSlotReleased: client.poolDialReleased,
					startReservedDial: func(target int) bool {
						finish, ok := client.beginPoolDial(target, pendingLimit)
						if ok {
							atomic.AddInt32(&attempts, 1)
							dials <- finish
						}
						return ok
					},
				}.maintain()
				synctest.Wait()
				atomic.StoreInt32(&client.poolConnections, 0)
				client.poolLost <- struct{}{}
				synctest.Wait()
				if got := len(dials); got != pendingLimit {
					t.Fatalf("initial repair started %d dials, want %d", got, pendingLimit)
				}
				promote := func() {
					t.Helper()
					select {
					case finish := <-dials:
						atomic.AddInt32(&client.poolConnections, 1)
						finish()
						client.poolReady <- struct{}{}
						synctest.Wait()
					default:
						t.Fatal("repair left no pending dial before reaching the floor")
					}
				}
				promote()
				if got := atomic.LoadInt32(&attempts); got != 3 {
					t.Fatalf("after the first replacement became ready, got %d attempts, want 3 before the next tick", got)
				}
				if tt.anotherLoss {
					atomic.AddInt32(&client.poolConnections, -1)
					client.poolLost <- struct{}{}
					synctest.Wait()
					promote()
					promote()
					if got := atomic.LoadInt32(&attempts); got != 3 {
						t.Fatalf("an unstable replacement wave started %d attempts, want 3", got)
					}
					return
				}
				for range floor - 1 {
					promote()
				}
				if open, pending := atomic.LoadInt32(&client.poolConnections), atomic.LoadInt32(&client.dialingConnections); open != floor || pending != 0 {
					t.Fatalf("before the next sizing tick: %d carriers and %d pending, want %d and 0", open, pending, floor)
				}
			})
		})
	}
}

func TestWSSMuxReadyCarrierResumesARepairBlockedByPendingDials(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var open, pending, taken, attempts int32
		lost, ready := make(chan struct{}, 1), make(chan struct{}, 1)
		go poolSizer{
			ctx: ctx, log: silentLogger(), size: 4, maxSize: 4, maxPending: 2, mux: true,
			open: &open, pending: &pending, taken: &taken, sessionLost: lost, sessionReady: ready,
			spawn: func(fn func()) { fn() },
			dial: func() {
				atomic.AddInt32(&attempts, 1)
				atomic.AddInt32(&pending, 1)
			},
		}.maintain()
		synctest.Wait()
		promote := func() {
			atomic.AddInt32(&open, 1)
			atomic.AddInt32(&pending, -1)
			ready <- struct{}{}
			synctest.Wait()
		}
		promote()
		if got := atomic.LoadInt32(&attempts); got != 3 {
			t.Fatalf("warm-up scheduled %d dials, want 3", got)
		}

		atomic.AddInt32(&open, -1)
		lost <- struct{}{}
		synctest.Wait()
		if got := atomic.LoadInt32(&attempts); got != 3 {
			t.Fatalf("loss exceeded the limit on pending dials: %d attempts", got)
		}
		promote()
		if got := atomic.LoadInt32(&attempts); got != 4 {
			t.Fatalf("the freed dial slot did not resume repair: %d attempts, want 4", got)
		}
		promote()
		if got := atomic.LoadInt32(&attempts); got != 4 {
			t.Fatalf("another ready carrier launched a second early repair: %d attempts", got)
		}
	})
}

func TestWSSMuxLossArmsRouteRetryBeforeTheNextSizingTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		const addr = "data"
		endpoints := []string{addr}
		var routes wsMuxDataRoutes
		var open, pending, taken, attempts int32
		lost := make(chan struct{}, 1)
		go poolSizer{
			ctx: ctx, log: silentLogger(), size: 1, maxSize: 1, mux: true,
			open: &open, pending: &pending, taken: &taken, sessionLost: lost,
			canDial:      func() bool { return routes.anyAvailable(endpoints, time.Now()) },
			routeRetryAt: func(now time.Time) time.Time { return routes.nextEligible(endpoints, now) },
			spawn:        func(fn func()) { fn() },
			dial: func() {
				atomic.AddInt32(&attempts, 1)
				atomic.AddInt32(&open, 1)
			},
		}.maintain()
		synctest.Wait()

		retryAt := time.Now().Add(500 * time.Millisecond)
		routes.mu.Lock()
		routes.routes = map[string]wsMuxDataRoute{addr: {retryAt: retryAt}}
		routes.mu.Unlock()
		atomic.AddInt32(&open, -1)
		lost <- struct{}{}
		synctest.Wait()

		time.Sleep(time.Until(retryAt) - time.Millisecond)
		synctest.Wait()
		if got := atomic.LoadInt32(&attempts); got != 1 {
			t.Fatalf("attempts while the route was cooling = %d, want 1", got)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if got := atomic.LoadInt32(&open); got != 1 {
			t.Fatalf("open carriers at route recovery = %d, want 1", got)
		}
	})
}

func TestWSSMuxFailedDialFreesASlotForPendingFloorRepair(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX, ConnPoolSize: 4}, silentLogger())
		var taken int32
		dials := make(chan func(), 8)
		go poolSizer{
			ctx: ctx, log: silentLogger(), size: 4, maxSize: 4, maxPending: 2, mux: true,
			open: &client.poolConnections, pending: &client.dialingConnections, taken: &taken,
			sessionLost: client.poolLost, sessionReady: client.poolReady, dialSlotReleased: client.poolDialReleased,
			spawn: func(fn func()) { fn() },
			dial: func() {
				if finish, ok := client.beginPoolDial(4, 2); ok {
					dials <- finish
				}
			},
		}.maintain()
		synctest.Wait()

		first, second := <-dials, <-dials
		atomic.AddInt32(&client.poolConnections, 1)
		first()
		client.poolReady <- struct{}{}
		synctest.Wait()
		third := <-dials

		atomic.AddInt32(&client.poolConnections, -1)
		client.poolLost <- struct{}{}
		synctest.Wait()
		if len(dials) != 0 {
			t.Fatal("repair exceeded the pending dial limit")
		}

		second()
		synctest.Wait()
		if got := len(dials); got != 1 {
			t.Fatalf("repair started %d dials after a failed upgrade freed its slot, want 1", got)
		}
		fourth := <-dials
		third()
		fourth()
		synctest.Wait()
		if got := len(dials); got != 0 {
			t.Fatalf("further failures triggered %d extra dials before the next tick", got)
		}
	})
}

func TestWSSMuxEmptyWarmupRetriesWhenARouteReopens(t *testing.T) {
	testWSSMuxWarmupRetriesWhenARouteReopens(t, 0)
}

func TestWSSMuxPartialWarmupRetriesWhenARouteReopens(t *testing.T) {
	testWSSMuxWarmupRetriesWhenARouteReopens(t, 1)
}

func testWSSMuxWarmupRetriesWhenARouteReopens(t *testing.T, ready int) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		const addr = "data"
		endpoints := []string{addr}
		var routes wsMuxDataRoutes
		floor := ready + 1
		client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX, ConnPoolSize: floor}, silentLogger())
		var taken int32
		dials := make(chan func(), floor+1)
		go poolSizer{
			ctx: ctx, log: silentLogger(), size: floor, maxSize: floor, maxPending: floor, mux: true,
			open: &client.poolConnections, pending: &client.dialingConnections, taken: &taken,
			sessionReady: client.poolReady, dialSlotReleased: client.poolDialReleased,
			dialFailed:   client.poolDialFailed,
			canDial:      func() bool { return routes.anyAvailable(endpoints, time.Now()) },
			routeRetryAt: func(now time.Time) time.Time { return routes.nextEligible(endpoints, now) },
			spawn:        func(fn func()) { fn() },
			dial: func() {
				if finish, ok := client.beginPoolDial(floor, floor); ok {
					dials <- finish
				}
			},
		}.maintain()
		synctest.Wait()
		for range ready {
			atomic.AddInt32(&client.poolConnections, 1)
			(<-dials)()
			client.poolReady <- struct{}{}
			synctest.Wait()
		}
		failed := <-dials

		cooldown := 400 * time.Millisecond
		routes.mu.Lock()
		routes.routes = map[string]wsMuxDataRoute{addr: {retryAt: time.Now().Add(cooldown)}}
		routes.mu.Unlock()
		failed()
		client.notifyFailedTunnelDial()
		synctest.Wait()
		time.Sleep(cooldown - time.Millisecond)
		synctest.Wait()
		if len(dials) != 0 {
			t.Fatal("warm-up retried while the route was still cooling down")
		}

		time.Sleep(time.Millisecond)
		synctest.Wait()
		if len(dials) != 1 {
			t.Fatal("warm-up waited for the sizing tick after the route reopened")
		}
		(<-dials)()
		client.notifyFailedTunnelDial()
		synctest.Wait()
		if len(dials) != 0 {
			t.Fatal("another failed dial triggered a second retry before the sizing tick")
		}
	})
}

func TestWSSMuxPendingRepairSurvivesASizingTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		open := int32(1)
		var pending, taken, attempts int32
		lost, released := make(chan struct{}, 1), make(chan struct{}, 1)
		go poolSizer{
			ctx: ctx, log: silentLogger(), size: 2, maxSize: 2, maxPending: 1, mux: true,
			open: &open, pending: &pending, taken: &taken, sessionLost: lost, dialSlotReleased: released,
			spawn: func(fn func()) { fn() },
			dial: func() {
				atomic.AddInt32(&attempts, 1)
				atomic.AddInt32(&pending, 1)
			},
		}.maintain()
		synctest.Wait()
		atomic.AddInt32(&open, -1)
		lost <- struct{}{}
		synctest.Wait()

		// The outstanding dial still occupies the only pending slot when
		// the sizing tick rechecks the empty pool.
		time.Sleep(time.Second)
		synctest.Wait()
		if got := atomic.LoadInt32(&attempts); got != 1 {
			t.Fatalf("the tick launched a dial without a free pending slot: %d attempts", got)
		}
		atomic.AddInt32(&pending, -1)
		released <- struct{}{}
		synctest.Wait()
		if got := atomic.LoadInt32(&attempts); got != 2 {
			t.Fatalf("repair did not resume when the slot opened after the tick: %d attempts", got)
		}
	})
}

func TestWSSMuxRepairStaysPendingWhenCapacityTakesTheLastDialSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX, ConnPoolSize: 1}, silentLogger())
		var taken int32
		dials := make(chan func(), 2)
		const floor, pendingLimit = 1, 1
		var afterFirstDial func()
		tryDial := func(target int) bool {
			if afterFirstDial != nil {
				afterFirstDial()
				afterFirstDial = nil
			}
			finish, ok := client.beginPoolDial(target, pendingLimit)
			if !ok {
				return false
			}
			dials <- finish
			return true
		}
		go poolSizer{
			ctx: ctx, log: silentLogger(), size: floor, maxSize: 2, maxPending: pendingLimit, mux: true,
			open: &client.poolConnections, pending: &client.dialingConnections, taken: &taken,
			sessionLost: client.poolLost, dialSlotReleased: client.poolDialReleased,
			startReservedDial: tryDial,
		}.maintain()
		synctest.Wait()
		first := <-dials
		atomic.AddInt32(&client.poolConnections, 1)
		first()
		synctest.Wait()

		// A capacity request can reserve between the pool's occupancy
		// snapshot and the repair's attempt to claim the pending slot.
		var releaseCapacity func()
		afterFirstDial = func() {
			releaseCapacity, _ = client.beginPoolDial(2, pendingLimit)
		}
		atomic.AddInt32(&client.poolConnections, -1)
		client.poolLost <- struct{}{}
		synctest.Wait()
		if releaseCapacity == nil || len(dials) != 0 {
			t.Fatal("the capacity request did not take the only pending slot")
		}
		releaseCapacity()
		synctest.Wait()
		if len(dials) != 1 {
			t.Fatal("repair did not start when the capacity request released the slot")
		}
		(<-dials)()
	})
}

func TestWSSMuxDeferredCapacityRequestsCoalesceAfterCooldown(t *testing.T) {
	upgrades := make(chan time.Time, 16)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upgrades <- time.Now()
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	addr := server.Listener.Addr().String()
	client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX,
		Endpoints: network.NewEndpoints(addr), Token: "deferred-capacity-test-token",
		ConnPoolSize: 1, MaxSessions: 2, DialTimeOut: time.Second}, silentLogger())
	defer func() { client.state.Stop(); client.state.Wait() }()

	// The floor is already installed. An explicit control request, not
	// floor repair, must replace the missing capacity for a queued user.
	atomic.StoreInt32(&client.poolConnections, 1)
	reopen := time.Now().Add(300 * time.Millisecond)
	client.dataRoutes.routes = map[string]wsMuxDataRoute{addr: {fullUntil: reopen}}
	request := client.control().asked
	for range 12 {
		request(time.Now())
	}

	select {
	case started := <-upgrades:
		if started.Before(reopen) {
			t.Fatal("data upgrade bypassed the route cooldown")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server capacity request was lost while the route cooled down")
	}
	client.state.Wait()
	if retries := len(upgrades); retries != 1 {
		t.Fatalf("coalesced capacity requests launched %d recovery dials, want one", retries)
	}
}

func TestWSSMuxPoolRepairsAsSoonAsARouteLeavesCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		const addr = "data"
		endpoints := []string{addr}
		retryAt := time.Now().Add(1500 * time.Millisecond)
		routes := wsMuxDataRoutes{routes: map[string]wsMuxDataRoute{addr: {retryAt: retryAt}}}
		var open, pending, taken, attempts int32
		go poolSizer{
			ctx: ctx, log: silentLogger(), size: 1, maxSize: 1, mux: true,
			open: &open, pending: &pending, taken: &taken,
			canDial:      func() bool { return routes.anyAvailable(endpoints, time.Now()) },
			routeRetryAt: func(now time.Time) time.Time { return routes.nextEligible(endpoints, now) },
			spawn:        func(fn func()) { fn() },
			dial: func() {
				atomic.AddInt32(&attempts, 1)
				if routes.available(addr, time.Now()) {
					atomic.AddInt32(&open, 1)
				}
			},
		}.maintain()
		synctest.Wait()
		time.Sleep(time.Until(retryAt) - time.Millisecond)
		synctest.Wait()
		if got := atomic.LoadInt32(&attempts); got != 1 {
			t.Fatalf("the pool launched %d dials before the route was eligible, want only the initial attempt", got)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if got := atomic.LoadInt32(&open); got != 1 {
			t.Fatalf("open carriers = %d when the cooldown ended, want 1 without waiting for a tick", got)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if got := atomic.LoadInt32(&attempts); got != 2 {
			t.Fatalf("cooldown repair left %d dials, want 2", got)
		}
	})
}

func TestWSSMuxDeferredCapacityRequestIsBoundedByPairingAndGeneration(t *testing.T) {
	for _, tt := range []struct {
		name     string
		cooldown time.Duration
		stop     bool
	}{
		{name: "pairing expired", cooldown: 4 * time.Second},
		{name: "generation stopped", cooldown: time.Second, stop: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const addr = "missing-port"
				client := NewWSMuxClient(t.Context(), &WsMuxConfig{Mode: config.WSSMUX,
					Endpoints: network.NewEndpoints(addr), EdgeIP: "127.0.0.1",
					ConnPoolSize: 1, MaxSessions: 2, DialTimeOut: time.Second}, silentLogger())
				defer func() { client.state.Stop(); client.state.Wait() }()
				client.dataRoutes.routes = map[string]wsMuxDataRoute{addr: {
					retryAt: time.Now().Add(tt.cooldown),
				}}
				client.control().asked(time.Now())
				synctest.Wait()
				if tt.stop {
					client.state.Stop()
				}
				time.Sleep(5 * time.Second)
				synctest.Wait()
				if got := client.dataRoutes.snapshot([]string{addr}); len(got) != 0 {
					t.Fatalf("stale capacity request attempted an upgrade: %+v", got)
				}
			})
		})
	}
}

// The kernel reports physical closes separately even for a simultaneous cut.
// The second loss must not wait for the next sizing tick if the first
// replacement is still in flight and another slot is available.
func TestWSSMuxStaggeredFloorLoss(t *testing.T) {
	for _, limit := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("limit-%d", limit), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const floor = 8
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				client := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX, ConnPoolSize: floor}, silentLogger())
				atomic.StoreInt32(&client.poolConnections, floor)
				var taken int32
				starts := make(chan func(), floor)
				go poolSizer{
					ctx: ctx, log: silentLogger(), size: floor, maxSize: floor, maxPending: limit, mux: true, adaptiveWS: true,
					open: &client.poolConnections, pending: &client.dialingConnections, taken: &taken,
					sessionLost: client.poolLost, sessionReady: client.poolReady, dialSlotReleased: client.poolDialReleased,
					startReservedDial: func(target int) bool {
						finish, ok := client.beginPoolDial(target, limit)
						if ok {
							starts <- finish
						}
						return ok
					},
				}.maintain()
				synctest.Wait()
				lose := func(n int32) {
					atomic.AddInt32(&client.poolConnections, -n)
					client.poolLost <- struct{}{}
					synctest.Wait()
				}
				time.Sleep(100 * time.Millisecond)
				lose(1)
				if len(starts) != 1 {
					t.Fatal("missing initial repair")
				}
				time.Sleep(10 * time.Millisecond)
				at := time.Now()
				lose(1)
				if limit > 1 && len(starts) == 1 {
					time.Sleep(890 * time.Millisecond)
					synctest.Wait()
				}
				t.Logf("second loss to reservation check: %v, pending=%d", time.Since(at), len(starts))
				if time.Since(at) != 0 || len(starts) != min(2, limit) {
					t.Fatal("second repair delayed or exceeded pending limit")
				}
				if limit == 1 {
					// A saturated wave must resume once the first dial succeeds.
					atomic.AddInt32(&client.poolConnections, 1)
					(<-starts)()
					client.poolReady <- struct{}{}
					synctest.Wait()
					if len(starts) != 1 {
						t.Fatal("second repair did not resume after promotion")
					}
					(<-starts)()
					synctest.Wait()
					return
				}
				lose(2)
				if len(starts) != limit {
					t.Fatalf("coalesced loss started %d pending dials, want %d", len(starts), limit)
				}
				// A failed attempt releases capacity. Duplicate loss notifications
				// without a further decrease must not restart that attempt.
				(<-starts)()
				synctest.Wait()
				for range 4 {
					lose(0)
				}
				if len(starts) != limit-1 {
					t.Fatalf("retry storm after release: %d", len(starts))
				}
				for len(starts) > 0 {
					(<-starts)()
				}
				synctest.Wait()
			})
		})
	}
}

// Subsequent physical losses can occur while all routes are cooling down.
// Their unused reservations must survive until the existing gate reopens.
func TestWSSMuxStaggeredRepairRouteGate(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(fmt.Sprintf("shutdown=%t", shutdown), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				const floor, limit = 8, 3
				c := NewWSMuxClient(ctx, &WsMuxConfig{Mode: config.WSSMUX, ConnPoolSize: floor}, silentLogger())
				atomic.StoreInt32(&c.poolConnections, floor)
				endpoints := []string{"data"}
				var taken int32
				starts := make(chan func(), floor)
				go poolSizer{
					ctx: ctx, log: silentLogger(), size: floor, maxSize: floor, maxPending: limit, mux: true, adaptiveWS: true,
					open: &c.poolConnections, pending: &c.dialingConnections, taken: &taken,
					sessionLost: c.poolLost, sessionReady: c.poolReady, dialSlotReleased: c.poolDialReleased,
					canDial:      func() bool { return c.dataRoutes.anyAvailable(endpoints, time.Now()) },
					routeRetryAt: func(now time.Time) time.Time { return c.dataRoutes.nextEligible(endpoints, now) },
					startReservedDial: func(target int) bool {
						finish, ok := c.beginPoolDial(target, limit)
						if ok {
							starts <- finish
						}
						return ok
					},
				}.maintain()
				synctest.Wait()
				defer func() {
					cancel()
					synctest.Wait()
					for len(starts) > 0 {
						(<-starts)()
					}
				}()
				lose := func(n int32) {
					atomic.AddInt32(&c.poolConnections, -n)
					c.poolLost <- struct{}{}
					synctest.Wait()
				}
				time.Sleep(100 * time.Millisecond)
				lose(1)
				if len(starts) != 1 {
					t.Fatal("first loss not covered")
				}
				at := time.Now().Add(300 * time.Millisecond)
				c.dataRoutes.mu.Lock()
				c.dataRoutes.routes = map[string]wsMuxDataRoute{"data": {retryAt: at}}
				c.dataRoutes.mu.Unlock()
				lose(1)
				time.Sleep(40 * time.Millisecond)
				lose(1)
				lose(0)
				time.Sleep(time.Until(at) - time.Millisecond)
				synctest.Wait()
				if len(starts) != 1 {
					t.Fatal("reservation bypassed cooldown")
				}
				if shutdown {
					cancel()
					synctest.Wait()
				}
				time.Sleep(time.Millisecond)
				synctest.Wait()
				want := limit
				if shutdown {
					want = 1
				}
				if len(starts) != want {
					t.Fatalf("at route reopening got %d reservations, want %d", len(starts), want)
				}
				if !shutdown {
					(<-starts)()
					synctest.Wait()
					lose(0)
					if len(starts) != limit-1 {
						t.Fatal("replayed failed reservation")
					}
				}
			})
		})
	}
}
