package transport

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils/network"
)

const wsMuxDataRetryDelay = 2 * time.Second

type wsMuxDataRoute struct {
	started       time.Time
	lastFailure   string
	lastFailureAt time.Time
	lastSuccessAt time.Time
	retryAt       time.Time
	attempts      uint64
	failures      uint64
	capacity      uint64
	fullUntil     time.Time
	handshake     time.Duration
	failureStreak int
	probe         bool
}

type wsMuxDataRoutes struct {
	mu             sync.Mutex
	routes         map[string]wsMuxDataRoute
	fallbackCursor atomic.Uint64
}

func (r *wsMuxDataRoutes) available(addr string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	state := r.routes[addr]
	return state.available(now)
}

func (s wsMuxDataRoute) available(now time.Time) bool {
	return !s.waitingForProbe() && !now.Before(s.retryAt) && !now.Before(s.fullUntil)
}

func (s wsMuxDataRoute) waitingForProbe() bool {
	// A parallel success can clear the cooldown while the probe is still
	// running. Keep the claim until it finishes, but allow ordinary dials.
	return s.probe && (!s.retryAt.IsZero() || !s.fullUntil.IsZero())
}

func (r *wsMuxDataRoutes) anyAvailable(endpoints []string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, addr := range endpoints {
		if r.routes[addr].available(now) {
			return true
		}
	}
	return false
}

// nextEligible returns the earliest known end of a route cooldown. A route
// with a running probe already has a dial pending, with no known completion.
func (r *wsMuxDataRoutes) nextEligible(endpoints []string, now time.Time) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	var earliest time.Time
	for _, addr := range endpoints {
		state := r.routes[addr]
		if state.waitingForProbe() {
			continue
		}
		at := state.retryAt
		if state.fullUntil.After(at) {
			at = state.fullUntil
		}
		if !at.After(now) {
			return now
		}
		if earliest.IsZero() || at.Before(earliest) {
			earliest = at
		}
	}
	return earliest
}

func (r *wsMuxDataRoutes) blockedReason(endpoints []string, now time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, addr := range endpoints {
		if !now.Before(r.routes[addr].fullUntil) {
			return errWSMuxCooldown
		}
	}
	return network.ErrWSMuxCapacity
}

// begin allows parallel dials on healthy routes. A failed route gets one
// recovery probe. The timeout continuation belongs to the round that opened
// the circuit and can use the rest of that round's original budget.
func (r *wsMuxDataRoutes) begin(addr string, now, retryOf time.Time) (probe bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	state := r.routes[addr]
	if now.Before(state.fullUntil) {
		return false, network.ErrWSMuxCapacity
	}
	if state.waitingForProbe() || (now.Before(state.retryAt) && !state.started.Equal(retryOf)) {
		return false, errWSMuxCooldown
	}
	if !retryOf.IsZero() && (state.retryAt.IsZero() || !state.started.Equal(retryOf)) {
		return false, errWSMuxCooldown
	}
	if state.retryAt.IsZero() && state.fullUntil.IsZero() {
		return false, nil
	}
	state.probe = true
	r.routes[addr] = state
	return true, nil
}

func (r *wsMuxDataRoutes) finish(addr string, started, retryOf time.Time, probe bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if probe {
		state := r.routes[addr]
		state.probe = false
		r.routes[addr] = state
	}
	// A winning sibling or a canceled generation provides no evidence
	// about this endpoint. Release the probe so the next round can try it.
	if !errors.Is(err, context.Canceled) {
		r.recordLocked(addr, started, retryOf, err, true, probe)
	}
}

func (r *wsMuxDataRoutes) quickBudget(addr string, fallback, limit time.Duration) time.Duration {
	r.mu.Lock()
	duration := r.routes[addr].handshake
	r.mu.Unlock()
	if duration == 0 || limit <= fallback {
		return fallback
	}
	return min(limit, max(fallback, min(3*time.Second, 2*duration)))
}

func (r *wsMuxDataRoutes) record(addr string, started time.Time, success bool) {
	var err error
	if !success {
		err = errWSMuxRoute
	}
	r.recordResult(addr, started, err, true)
}

var errWSMuxRoute = errors.New("websocket mux data route failed")
var errWSMuxCooldown = errors.New("websocket mux data route is cooling down or being probed")

func (r *wsMuxDataRoutes) recordResult(addr string, started time.Time, err error, adaptive bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recordLocked(addr, started, time.Time{}, err, adaptive, false)
}

func (s *wsMuxDataRoute) recordCapacityCooldown(now time.Time) {
	s.retryAt = time.Time{}
	s.fullUntil = now.Add(wsMuxDataRetryDelay + rand.N(time.Second))
	s.lastFailureAt = now
	s.lastFailure = "BackPack admission limit"
	s.failureStreak = 0
}

func (r *wsMuxDataRoutes) recordLocked(addr string, started, retryOf time.Time, err error, adaptive, probe bool) {
	if r.routes == nil {
		r.routes = make(map[string]wsMuxDataRoute)
	}
	state := r.routes[addr]
	state.attempts++
	now := time.Now()
	full := errors.Is(err, network.ErrWSMuxCapacity)
	if full {
		state.capacity++
		if adaptive {
			// A capacity response reflects the server's admission decision.
			// Parallel responses share any cooldown already in progress.
			if !now.Before(state.fullUntil) {
				if started.After(state.started) {
					state.started = started
				}
				state.recordCapacityCooldown(now)
			}
			r.routes[addr] = state
			return
		}
	} else if err != nil {
		state.failures++
	}
	// Dials that were already in flight count toward diagnostics. Only
	// the opening failure or an admitted probe can advance the backoff.
	inFlightFailure := adaptive && err != nil && !probe &&
		(!state.retryAt.IsZero() || !state.fullUntil.IsZero()) && started.Before(state.lastFailureAt)
	// A handshake that succeeds after a transient failure proves the route
	// works again, even if it started first. A capacity rejection still
	// needs its own cooldown since the successful carrier can be using a slot.
	recoversRoute := adaptive && err == nil && !state.retryAt.IsZero()
	olderAttempt := started.Before(state.started)
	staleFailure := adaptive && err != nil && started.Before(state.lastSuccessAt)
	if (!olderAttempt || recoversRoute) && !inFlightFailure && !staleFailure {
		sameRound := state.failureStreak > 0 && !retryOf.IsZero() && retryOf.Equal(state.started)
		if !olderAttempt {
			state.started = started
		}
		state.retryAt = time.Time{}
		// A parallel result may update reachability and handshake timing
		// while a server admission cooldown is still in effect.
		if !adaptive || !now.Before(state.fullUntil) {
			state.fullUntil = time.Time{}
		}
		if err != nil && !full {
			state.lastFailureAt = now
			switch {
			case errors.Is(err, network.ErrWSMuxUnavailable):
				state.lastFailure = "HTTP 503 from endpoint or proxy"
			case errors.Is(err, context.DeadlineExceeded):
				state.lastFailure = "dial deadline exceeded"
			default:
				state.lastFailure = "connection or upgrade failed"
			}
		}
		switch {
		case full:
			state.recordCapacityCooldown(now)
		case err != nil && adaptive:
			// A continuation uses the original round's remaining budget.
			// Restart the cooldown when it ends, with one backoff step per round.
			if !sameRound {
				state.failureStreak = min(state.failureStreak+1, 5)
			}
			delay := min(wsMuxDataRetryDelay<<(state.failureStreak-1), 30*time.Second)
			state.retryAt = now.Add(delay - rand.N(delay/4))
		case err != nil:
			state.retryAt = now.Add(wsMuxDataRetryDelay)
		default:
			state.failureStreak = 0
			elapsed := now.Sub(started)
			if state.handshake == 0 {
				state.handshake = elapsed
			} else {
				state.handshake = (3*state.handshake + elapsed) / 4
			}
		}
	}
	// Completion proves reachability even for an older dial whose
	// handshake sample was skipped.
	if adaptive && err == nil {
		state.lastSuccessAt = now
	}
	r.routes[addr] = state
}

func (r *wsMuxDataRoutes) snapshot(endpoints []string) []metrics.WSMuxRouteStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	routes := make([]metrics.WSMuxRouteStats, 0, len(r.routes))
	for _, addr := range endpoints {
		if route := r.routes[addr]; route.attempts != 0 {
			routes = append(routes, metrics.WSMuxRouteStats{
				Endpoint: addr, LastOK: route.retryAt.IsZero(), RetryAt: route.retryAt,
				Attempts: route.attempts, Failures: route.failures, CapacityRejected: route.capacity, CapacityRetryAt: route.fullUntil,
				LastFailure: route.lastFailure, LastFailureAt: route.lastFailureAt,
			})
		}
	}
	return routes
}

func (r *wsMuxDataRoutes) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.routes)
	r.fallbackCursor.Store(0)
}

// availableFallbacks filters a caller-owned list in place under one route
// snapshot. Admission still rechecks the route when a dial obtains a slot.
func (r *wsMuxDataRoutes) availableFallbacks(endpoints []string, first string, now time.Time) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.DeleteFunc(endpoints, func(addr string) bool {
		return addr == first || !r.routes[addr].available(now)
	})
}
