package transport

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/utils/network"
)

// How big the connection pool should be, decided once.
//
// Every client transport keeps a pool of connections dialled ahead of the
// traffic that will use them, and every one of them had its own copy of the
// loop that sizes it. The copies were the same loop — the same two tickers, the
// same two factors, the same growth and shrink conditions — and they had
// drifted exactly the way copies do.
//
// Three of the seven were still character-for-character identical. The other
// four had each been edited at a different time, and the drift was not
// cosmetic:
//
//   - **`udp` never reported its pool at all**, so the panel's connection-pool
//     card was simply absent on a udp tunnel — not empty, not zero, missing —
//     while it appeared for every other transport.
//   - **`udp` never grew its pool on throughput either.** The load signal that
//     lets a pool grow when its connections are each working hard, rather than
//     only when somebody is waiting for one, was added to the others and not to
//     it. A udp tunnel under sustained load therefore sat at its configured
//     size while the same load grew every other transport's pool.
//   - `ws` had already been through the first of those two, and the comment
//     recording it is still in the history: the card "was simply missing on a
//     ws or wss tunnel". It was fixed there and not looked for anywhere else.
//
// That is the whole argument for one copy. The policy here is a judgement about
// when a tunnel needs more connections, and a judgement that exists seven times
// is seven judgements.
//
// # What a transport still decides
//
// How to dial one connection, and what a connection is. `dial` is the only
// thing passed in, and every difference between the transports lives behind it.

// poolSizer is everything the sizing loop needs from the transport that owns
// the pool.
//
// The counters are pointers because they belong to the transport and are
// written by its dialler and its handler, on other goroutines; this loop only
// reads and resets them.
type poolSizer struct {
	ctx context.Context
	log *logrus.Logger

	// size is the configured pool size — the floor the pool returns to, and
	// the figure the panel shows beside what is actually open.
	size int
	// aggressive selects the tighter factors: grow sooner, shrink later.
	aggressive bool
	// mux says open includes traffic-carrying physical sessions.
	mux bool

	// open counts connections sitting in the pool right now.
	open *int32
	// taken counts connections handed to traffic since the last load tick.
	taken *int32

	// shrink is the channel the transport listens on to retire one connection.
	shrink chan struct{}
	// dial starts one new pool connection. It is expected to return when that
	// connection ends, so the loop starts it on its own goroutine.
	dial func()
	// startReservedDial reports whether a dial reserved capacity and started.
	startReservedDial func(target int) bool
	// spawn registers workers with their generation; nil is useful to callers
	// that run the sizing policy on its own.
	spawn      func(func())
	pending    *int32
	maxSize    int
	maxPending int
	// sessionLost optionally wakes repair before the next sizing tick.
	sessionLost      <-chan struct{}
	sessionReady     <-chan struct{}
	dialSlotReleased <-chan struct{}
	dialFailed       <-chan struct{}
	// Only peers that negotiated safe retirement participate in mux shrink.
	sessions     *muxPoolSessions
	dataStats    func(idle int) *metrics.WSMuxDataStats
	adaptiveWS   bool
	hybridHealth bool
	hybridAuto   bool
	canDial      func() bool
	routeRetryAt func(time.Time) time.Time
}

func (p poolSizer) launch(target int) bool {
	if p.startReservedDial != nil {
		return p.startReservedDial(target)
	}
	if p.spawn != nil {
		p.spawn(p.dial)
	} else {
		go p.dial()
	}
	return true
}

func (p poolSizer) repair(target int) bool {
	return p.repairBatch(target, target)
}

func (p poolSizer) repairBatch(target, limit int) bool {
	if p.pending == nil || (p.canDial != nil && !p.canDial()) {
		return false
	}
	missing := min(limit, target-poolOccupancy(p.pending, p.open))
	if p.maxPending > 0 {
		missing = min(missing, p.maxPending-int(atomic.LoadInt32(p.pending)))
	}
	launched := false
	for i := 0; i < missing && p.ctx.Err() == nil; i++ {
		if !p.launch(target) {
			break
		}
		launched = true
	}
	return launched
}

// maintain reacts once a second. Growing by one every ten seconds took minutes
// to absorb a burst while the server gives queued users only three seconds.
func (p poolSizer) maintain() {
	reporter := metrics.RegisterPool(p.ctx)
	var quietSince time.Time
	var wsGrowth wssMuxPoolGrowth
	var auto network.HybridPool
	if p.adaptiveWS {
		wsGrowth.cpu.hasHeadroom(p.ctx)
	}
	initial := p.size
	if p.maxPending > 0 {
		initial = min(initial, p.maxPending)
	}
	for i := 0; i < initial; i++ { // initial pool filling
		if !p.launch(p.size) {
			break
		}
	}

	// The factors. a and b decide when the pool is too small, x and y when it
	// is too large; aggressive tightens both so a burst is met sooner and the
	// pool takes longer to give the connections back.
	a, b := 4, 5
	x, y := 3, 4.0
	if p.aggressive {
		p.log.Info("aggressive pool management enabled")
		a, b = 1, 2
		x, y = 0, 0.75
	}

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	newPoolSize := p.size // initial value
	ceiling := p.maxSize
	if ceiling <= 0 {
		ceiling = p.size * poolGrowthLimit
	}
	var load poolLoad // throughput signal, see poolload.go
	load.spare = !p.mux
	load.mbps() // establish a baseline before the first sizing decision
	lastSample := time.Now()
	repairedEarly := false
	earlyFloor := -1 // lowest live WSSMux count in the current early repair
	repairPending := false
	warming := p.sessionReady != nil
	lastRefillLive := -1 // live count when a WSSMux floor repair last scheduled dials

	var routeTimer *time.Timer
	var routeReady <-chan time.Time
	var deferredLosses int // unused staggered-loss budget while a route is cooling
	stopRouteRetry := func() {
		deferredLosses = 0
		if routeTimer != nil {
			routeTimer.Stop()
			routeReady = nil
		}
	}
	defer stopRouteRetry()
	repairOrWaitForRoute := func(target, limit int) bool {
		if p.repairBatch(target, limit) {
			stopRouteRetry()
			return true
		}
		if p.routeRetryAt == nil || p.pending == nil || poolOccupancy(p.pending, p.open) >= target {
			stopRouteRetry()
			return false
		}
		now := time.Now()
		retryAt := p.routeRetryAt(now)
		if !retryAt.After(now) {
			stopRouteRetry()
			// A route can reopen between the gate check and the retry lookup.
			return retryAt.Equal(now) && p.repairBatch(target, limit)
		}
		if routeTimer == nil {
			routeTimer = time.NewTimer(retryAt.Sub(now))
		} else {
			routeTimer.Reset(retryAt.Sub(now))
		}
		routeReady = routeTimer.C
		return false
	}
	repairPool := func(target int) bool {
		open := int(atomic.LoadInt32(p.open))
		launched := repairOrWaitForRoute(target, target)
		if p.adaptiveWS && launched && open < p.size {
			lastRefillLive = open
		}
		return launched
	}

	for {
		select {
		case <-p.ctx.Done():
			return

		case <-p.sessionReady:
			// Continue a bounded warm-up batch as TLS upgrades complete.
			open := int(atomic.LoadInt32(p.open))
			warming = warming && open < p.size
			if warming {
				p.repair(p.size)
			} else if open >= p.size {
				lastRefillLive = -1
			} else if lastRefillLive >= 0 && open > lastRefillLive {
				// Successful repairs free pending slots to refill the warm
				// floor. Failed dials and repeated ready notices do not.
				lastRefillLive = open
				if p.repair(p.size) && deferredLosses > 0 {
					stopRouteRetry()
				}
			}

		case <-p.sessionLost:
			warming = false
			// Several closes can decrement open before the first notice is
			// processed. A late notice for an already counted loss must not
			// disarm the next refill. A drop after a promotion still does.
			live := int(atomic.LoadInt32(p.open))
			if live < lastRefillLive {
				lastRefillLive = -1
			}
			// Cover only a new net loss below the warm floor. Promotions
			// and duplicate notices cannot renew this budget.
			if repairedEarly && earlyFloor > 0 {
				if live < earlyFloor {
					if atomic.LoadInt32(p.pending) > 0 {
						// Successful promotions can free slots if the batch
						// is capped by maxPending. A failure cannot.
						lastRefillLive = live
						// A closed gate must not consume this loss. Share the
						// route timer without renewing an earlier failed dial.
						deferredLosses += earlyFloor - live
						repairOrWaitForRoute(p.size, deferredLosses)
					}
					earlyFloor = live
				}
			}
			repairPending = !repairedEarly

		case <-p.dialSlotReleased:
			// A pending repair can proceed even when the dial failed.

		case <-p.dialFailed:
			// Warm-up can stall below the floor without losing a carrier.
			if warming && int(atomic.LoadInt32(p.open)) < p.size {
				repairPending = !repairedEarly
			}

		case <-routeReady:
			routeReady = nil
			if deferredLosses > 0 {
				repairOrWaitForRoute(p.size, deferredLosses)
			}
			repairPending = !repairedEarly

		case <-ticker.C:
			stopRouteRetry()
			repairedEarly = false
			earlyFloor = -1
			// Count the time between actual samples. The ticker can deliver
			// an older timestamp after a scheduler or pool-loop delay.
			now := time.Now()
			seconds := max(now.Sub(lastSample).Seconds(), 1)
			lastSample = now
			taken := int(float64(atomic.SwapInt32(p.taken, 0)) / seconds)
			openAvg := int(atomic.LoadInt32(p.open))

			// Throughput carried since the previous tick. A pool whose
			// connections are each working hard should grow even when nobody
			// is asking for new ones — see poolload.go.
			// It is the same figure for every transport because there is one
			// process per tunnel and every one of them counts its bytes into
			// the same place — through CountedConn or through AddBytes.
			mbps := load.mbps()
			active, tracked, canRetire, localIdle := 0, 0, false, false
			if p.sessions != nil {
				active, tracked, canRetire, localIdle = p.sessions.snapshot()
			}
			// Retain the established throughput-growth policy while users are
			// present: fewer physical TCP paths can shift loss-recovery queues
			// onto fresh users. Occupancy only suppresses stale byte-rate growth
			// after all streams have ended and warm capacity is already present.
			spareSession := tracked == openAvg && tracked >= max(p.size, 1) &&
				(active == 0 || (localIdle && active < tracked))

			// A mux session may be carrying a long transfer without asking for
			// another stream. Retire it only after actual traffic goes quiet.
			quiet := float64(taken+x) < float64(openAvg)*y && mbps < max(openAvg, 1)*(poolScaleMbpsPerConn/2) && (!p.mux || mbps == 0)
			if canRetire && tracked == openAvg {
				// Low-rate but long-lived streams still occupy a session. Leave
				// those alone; only lower the desired count of unused sessions.
				quiet = taken == 0 && active < openAvg && (localIdle || mbps == 0)
			}
			if !quiet {
				quietSince = time.Time{}
			} else if quietSince.IsZero() {
				quietSince = time.Now()
			}

			// The pool is allowed to outgrow its configured size, which from
			// outside is indistinguishable from a leak. Publish what it is
			// doing and why, so the panel can say "8 configured, 19 open,
			// carrying 240 Mbit/s" instead of leaving somebody to guess.
			// An empty pool after failed dials needs repair, not exponential
			// growth without demand. Otherwise a carrier outage becomes a dial storm.
			demand := taken > 0 && taken+a > openAvg*b
			throughput := load.wantsMore(mbps, openAvg, newPoolSize, p.size)
			grow := newPoolSize < ceiling && (demand || (!spareSession && throughput))

			next := newPoolSize
			preferred := p.size
			if p.adaptiveWS {
				headroom := wsGrowth.cpu.hasHeadroom(p.ctx)
				// Explicit server requests already launch carriers in the
				// control loop. Raise the repair target only for sustained
				// pressure once existing capacity is in use.
				eligible := newPoolSize < ceiling && tracked == openAvg && active == openAvg &&
					openAvg >= newPoolSize && openAvg > 0 && mbps > 0 && headroom
				var sampled, pressured bool
				if eligible {
					sampled, pressured = p.sessions.tcpPressure(p.hybridHealth && (demand || throughput))
				}
				grow = wsGrowth.sustained(eligible, sampled, pressured, throughput, demand)
				if grow {
					next = min(ceiling, max(openAvg, newPoolSize+max(newPoolSize/4, 1)))
				}
				if p.hybridAuto && p.sessions != nil {
					if target, valid := auto.Target(now, p.sessions.hybridWindow(), mbps, p.size, ceiling); valid {
						preferred = target
						// Explicit admission pressure still takes priority. Do not
						// expand on byte rate alone when the selected pool suffices.
						if !demand && !pressured {
							grow = false
							next = newPoolSize
						}
						if step := hybridGrowth(newPoolSize, target, active, tracked, openAvg, headroom); step > newPoolSize {
							next = max(next, step)
							grow = true
						}
					}
				}
			} else if grow {
				next = poolGrowthTarget(newPoolSize, ceiling, taken, b, mbps, p.mux)
			}

			switch {
			case grow:
				quietSince = time.Time{}
				p.log.Debugf("increasing pool size: %d -> %d, avg pool conn: %d, avg load conn: %d, throughput: %d Mbit/s",
					newPoolSize, next, openAvg, taken, mbps)
				if p.pending == nil {
					for i := newPoolSize; i < next; i++ {
						p.launch(next)
					}
				}
				newPoolSize = next

			case canRetire && quiet && time.Since(quietSince) >= 30*time.Second && newPoolSize > max(preferred, active):
				// The server owns stream admission and closes only idle excess
				// sessions after 60 seconds. Lower the repair target first so
				// those deliberate closures do not cause replacement handshakes.
				newPoolSize = max(preferred, active)
				quietSince = time.Now()

			case !p.mux && quiet && time.Since(quietSince) >= 30*time.Second && newPoolSize > p.size:
				quietSince = time.Now()
				p.log.Debugf("decreasing pool size: %d -> %d, avg pool conn: %d, avg load conn: %d",
					newPoolSize, newPoolSize-1, openAvg, taken)
				newPoolSize--
				select {
				case p.shrink <- struct{}{}:
				case <-p.ctx.Done():
					return
				default:
					// A full retirement queue already covers future requests.
				}
			}
			// Repairs and growth use one reconciler, so a growth decision does
			// not launch the same missing connections twice.
			launched := repairPool(newPoolSize)
			// A tick can find every dial slot occupied or every route
			// blocked. Keep the repair pending if a slot wakeup can help.
			repairPending = !launched && p.dialSlotReleased != nil &&
				int(atomic.LoadInt32(p.open)) < newPoolSize
			var data *metrics.WSMuxDataStats
			if p.dataStats != nil {
				data = p.dataStats(tracked - active)
			}
			reporter.Report(metrics.PoolStats{
				Live: openAvg, Target: newPoolSize, Configured: p.size, Mbps: mbps,
			}, data)
			continue
		}
		// Keep an early repair pending while routes or slots block it.
		// After launch, only ready progress can continue a WSSMux floor refill.
		if repairPending && !repairedEarly {
			target := p.size
			if p.adaptiveWS {
				target = newPoolSize
			}
			if p.adaptiveWS {
				earlyFloor = min(p.size, int(atomic.LoadInt32(p.open)))
			}
			repairedEarly = repairPool(target)
			repairPending = !repairedEarly
		}
	}
}

// Hold the existing target through repairs. A policy change alone can
// at most double the reservation count in a single sizing interval.
func hybridGrowth(current, target, active, tracked, open int, headroom bool) int {
	if !headroom || active == 0 || tracked != open || open < current || target <= current {
		return current
	}
	return min(target, max(1, 2*current))
}

// A burst earns a batch of capacity, bounded by the same connection ceiling
// as control-channel requests. Spare connections do not carry the measured
// traffic, so only physical mux sessions scale on bytes per second.
func poolGrowthTarget(current, ceiling, requests, factor, mbps int, mux bool) int {
	next := max(current+max(current/2, 1), (requests+factor-1)/factor)
	if mux {
		// A byte-rate sample can be noisy. Expand physical sessions by at
		// most a factor of two per sample so handshake work does not consume
		// the CPU currently carrying those bytes. Connection demand above is
		// independent and can fill the ceiling immediately.
		next = max(next, min(current*2, (mbps+poolScaleMbpsPerConn-1)/poolScaleMbpsPerConn))
	}
	return min(next, ceiling)
}
