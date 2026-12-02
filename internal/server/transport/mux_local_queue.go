package transport

import (
	"container/list"
	"context"
	"sync"
	"time"
)

// muxLocalQueue has the same capacity and FIFO order as the local channel,
// with the additional ability to remove an expired request in place.
type muxLocalQueue struct {
	mu      sync.Mutex
	entries list.List
	limit   int
	closed  bool
	ready   chan struct{}
	// TCP Forward keeps a small group of carriers active before using spares.
	waiters map[*muxQueueWaiter]struct{}
	// WebSocket mux spreads new users over healthy carriers; it must not
	// inherit TCP Forward's preference for concentrating work on a warm pair.
	balanced      bool
	retrySlowOpen bool            // only secure WebSocket mux admissions
	head, tail    *muxQueueWaiter // readiness order for WebSocket carriers
	selected      *muxQueueWaiter
	readyVersion  uint64
	ranking       bool
	candidates    []*muxQueueWaiter // scratch owned by the active ranking pass
	lastUse       uint64
	warm          [num3WarmCarriers]*muxQueueWaiter
	warmTimer     *time.Timer
	warmWaited    bool
	interactive   *muxInteractiveQueue
}

type muxInteractiveQueue struct {
	port     int
	entries  list.List
	selected bool
	run      int
}

type muxQueueWaiter struct {
	ready       chan struct{}
	slots       chan struct{}
	done        <-chan struct{}
	lastUse     uint64
	warm        bool
	interactive bool
	pressure    func() int
	rtt         func(time.Time) time.Duration
	bulk        func() bool
	draining    func() bool
	prev, next  *muxQueueWaiter // linked only while waiting on a balanced queue
}

func (w *muxQueueWaiter) isClosed() bool { return muxCarrierClosed(w.done) }

func (w *muxQueueWaiter) unavailable() bool {
	return w.isClosed() || (w.draining != nil && w.draining())
}

func muxCarrierClosed(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

const (
	num3WarmCarriers = 2
	num3SpareLoad    = 16
	num3SpareReuse   = 2
	num3WarmWait     = 2 * time.Millisecond
)

func newMuxLocalQueue(limit int) *muxLocalQueue {
	return &muxLocalQueue{limit: limit, ready: make(chan struct{}, 1)}
}

func newBalancedMuxLocalQueue(limit int) *muxLocalQueue {
	q := newMuxLocalQueue(limit)
	q.waiters = make(map[*muxQueueWaiter]struct{})
	q.balanced = true
	return q
}

// depth requires the queue lock.
func (q *muxLocalQueue) depth() int {
	if q.interactive != nil {
		return q.entries.Len() + q.interactive.entries.Len()
	}
	return q.entries.Len()
}

func (i *muxInteractiveQueue) next(bulk int) bool {
	// After three interactive admissions give a waiting bulk user a turn.
	return i.entries.Len() > 0 && (bulk == 0 || i.run < 3)
}

func (q *muxLocalQueue) hasPending() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.depth() != 0
}

func (q *muxLocalQueue) push(local LocalTCPConn, queued func()) bool {
	return q.pushLocal(local, queued, false)
}

func (q *muxLocalQueue) pushLocal(local LocalTCPConn, queued func(), requireWaiter bool) bool {
	p := local.pairing
	if p != nil {
		p.mu.Lock()
		defer p.mu.Unlock()
	}
	q.mu.Lock()
	entries := &q.entries
	if q.closed || q.entries.Len() >= q.limit {
		q.mu.Unlock()
		return false
	}
	if i := q.interactive; i != nil {
		if local.conn != nil && localForwardPort(local.conn) == i.port {
			entries = &i.entries
		}
		if q.depth() >= q.limit || (entries == &q.entries && q.limit > 1 && q.entries.Len() >= q.limit-1) {
			q.mu.Unlock()
			return false
		}
	}
	if requireWaiter {
		// A WSSMux opener is off this list until OpenStream returns.
		waiter := q.head
		for waiter != nil && waiter.unavailable() {
			waiter = waiter.next
		}
		if waiter == nil {
			q.mu.Unlock()
			return false
		}
	}
	entry := entries.PushBack(local)
	q.notify()
	q.mu.Unlock()

	if queued != nil {
		queued()
	}
	if p != nil {
		p.remove = func() {
			q.mu.Lock()
			entries.Remove(entry)
			if q.waiters != nil && q.depth() == 0 {
				q.clearWarmWait()
			}
			q.mu.Unlock()
		}
		p.arm(local.timeCreated)
	}
	return true
}

// notify wakes one worker. A pop passes the wake to another worker when
// requests remain, instead of waking every session for a single connection.
func (q *muxLocalQueue) notify() {
	if q.waiters != nil {
		// Socket observation on a closed carrier can report zero pressure.
		// Do not interpret that as a healthy path while its worker is still
		// waking up to leave the queue.
		if q.selected != nil && q.selected.isClosed() {
			q.removeWaiter(q.selected)
		}
		if q.selected != nil || q.closed || q.depth() == 0 {
			return
		}
		if q.balanced {
			q.notifyBalanced()
			return
		}
		var bestLoad int
		var next *muxQueueWaiter
		for waiter := range q.waiters {
			if waiter.isClosed() {
				continue
			}
			q.warmCarrier(waiter)
			// The reserved slot is present on every eligible worker.
			// Give the warm pair the first few streams, then use the
			// rest of the pool as concurrent load builds.
			load := len(waiter.slots) - 1
			pressure := 0
			if waiter.pressure != nil {
				pressure = waiter.pressure()
			}
			load += pressure
			if !waiter.warm {
				load += num3SpareLoad
				if waiter.lastUse != 0 {
					// Reuse spares that already carried work before
					// spreading a burst onto more fresh TCP sockets.
					load -= num3SpareReuse
				}
			}
			// TCP Forward retains warm-carrier occupancy/recency ordering;
			// WebSocket readiness/congestion ordering returned above.
			if next == nil || load < bestLoad || (load == bestLoad && waiter.lastUse < next.lastUse) {
				next, bestLoad = waiter, load
			}
		}
		if next != nil && (next.warm || !q.waitForWarm(bestLoad)) {
			q.selected = next
			next.ready <- struct{}{}
		}
		return
	}
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

// notifyBalanced enters and returns with mu held. One caller owns the
// snapshot and ranks it while other callers can enqueue and change readiness.
func (q *muxLocalQueue) notifyBalanced() {
	if q.ranking {
		return
	}
	q.ranking = true
	defer func() { q.ranking = false }()
	for !q.closed && q.depth() != 0 && q.head != nil {
		version := q.readyVersion
		i := q.interactive
		interactive := i != nil && i.next(q.entries.Len())
		for w := q.head; w != nil; w = w.next {
			q.candidates = append(q.candidates, w)
		}
		candidates := q.candidates
		q.mu.Unlock()

		var next *muxQueueWaiter
		if i != nil {
			next = chooseInteractiveCarrier(candidates, interactive)
		}
		if next == nil {
			next = chooseReadyCarrier(candidates)
		}
		clear(candidates)

		q.mu.Lock()
		q.candidates = candidates[:0]
		if q.closed || q.depth() == 0 {
			return
		}
		if version != q.readyVersion || (i != nil && interactive != i.next(q.entries.Len())) ||
			(next != nil && next.unavailable()) {
			continue
		}
		if next != nil {
			if i != nil {
				i.selected = interactive
			}
			q.selected = next
			next.ready <- struct{}{}
		}
		return
	}
}

// Preserve the shared channel's readiness order among healthy carriers. Quiet
// long-lived streams are not evidence that a TCP socket is busy; ranking their
// count changed healthy scheduling and regressed fresh-user latency in controls.
// Prefer a carrier without recent bulk traffic when the kernel pressure ties.
// The first idle carrier with zero pressure is optimal. If all carriers are
// busy, use the best one immediately.
func chooseReadyCarrier(candidates []*muxQueueWaiter) *muxQueueWaiter {
	var next *muxQueueWaiter
	var bestPressure int
	var bestBulk bool
	for _, waiter := range candidates {
		if waiter.unavailable() {
			continue
		}
		pressure := 0
		if waiter.pressure != nil {
			pressure = waiter.pressure()
		}
		bulk := waiter.bulk != nil && waiter.bulk()
		if pressure == 0 && !bulk {
			return preferLowerRTT(candidates, waiter, pressure)
		}
		if next == nil || pressure < bestPressure || (pressure == bestPressure && bestBulk && !bulk) {
			next, bestPressure, bestBulk = waiter, pressure, bulk
		}
	}
	if next == nil {
		return nil
	}
	return preferLowerRTT(candidates, next, bestPressure)
}

const (
	muxRTTMinImprovement = 25 * time.Millisecond
	muxRTTMinPercent     = 25
)

// Keep the normal ranking unless the preferred carrier is substantially slower
// than another ready carrier with no additional send pressure.
func preferLowerRTT(candidates []*muxQueueWaiter, preferred *muxQueueWaiter, pressure int) *muxQueueWaiter {
	if preferred.rtt == nil {
		return preferred
	}
	now := time.Now()
	slowRTT := preferred.rtt(now)
	if slowRTT <= muxRTTMinImprovement {
		return preferred
	}
	maxRTT := slowRTT - max(muxRTTMinImprovement, slowRTT*muxRTTMinPercent/100)
	var best *muxQueueWaiter
	var bestRTT time.Duration
	var bestPressure int
	var bestBulk bool
	for _, waiter := range candidates {
		if waiter == preferred || waiter.rtt == nil || waiter.unavailable() {
			continue
		}
		// Read the cached RTT first. Normal admissions already sample ready
		// carriers and an unknown or slower RTT cannot justify a syscall here.
		rtt := waiter.rtt(now)
		if rtt <= 0 || rtt > maxRTT {
			continue
		}
		// Still compare every cached RTT, but a worse RTT or a tie with
		// an already ideal sibling cannot win. Leave its socket alone.
		if best != nil && (rtt > bestRTT || (rtt == bestRTT && bestPressure == 0 && !bestBulk)) {
			continue
		}
		nextPressure := 0
		if waiter.pressure != nil {
			nextPressure = waiter.pressure()
			rtt = waiter.rtt(now) // the pressure read may have refreshed RTT
		}
		if rtt <= 0 || rtt > maxRTT || nextPressure > pressure {
			continue
		}
		bulk := waiter.bulk != nil && waiter.bulk()
		if best == nil || rtt < bestRTT ||
			(rtt == bestRTT && (nextPressure < bestPressure || (nextPressure == bestPressure && bestBulk && !bulk))) {
			best, bestRTT, bestPressure, bestBulk = waiter, rtt, nextPressure, bulk
		}
	}
	if best != nil {
		return best
	}
	return preferred
}

// chooseInteractiveCarrier is used only for a configured interactive port.
// A busy class falls back to the normal congestion-aware scheduler.
func chooseInteractiveCarrier(candidates []*muxQueueWaiter, interactive bool) *muxQueueWaiter {
	for _, waiter := range candidates {
		if waiter.interactive != interactive || waiter.unavailable() {
			continue
		}
		if (waiter.pressure == nil || waiter.pressure() == 0) &&
			(waiter.bulk == nil || !waiter.bulk()) {
			return waiter
		}
	}
	return nil
}

func (q *muxLocalQueue) warmCarrier(waiter *muxQueueWaiter) {
	if waiter.warm {
		return
	}
	for i, warm := range q.warm {
		if warm == nil {
			q.warm[i] = waiter
			waiter.warm = true
			return
		}
	}
}

// Opening a stream briefly takes its carrier out of the waiting set. Let
// a warm carrier with room return before using a spare. A busy queue gets
// at most one grace period, even if the opener is stuck.
func (q *muxLocalQueue) waitForWarm(spareLoad int) bool {
	if q.warmWaited && q.warmTimer == nil {
		return false
	}
	for _, warm := range q.warm {
		if warm == nil || warm.isClosed() || len(warm.slots) >= min(cap(warm.slots), spareLoad) {
			continue
		}
		if warm.pressure != nil && len(warm.slots)+warm.pressure() >= spareLoad {
			continue
		}
		if _, waiting := q.waiters[warm]; waiting {
			continue
		}
		if q.warmTimer == nil {
			q.warmWaited = true
			var timer *time.Timer
			timer = time.AfterFunc(num3WarmWait, func() {
				q.mu.Lock()
				defer q.mu.Unlock()
				if q.warmTimer == timer {
					q.warmTimer = nil
					q.notify()
				}
			})
			q.warmTimer = timer
		}
		return true
	}
	return false
}

func (q *muxLocalQueue) clearWarmWait() {
	if q.warmTimer != nil {
		q.warmTimer.Stop()
		q.warmTimer = nil
	}
	q.warmWaited = false
}

func (q *muxLocalQueue) wait(waiter *muxQueueWaiter) <-chan struct{} {
	if waiter == nil {
		return q.ready
	}
	q.mu.Lock()
	if waiter.isClosed() {
		q.removeWaiter(waiter)
		q.notify()
		q.mu.Unlock()
		return waiter.ready
	}
	if !q.balanced {
		q.warmCarrier(waiter)
	}
	if _, exists := q.waiters[waiter]; !exists {
		q.waiters[waiter] = struct{}{}
		if q.balanced {
			q.readyVersion++
			waiter.prev = q.tail
			if q.tail != nil {
				q.tail.next = waiter
			} else {
				q.head = waiter
			}
			q.tail = waiter
		}
	}
	q.notify()
	q.mu.Unlock()
	return waiter.ready
}

func (q *muxLocalQueue) removeWaiter(waiter *muxQueueWaiter) {
	if _, exists := q.waiters[waiter]; exists && q.balanced {
		q.readyVersion++
		if waiter.prev != nil {
			waiter.prev.next = waiter.next
		} else {
			q.head = waiter.next
		}
		if waiter.next != nil {
			waiter.next.prev = waiter.prev
		} else {
			q.tail = waiter.prev
		}
		waiter.prev, waiter.next = nil, nil
	}
	delete(q.waiters, waiter)
	if q.selected == waiter {
		q.selected = nil
		select {
		case <-waiter.ready:
		default:
		}
	}
}

func (q *muxLocalQueue) leave(waiter *muxQueueWaiter) {
	if waiter != nil {
		q.mu.Lock()
		q.removeWaiter(waiter)
		if waiter.warm {
			for i, warm := range q.warm {
				if warm == waiter {
					q.warm[i] = nil
					break
				}
			}
			waiter.warm = false
		}
		q.notify()
		q.mu.Unlock()
	}
}

// Pause a wait for an idle check while retaining the carrier's warm slot.
func (q *muxLocalQueue) unwait(waiter *muxQueueWaiter) {
	if waiter != nil {
		q.mu.Lock()
		q.removeWaiter(waiter)
		q.notify()
		q.mu.Unlock()
	}
}

func (q *muxLocalQueue) pop() (LocalTCPConn, bool) {
	return q.popFor(nil)
}

func (q *muxLocalQueue) popFor(waiter *muxQueueWaiter) (LocalTCPConn, bool) {
	return q.popForSession(waiter, nil)
}

func (q *muxLocalQueue) popForSession(waiter *muxQueueWaiter, done <-chan struct{}) (LocalTCPConn, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if waiter != nil && q.balanced && q.selected != waiter {
		return LocalTCPConn{}, false
	}
	entries := &q.entries
	if i := q.interactive; i != nil {
		// Keep the class that was used to choose the carrier across wakeup.
		interactive := i.next(q.entries.Len())
		if waiter != nil && q.selected == waiter {
			interactive = i.selected
		}
		if interactive {
			entries = &i.entries
		}
	}
	if waiter != nil {
		q.removeWaiter(waiter)
	}
	// Retain the shared-channel guard as well as balanced waiter ownership.
	// Closure after notification must leave the user's FIFO position intact.
	if muxCarrierClosed(done) || (waiter != nil && (q.closed || waiter.unavailable())) {
		q.notify()
		return LocalTCPConn{}, false
	}
	entry := entries.Front()
	if entry == nil {
		// The selected request may have expired while its carrier woke up.
		if q.interactive != nil {
			q.notify()
		}
		return LocalTCPConn{}, false
	}
	local := entries.Remove(entry).(LocalTCPConn)
	if i := q.interactive; i != nil {
		if entries == &i.entries {
			i.run = min(3, i.run+1)
		} else {
			i.run = 0
		}
	}
	if waiter != nil {
		q.lastUse++
		waiter.lastUse = q.lastUse
	}
	if q.depth() != 0 {
		q.notify()
	} else if q.waiters != nil {
		q.clearWarmWait()
	}
	return local, true
}

func (q *muxLocalQueue) drain(ctx context.Context, limits *limiter) {
	<-ctx.Done()
	q.mu.Lock()
	q.closed = true
	q.clearWarmWait()
	q.mu.Unlock()
	for {
		local, ok := q.pop()
		if !ok {
			return
		}
		if local.pairing.claim() {
			if local.conn != nil {
				local.conn.Close()
			}
			limits.release()
		}
	}
}
