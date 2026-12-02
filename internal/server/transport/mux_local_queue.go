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
	balanced         bool
	retrySlowOpen    bool            // only secure WebSocket mux admissions
	head, tail       *muxQueueWaiter // readiness order for WebSocket carriers
	selected         *muxQueueWaiter
	readyVersion     uint64
	readyInvalidated uint64 // removals and drain changes invalidate an in-flight ranking
	ranking          bool
	candidates       []*muxQueueWaiter // scratch owned by the active ranking pass
	lastUse          uint64
	warm             [num3WarmCarriers]*muxQueueWaiter
	warmTimer        *time.Timer
	warmWaited       bool
	interactive      *muxInteractiveQueue
	traceChoice      muxCarrierChoice
	tracePort        int
	traceCarriers    map[*muxQueueWaiter]struct{} // live workers, including workers without a free slot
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
	ownerDone   <-chan struct{}
	lastUse     uint64
	warm        bool
	interactive bool
	pressure    func() int
	pressureAt  func(time.Time) (int, bool)
	rtt         func(time.Time) time.Duration
	bulk        func() bool
	draining    func() bool
	prev, next  *muxQueueWaiter // linked only while waiting on a balanced queue
}

func (w *muxQueueWaiter) isClosed() bool {
	return muxCarrierClosed(w.done) || (w.ownerDone != nil && muxCarrierClosed(w.ownerDone))
}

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
		if next := q.selected; next != nil && next.unavailable() {
			if next.isClosed() {
				q.removeWaiter(next)
			} else {
				// Keep a draining waiter registered so undrain can wake it.
				q.clearSelection(next)
			}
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
		version, invalidated := q.readyVersion, q.readyInvalidated
		i := q.interactive
		interactive := i != nil && i.next(q.entries.Len())
		for w := q.head; w != nil; w = w.next {
			q.candidates = append(q.candidates, w)
		}
		candidates := q.candidates
		q.mu.Unlock()

		var choice muxCarrierChoice
		if i != nil {
			choice = rankInteractiveCarrier(candidates, interactive)
		}
		if choice.waiter == nil {
			choice = rankReadyCarrier(candidates)
		}
		next := choice.waiter
		clear(candidates)

		q.mu.Lock()
		q.candidates = candidates[:0]
		if q.closed || q.depth() == 0 {
			return
		}
		// Appends preserve the snapshot's readiness order. A valid choice
		// can commit against that snapshot and the new carrier joins the next
		// decision. Removals can move a waiter to the tail if it rejoins.
		if invalidated != q.readyInvalidated || (i != nil && interactive != i.next(q.entries.Len())) ||
			(next == nil && version != q.readyVersion) || (next != nil && next.unavailable()) {
			continue
		}
		if next != nil {
			if i != nil {
				i.selected = interactive
			}
			q.selected = next
			if q.tracePort != 0 {
				q.traceChoice = choice
			}
			next.ready <- struct{}{}
		}
		return
	}
}

type muxCarrierChoice struct {
	waiter   *muxQueueWaiter
	pressure int
	rtt      time.Duration
}

func (w *muxQueueWaiter) samplePressure(now time.Time) (int, bool) {
	if w.pressureAt != nil {
		return w.pressureAt(now)
	}
	if w.pressure != nil {
		return w.pressure(), true
	}
	return 0, false
}

func (q *muxLocalQueue) applyDrain(update func() bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if update() {
		q.readyVersion++
		q.readyInvalidated++
		q.notify()
	}
}

func rankReadyCarrier(candidates []*muxQueueWaiter) muxCarrierChoice {
	now := time.Now()
	return preferLowerRTT(candidates, chooseReadyCarrier(candidates, now), now)
}

// Preserve readiness order among healthy carriers. Prefer a carrier without
// recent bulk traffic when TCP pressure ties.
func chooseReadyCarrier(candidates []*muxQueueWaiter, now time.Time) muxCarrierChoice {
	var best muxCarrierChoice
	var bestBulk bool
	for _, waiter := range candidates {
		if waiter.unavailable() {
			continue
		}
		pressure, _ := waiter.samplePressure(now)
		bulk := waiter.bulk != nil && waiter.bulk()
		if pressure == 0 && !bulk {
			return muxCarrierChoice{waiter: waiter, pressure: pressure}
		}
		if best.waiter == nil || pressure < best.pressure || (pressure == best.pressure && bestBulk && !bulk) {
			best, bestBulk = muxCarrierChoice{waiter: waiter, pressure: pressure}, bulk
		}
	}
	return best
}

const (
	muxRTTMinImprovement = 25 * time.Millisecond
	muxRTTMinPercent     = 25
)

// Keep the normal ranking unless a sibling is substantially faster with no
// additional send pressure.
func preferLowerRTT(candidates []*muxQueueWaiter, preferred muxCarrierChoice, now time.Time) muxCarrierChoice {
	if preferred.waiter == nil || preferred.waiter.rtt == nil {
		return preferred
	}
	preferred.rtt = preferred.waiter.rtt(now)
	if preferred.rtt <= muxRTTMinImprovement {
		return preferred
	}
	maxRTT := preferred.rtt - max(muxRTTMinImprovement, preferred.rtt*muxRTTMinPercent/100)
	var best muxCarrierChoice
	var bestBulk bool
	for _, waiter := range candidates {
		if waiter == preferred.waiter || waiter.rtt == nil {
			continue
		}
		rtt := waiter.rtt(now)
		if rtt <= 0 || rtt > maxRTT {
			continue
		}
		if best.waiter != nil && (rtt > best.rtt || (rtt == best.rtt && best.pressure == 0 && !bestBulk)) {
			continue
		}
		// Reading a cached RTT does not touch the socket. Check lifecycle
		// here, where the candidate can actually displace the current best.
		if waiter.unavailable() {
			continue
		}
		pressure, refreshed := waiter.samplePressure(now)
		if refreshed {
			rtt = waiter.rtt(now)
		}
		if rtt <= 0 || rtt > maxRTT || pressure > preferred.pressure {
			continue
		}
		bulk := waiter.bulk != nil && waiter.bulk()
		if best.waiter == nil || rtt < best.rtt ||
			(rtt == best.rtt && (pressure < best.pressure || (pressure == best.pressure && bestBulk && !bulk))) {
			best, bestBulk = muxCarrierChoice{waiter: waiter, pressure: pressure, rtt: rtt}, bulk
		}
	}
	if best.waiter != nil {
		return best
	}
	return preferred
}

// A busy class falls back to the normal congestion-aware scheduler.
func rankInteractiveCarrier(candidates []*muxQueueWaiter, interactive bool) muxCarrierChoice {
	now := time.Now()
	for _, waiter := range candidates {
		if waiter.interactive != interactive || waiter.unavailable() {
			continue
		}
		pressure, _ := waiter.samplePressure(now)
		if pressure == 0 && (waiter.bulk == nil || !waiter.bulk()) {
			choice := muxCarrierChoice{waiter: waiter}
			if waiter.rtt != nil {
				choice.rtt = waiter.rtt(now)
			}
			return choice
		}
	}
	return muxCarrierChoice{}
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
		q.readyInvalidated++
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
		q.clearSelection(waiter)
	}
}

// clearSelection requires mu and ownership of the current selection.
func (q *muxLocalQueue) clearSelection(waiter *muxQueueWaiter) {
	q.selected = nil
	q.traceChoice = muxCarrierChoice{}
	select {
	case <-waiter.ready:
	default:
	}
}

func (q *muxLocalQueue) leave(waiter *muxQueueWaiter) {
	if waiter != nil {
		q.mu.Lock()
		q.removeWaiter(waiter)
		delete(q.traceCarriers, waiter)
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
	return q.popForAdmission(waiter, done, nil)
}

func (q *muxLocalQueue) popForAdmission(waiter *muxQueueWaiter, done <-chan struct{}, selection *muxTraceSelection) (LocalTCPConn, bool) {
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
	var choice muxCarrierChoice
	if selection != nil {
		choice = q.traceChoice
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
	if selection != nil && local.pairing != nil && local.pairing.trace != nil && waiter != nil {
		*selection = muxTraceSelection{
			at: time.Now(), rtt: choice.rtt, pressure: choice.pressure,
			carriers: q.traceCarrierCounts(waiter),
		}
	}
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
