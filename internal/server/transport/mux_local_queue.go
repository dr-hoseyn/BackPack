package transport

import (
	"container/list"
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
	"github.com/xtaci/smux"
)

// muxLocalQueue has the same capacity and FIFO order as the local channel,
// with the additional ability to remove an expired request in place.
type muxLocalQueue struct {
	mu               sync.Mutex
	entries          list.List
	limit            int
	capacityRejected uint64
	closed           bool
	ready            chan struct{}
	// TCP Forward keeps a small group of carriers active before using spares.
	waiters map[*muxQueueWaiter]struct{}
	// WebSocket mux spreads new users over healthy carriers; it must not
	// inherit TCP Forward's preference for concentrating work on a warm pair.
	balanced         bool
	multipath        bool
	latencyPort      int
	rankRTT          bool
	retrySlowOpen    bool              // only secure WebSocket mux admissions
	readyWaiters     []*muxQueueWaiter // readiness order for WebSocket carriers
	selected         *muxQueueWaiter
	readyVersion     uint64
	readyInvalidated uint64 // queue version of the most recent removal or drain update
	lastDrainVersion uint64
	ranking          bool
	candidates       []*muxQueueWaiter // scratch owned by the active ranking pass
	nextRank         chan struct{}     // WSSMux wake for the generation ranking worker
	lastUse          uint64
	warm             [num3WarmCarriers]*muxQueueWaiter
	warmTimer        *time.Timer
	warmWaited       bool
	interactive      *muxInteractiveQueue
	traceChoice      muxCarrierChoice
	tracePort        int
	traceStages      bool
	traceCarriers    map[*muxQueueWaiter]struct{} // live workers, including workers without a free slot
}

type muxInteractiveQueue struct {
	port           int
	entries        list.List
	selected       bool
	run            int
	reserved       *muxQueueWaiter
	shared         bool // the reserve was borrowed or assigned to a busy carrier
	reserveVersion uint64
	carriers       map[*muxQueueWaiter]struct{} // includes carriers that are opening or full
}

type muxQueueWaiter struct {
	ready          chan struct{}
	slots          chan struct{}
	done           <-chan struct{}
	ownerDone      <-chan struct{}
	lastUse        uint64
	readySince     uint64 // queue version when added to readyWaiters, or zero when absent
	warm           bool
	interactive    atomic.Bool
	admission      *mptcpmux.Admission
	pressure       func() int
	receiveSession *smux.Session // set for WSSMux v1
	rtt            func(time.Time) time.Duration
	bulk           func() bool
	bulkStreams    atomic.Int32
	lastResume     atomic.Int64
	draining       func() bool
}

func (w *muxQueueWaiter) isClosed() bool {
	return muxCarrierClosed(w.done) || (w.ownerDone != nil && muxCarrierClosed(w.ownerDone))
}

func (w *muxQueueWaiter) unavailable() bool {
	return w.isClosed() || (w.draining != nil && w.draining())
}

func (w *muxQueueWaiter) receiveBlocked() bool {
	return w.receiveSession != nil && w.receiveSession.ReceiveBackpressured()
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

// hasOrdinaryCarrier requires the queue lock. A full or opening carrier still
// counts so ordinary traffic cannot take the reserve while that carrier is busy.
func (i *muxInteractiveQueue) hasOrdinaryCarrier() bool {
	for waiter := range i.carriers {
		if waiter != i.reserved && !waiter.unavailable() {
			return true
		}
	}
	return false
}

// setReserved runs with the queue lock held. Ranking can read the carrier's
// class outside that lock, then check reserveVersion before committing.
func (i *muxInteractiveQueue) setReserved(waiter *muxQueueWaiter) {
	if i.reserved == waiter {
		return
	}
	if i.reserved != nil {
		i.reserved.interactive.Store(false)
	}
	if waiter != nil {
		waiter.interactive.Store(true)
	}
	i.reserved = waiter
	i.shared = false
	i.reserveVersion++
}

func (q *muxLocalQueue) reserveInteractiveCarrier(i *muxInteractiveQueue) {
	reserve := i.reserved
	keep := reserve != nil && !reserve.unavailable()
	if keep {
		if reserve.readySince != 0 && len(reserve.slots) == 1 {
			i.shared = false
		}
		if !i.shared || (q.selected == reserve && i.selected) {
			return
		}
	}
	// Prefer a carrier with only its speculative slot. A busy fallback
	// protects interactive admission until an idle carrier can take over.
	var busy *muxQueueWaiter
	for _, waiter := range q.readyWaiters {
		// An assigned ordinary carrier is about to leave the ready set.
		if waiter == reserve || waiter.unavailable() || (waiter == q.selected && !i.selected) {
			continue
		}
		if len(waiter.slots) == 1 {
			i.setReserved(waiter)
			return
		}
		if busy == nil {
			busy = waiter
		}
	}
	if !keep {
		i.setReserved(busy)
		i.shared = busy != nil
	}
}

func (q *muxLocalQueue) hasPending() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.depth() != 0
}

// latestQueuedAdmission keeps a replacement request live for the newest
// waiting user. Entries can be requeued out of admission order.
func (q *muxLocalQueue) latestQueuedAdmission() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	queues := []*list.List{&q.entries}
	if q.interactive != nil {
		queues = append(queues, &q.interactive.entries)
	}
	var latest int64
	for _, entries := range queues {
		for entry := entries.Front(); entry != nil; entry = entry.Next() {
			latest = max(latest, entry.Value.(LocalTCPConn).timeCreated)
		}
	}
	return latest
}

func (q *muxLocalQueue) push(local LocalTCPConn, queued func()) bool {
	return q.pushLocal(local, queued, false)
}

func (q *muxLocalQueue) pushLocal(local LocalTCPConn, queued func(), requireWaiter bool) bool {
	p := local.pairing
	if p != nil {
		p.mu.Lock()
	}
	q.mu.Lock()
	entries := &q.entries
	if i := q.interactive; i != nil && local.conn != nil && localForwardPort(local.conn) == i.port {
		entries = &i.entries
	}
	// Either class can fill the queue up to the other class's reserved slot.
	// The dequeue burst limit only protects requests that can enter the queue.
	full := q.depth() >= q.limit || (q.interactive != nil && q.limit > 1 && entries.Len() >= q.limit-1)
	if q.closed || full ||
		(requireWaiter && !q.hasRetryCarrier(entries == &q.entries)) {
		if !q.closed && full {
			q.capacityRejected++
		}
		q.mu.Unlock()
		if p != nil {
			p.mu.Unlock()
		}
		return false
	}
	entry := entries.PushBack(local)
	if queued != nil {
		// Record the request before expiry can release its accounting.
		// A worker that already woke waits on the pairing lock.
		q.mu.Unlock()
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
		p.mu.Unlock()
	}
	if queued != nil {
		q.mu.Lock()
	}
	// Ranking can release the queue lock to sample TCP pressure. Publish
	// the timer and release pairing ownership before starting a rank pass.
	q.notify()
	q.mu.Unlock()
	return true
}

// A WSSMux opener stays off the ready list until it finishes opening. For
// ordinary traffic, the interactive reserve counts only if it can be borrowed.
// The caller holds the queue lock.
func (q *muxLocalQueue) hasRetryCarrier(ordinary bool) bool {
	var reserved *muxQueueWaiter
	if i := q.interactive; ordinary && i != nil {
		q.reserveInteractiveCarrier(i)
		if i.hasOrdinaryCarrier() {
			reserved = i.reserved
		}
	}
	return slices.ContainsFunc(q.readyWaiters, func(w *muxQueueWaiter) bool {
		return w != reserved && !w.unavailable()
	})
}

// notify wakes one worker. A pop passes the wake to another worker when
// requests remain, instead of waking every session for a single connection.
func (q *muxLocalQueue) notify() {
	if q.waiters != nil {
		if i := q.interactive; i != nil && !q.closed {
			q.reserveInteractiveCarrier(i)
		}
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
			if q.nextRank == nil {
				q.notifyBalanced()
			} else if len(q.readyWaiters) != 0 {
				select {
				case q.nextRank <- struct{}{}:
				default:
				}
			}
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
	for !q.closed && q.depth() != 0 && len(q.readyWaiters) != 0 {
		version := q.readyVersion
		i := q.interactive
		var reserveVersion uint64
		if i != nil {
			reserveVersion = i.reserveVersion
		}
		preferInteractive := i != nil && i.next(q.entries.Len())
		ordinaryAvailable := i != nil && i.hasOrdinaryCarrier()
		interactivePending := i != nil && i.entries.Len() != 0
		// Copy the contiguous ready set in one operation under the lock.
		q.candidates = append(q.candidates[:0], q.readyWaiters...)
		candidates := q.candidates
		latency := false
		if q.multipath && q.latencyPort > 0 {
			if head := q.entries.Front(); head != nil {
				conn := head.Value.(LocalTCPConn).conn
				latency = conn != nil && localForwardPort(conn) == q.latencyPort
			}
		}
		q.mu.Unlock()

		var choice muxCarrierChoice
		interactive := preferInteractive
		if q.multipath {
			choice = chooseMultipath(candidates, latency, time.Now())
		}
		if !interactive && ordinaryAvailable {
			choice = chooseReadyCarrier(candidates, &interactive)
			// A full ordinary pool must not hold up the interactive queue,
			// even when ordinary traffic is next in the burst schedule.
			interactive = choice.waiter == nil && interactivePending
		}
		if interactive {
			choice = chooseReadyCarrier(candidates, &interactive)
			// A recently active bulk stream can outlive the frame-level
			// hint. Let a quieter ordinary carrier serve this user.
			if choice.waiter != nil && choice.waiter.bulkStreams.Load() > 0 {
				choice = muxCarrierChoice{}
			}
		}
		usingReserve := interactive && choice.waiter != nil
		if choice.waiter == nil && (interactive || !ordinaryAvailable) {
			choice = chooseReadyCarrier(candidates, nil)
		}
		if q.rankRTT && !usingReserve {
			choice = preferLowerRTT(candidates, choice, time.Now(), interactive)
		}
		next := choice.waiter
		clear(candidates)

		q.mu.Lock()
		q.candidates = candidates[:0]
		if q.closed || q.depth() == 0 {
			return
		}
		if i != nil {
			// A wire can close during sampling before its worker notifies
			// the queue. Transfer the reserve before assigning ordinary work.
			q.reserveInteractiveCarrier(i)
			if reserveVersion != i.reserveVersion || ordinaryAvailable != i.hasOrdinaryCarrier() ||
				preferInteractive != i.next(q.entries.Len()) || interactivePending != (i.entries.Len() != 0) {
				continue
			}
		}
		// Other waiters can arrive or depart without changing the order of
		// the candidates still present. A winner that rejoined is at the
		// tail and must compete again using its new readiness position.
		if (q.readyInvalidated > version && (next == nil || q.lastDrainVersion > version ||
			next.readySince == 0 || next.readySince > version)) ||
			(next == nil && version != q.readyVersion) || (next != nil && next.unavailable()) {
			continue
		}
		if next != nil {
			if i != nil {
				i.selected = interactive
			}
			q.selected = next
			if q.traceStages {
				q.traceChoice = choice
			}
			next.ready <- struct{}{}
		}
		return
	}
}

// This pass runs outside the queue lock. The ordinary queue's first
// healthy fast path would skip every other MPTCP candidate.
func chooseMultipath(candidates []*muxQueueWaiter, latency bool, now time.Time) muxCarrierChoice {
	var best muxCarrierChoice
	for _, w := range candidates {
		if w.unavailable() || w.admission == nil {
			continue
		}
		cost := w.admission.Cost(now, latency, max(0, len(w.slots)-1), int(w.bulkStreams.Load()))
		if w.pressure != nil && w.pressure() > 0 {
			cost += 1000000
		}
		if best.waiter == nil || cost < best.pressure {
			best = muxCarrierChoice{waiter: w, pressure: cost}
		}
	}
	return best
}

type muxCarrierChoice struct {
	waiter         *muxQueueWaiter
	pressure       int
	receiveBlocked bool
	rtt            time.Duration
}

func (q *muxLocalQueue) applyDrain(update func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	// A policy update may mention only disconnected peers or carriers that
	// are still serving a request. Only an eligibility change in the ready
	// set invalidates samples taken during this update.
	unavailable := make([]bool, len(q.readyWaiters))
	for i, waiter := range q.readyWaiters {
		unavailable[i] = waiter.unavailable()
	}
	update()
	for i, waiter := range q.readyWaiters {
		if unavailable[i] != waiter.unavailable() {
			q.readyVersion++
			q.readyInvalidated = q.readyVersion
			q.lastDrainVersion = q.readyVersion
			break
		}
	}
	q.notify()
}

// rankReadyCarriers samples WSSMux carriers without delaying the workers
// that assign, requeue, or release a connection.
func (q *muxLocalQueue) rankReadyCarriers(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-q.nextRank:
			q.mu.Lock()
			if ctx.Err() == nil && q.selected == nil {
				q.notifyBalanced()
			}
			q.mu.Unlock()
		}
	}
}

// Preserve the shared channel's readiness order among healthy carriers. Quiet
// long-lived streams are not evidence that a TCP socket is busy; ranking their
// count changed healthy scheduling and regressed fresh-user latency in controls.
// TCP send pressure only observes one direction. Allow a quiet carrier with a
// small send queue to beat a carrier carrying bulk in either direction.
// A WSSMux v1 receiver blocked on its shared buffer cannot read frames for
// any stream. Prefer a carrier that is still receiving, with the usual
// ranking as a fallback when all eligible carriers are blocked.
// An interactive request prefers the reserve while it is quiet. For ordinary
// traffic, rank ordinary carriers even under pressure to keep the reserve free.
func chooseReadyCarrier(candidates []*muxQueueWaiter, preferred *bool) muxCarrierChoice {
	const recentBulkPenalty = 3
	var best muxCarrierChoice
	var resumed *muxQueueWaiter
	var bestScore, bestRecent int
	var bestBulkStreams int32
	for i := 0; i < len(candidates); i++ {
		waiter := candidates[i]
		if waiter.unavailable() || (preferred != nil && waiter.interactive.Load() != *preferred) {
			continue
		}
		receiveBlocked := waiter.receiveBlocked()
		if receiveBlocked && ((best.waiter != nil && !best.receiveBlocked) || (preferred != nil && *preferred)) {
			continue
		}
		pressure := 0
		if waiter.pressure != nil {
			pressure = waiter.pressure()
		}
		if preferred != nil && *preferred && pressure != 0 {
			continue
		}
		recent := 0
		if waiter.bulk != nil && waiter.bulk() {
			if preferred != nil && *preferred {
				continue
			}
			recent = 1
		}
		bulkStreams := waiter.bulkStreams.Load()
		if !receiveBlocked && pressure == 0 && recent == 0 && bulkStreams == 0 {
			// A resumed exchange can be too small to register as bulk.
			// Spread new users onto quiet siblings when available. Keep
			// the first healthy choice ahead of every pressured fallback.
			if last := waiter.lastResume.Load(); last != 0 && time.Since(wssMuxActivityStart)-time.Duration(last) < wssMuxResumeWindow {
				if resumed == nil {
					resumed = waiter
					// Bound extra pressure probes during synchronized wakeups.
					candidates = candidates[:min(i+5, len(candidates))]
				}
				continue
			}
			return muxCarrierChoice{waiter: waiter}
		}
		score := pressure
		if recent != 0 || bulkStreams > 0 {
			score += recentBulkPenalty
		}
		betterBulk := recent < bestRecent || (recent == bestRecent && bulkStreams < bestBulkStreams)
		if best.waiter != nil && score == bestScore && pressure == best.pressure &&
			recent == bestRecent && bulkStreams == bestBulkStreams && bulkStreams > 0 &&
			waiter.bulk != nil && best.waiter.bulk != nil {
			// The outbound TCP queue cannot see replies stuck behind a
			// download. Only break ties between equally busy WSSMux
			// carriers. Both workers hold one reserved opener slot.
			betterBulk = len(waiter.slots) < len(best.waiter.slots)
		}
		if best.waiter == nil || (best.receiveBlocked && !receiveBlocked) || score < bestScore ||
			(score == bestScore && (pressure < best.pressure || (pressure == best.pressure && betterBulk))) {
			best = muxCarrierChoice{waiter: waiter, pressure: pressure, receiveBlocked: receiveBlocked}
			bestScore, bestRecent, bestBulkStreams = score, recent, bulkStreams
		}
	}
	if resumed != nil {
		return muxCarrierChoice{waiter: resumed}
	}
	return best
}

const (
	muxRTTMinImprovement = 25 * time.Millisecond
	muxRTTMinPercent     = 25
)

// Keep the normal carrier class and TCP pressure limit even if a sibling
// is substantially faster. Preserve a quiet carrier for an interactive
// request. Other traffic can share a faster socket with a single bulk relay.
func preferLowerRTT(candidates []*muxQueueWaiter, preferred muxCarrierChoice, now time.Time, interactive bool) muxCarrierChoice {
	if preferred.waiter == nil || preferred.waiter.rtt == nil {
		return preferred
	}
	preferred.rtt = preferred.waiter.rtt(now)
	if preferred.rtt <= muxRTTMinImprovement {
		return preferred
	}
	maxRTT := preferred.rtt - max(muxRTTMinImprovement, preferred.rtt*muxRTTMinPercent/100)
	preferredBulkStreams := preferred.waiter.bulkStreams.Load()
	bulkLimit := max(1, preferredBulkStreams)
	keepQuiet := interactive && preferredBulkStreams == 0 &&
		(preferred.waiter.bulk == nil || !preferred.waiter.bulk())
	var best muxCarrierChoice
	var bestBulkStreams int32
	var bestRecentBulk bool
	for _, waiter := range candidates {
		if waiter == preferred.waiter || waiter.rtt == nil || waiter.interactive.Load() != preferred.waiter.interactive.Load() {
			continue
		}
		rtt := waiter.rtt(now)
		if rtt <= 0 || rtt > maxRTT {
			continue
		}
		if best.waiter != nil && (rtt > best.rtt || (rtt == best.rtt && best.pressure == 0 && !bestRecentBulk && bestBulkStreams == 0)) {
			continue
		}
		// Reading a cached RTT does not touch the socket. Check lifecycle
		// here, where the candidate can actually displace the current best.
		if waiter.unavailable() || waiter.receiveBlocked() != preferred.receiveBlocked {
			continue
		}
		pressure := 0
		if waiter.pressure != nil {
			pressure = waiter.pressure()
			rtt = waiter.rtt(now)
		}
		if rtt <= 0 || rtt > maxRTT || pressure > preferred.pressure {
			continue
		}
		bulkStreams := waiter.bulkStreams.Load()
		recentBulk := waiter.bulk != nil && waiter.bulk()
		if bulkStreams > bulkLimit || (keepQuiet && (bulkStreams > 0 || recentBulk)) {
			continue
		}
		if best.waiter == nil || rtt < best.rtt || (rtt == best.rtt &&
			(pressure < best.pressure || (pressure == best.pressure &&
				((bestRecentBulk && !recentBulk) || (bestRecentBulk == recentBulk && bulkStreams < bestBulkStreams))))) {
			best = muxCarrierChoice{waiter: waiter, pressure: pressure, receiveBlocked: preferred.receiveBlocked, rtt: rtt}
			bestRecentBulk, bestBulkStreams = recentBulk, bulkStreams
		}
	}
	if best.waiter != nil {
		return best
	}
	return preferred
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
	if i := q.interactive; i != nil {
		if i.carriers == nil {
			i.carriers = make(map[*muxQueueWaiter]struct{})
		}
		i.carriers[waiter] = struct{}{}
	}
	if _, exists := q.waiters[waiter]; !exists {
		q.waiters[waiter] = struct{}{}
		if q.balanced {
			q.readyVersion++
			waiter.readySince = q.readyVersion
			q.readyWaiters = append(q.readyWaiters, waiter)
		}
	}
	q.notify()
	q.mu.Unlock()
	return waiter.ready
}

func (q *muxLocalQueue) removeWaiter(waiter *muxQueueWaiter) {
	if _, exists := q.waiters[waiter]; exists && q.balanced {
		q.readyVersion++
		q.readyInvalidated = q.readyVersion
		waiter.readySince = 0
		index := slices.Index(q.readyWaiters, waiter)
		q.readyWaiters = slices.Delete(q.readyWaiters, index, index+1)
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
		if i := q.interactive; i != nil {
			delete(i.carriers, waiter)
			if i.reserved == waiter {
				i.setReserved(nil)
			}
		}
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
	var reserved *muxQueueWaiter
	if i := q.interactive; i != nil {
		// Keep the class that was used to choose the carrier across wakeup.
		interactive := i.next(q.entries.Len())
		if waiter != nil && q.selected == waiter {
			interactive = i.selected
			if !interactive {
				reserved = i.reserved
			}
			if !interactive && waiter == i.reserved && i.hasOrdinaryCarrier() {
				// The reserve was the only carrier when ranked. Reassign
				// this user if an ordinary carrier has since become live.
				q.clearSelection(waiter)
				q.notify()
				return LocalTCPConn{}, false
			}
		}
		if interactive {
			entries = &i.entries
		}
	}
	if waiter != nil && len(q.readyWaiters) > 1 && waiter.receiveBlocked() {
		// Another opener can become ready after the fallback was selected.
		// Leave the request in place so ranking can use the available sibling.
		for _, sibling := range q.readyWaiters {
			if sibling != waiter && sibling != reserved && !sibling.unavailable() && !sibling.receiveBlocked() {
				q.clearSelection(waiter)
				q.notify()
				return LocalTCPConn{}, false
			}
		}
	}
	var choice muxCarrierChoice
	if selection != nil && q.traceStages {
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
	if waiter != nil && waiter.admission != nil {
		waiter.admission.Selected()
	}
	if selection != nil && local.pairing != nil && local.pairing.trace != nil && waiter != nil {
		selection.at = time.Now()
		if q.traceStages {
			selection.rtt = choice.rtt
			selection.pressure = choice.pressure
			selection.carriers = q.traceCarrierCounts(waiter)
		}
	}
	if i := q.interactive; i != nil {
		interactive := entries == &i.entries
		if !interactive && waiter != nil && waiter == i.reserved {
			// Ordinary work borrows the reserve even when it already has
			// an interactive relay. An idle sibling can take the reserve later.
			i.shared = true
		}
		if interactive {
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
