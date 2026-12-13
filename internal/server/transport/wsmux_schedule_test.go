package transport

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
	"github.com/xtaci/smux"
)

func TestWSMuxReadyOrderMatchesFullCongestionOrdering(t *testing.T) {
	// Exhaust six carriers at four pressure levels. Occupancy/recency must
	// not let a newer healthy waiter jump an older healthy waiter.
	levels := [...]int{0, 1, 8, 64}
	for state := range 4096 {
		q := newBalancedMuxLocalQueue(1)
		var expected *muxQueueWaiter
		bestPressure, firstHealthy, queries := 0, -1, 0
		for i := range 6 {
			pressure := levels[(state>>(2*i))&3]
			w := wsMuxWaiter((state+7*i)%16, func() int { queries++; return pressure })
			w.lastUse = uint64(6 - i)
			q.wait(w)
			if firstHealthy < 0 && pressure == 0 {
				firstHealthy = i
			}
			if expected == nil || pressure < bestPressure {
				expected, bestPressure = w, pressure
			}
		}
		q.push(LocalTCPConn{timeCreated: 1}, nil)
		if q.selected != expected {
			t.Fatalf("state %d changed congestion/readiness order", state)
		}
		expectedQueries := 6
		if firstHealthy >= 0 {
			expectedQueries = firstHealthy + 1
		}
		if queries != expectedQueries {
			t.Fatalf("state %d sampled %d carriers, want %d", state, queries, expectedQueries)
		}
	}
}

func BenchmarkWSMuxCongestedCarrierSelection(b *testing.B) {
	for _, count := range []int{8, 32, 128} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			q := newBalancedMuxLocalQueue(1)
			epoch := time.Now()
			for i := range count {
				waiter := wsMuxWaiter(16, func() int { return i%8 + 1 })
				// Recent-bulk checks read an atomic timestamp and a
				// monotonic clock on the actual framed carrier.
				waiter.bulk = func() bool { return time.Since(epoch) >= 0 }
				q.wait(waiter)
			}
			candidates := q.readyWaiters
			b.ReportAllocs()
			for b.Loop() {
				if chooseReadyCarrier(candidates, nil).waiter == nil {
					b.Fatal("no ready carrier")
				}
			}
		})
	}
}

func TestWSMuxBulkTiebreakerMatchesFullRanking(t *testing.T) {
	q := newBalancedMuxLocalQueue(1)
	const count = 4
	levels := [...]int{0, 1, 3, 64}
	type signal struct {
		pressure int
		bulk     bool
	}
	var signals [count]signal
	var carriers [count]*muxQueueWaiter
	for i := range carriers {
		carriers[i] = wsMuxWaiter(0, func() int { return signals[i].pressure })
		carriers[i].bulk = func() bool { return signals[i].bulk }
		q.wait(carriers[i])
	}
	for state := range 1 << (3 * count) {
		for i := range signals {
			encoded := (state >> (3 * i)) & 7
			signals[i] = signal{pressure: levels[encoded/2], bulk: encoded%2 != 0}
		}
		best := 0
		for i := 1; i < count; i++ {
			a, b := signals[i], signals[best]
			aScore, bScore := a.pressure, b.pressure
			if a.bulk {
				aScore += 3
			}
			if b.bulk {
				bScore += 3
			}
			if aScore < bScore || (aScore == bScore && a.pressure < b.pressure) {
				best = i
			}
		}
		if chooseReadyCarrier(q.readyWaiters, nil).waiter != carriers[best] {
			t.Fatalf("state %d changed congestion, bulk or readiness order", state)
		}
	}
}

func TestWSMuxQuietUsersDoNotDisplaceAnOlderHealthyWaiter(t *testing.T) {
	q := newBalancedMuxLocalQueue(2)
	older, newer := wsMuxWaiter(100, nil), wsMuxWaiter(0, nil)
	q.wait(older)
	q.wait(newer)
	q.wait(older) // redundant registration must not move it to the tail
	q.push(LocalTCPConn{timeCreated: 1}, nil)
	takeScheduledWSMux(t, q, older, 1)
	q.wait(older) // after serving, return behind the already waiting peer
	q.push(LocalTCPConn{timeCreated: 2}, nil)
	takeScheduledWSMux(t, q, newer, 2)
	q.leave(older)
	q.leave(newer)
	if len(q.readyWaiters) != 0 {
		t.Fatal("departed carriers retained by readiness list")
	}
}

func TestWSMuxSteersNewUsersAroundRecentBulk(t *testing.T) {
	q := newBalancedMuxLocalQueue(1)
	busy, quiet := wsMuxWaiter(1, nil), wsMuxWaiter(50, nil)
	busy.bulk = func() bool { return true }
	q.wait(busy)
	q.wait(quiet)
	q.push(LocalTCPConn{timeCreated: 1}, nil)
	takeScheduledWSMux(t, q, quiet, 1)

	// No quiet carrier is ready. Use the busy carrier without a delay.
	q.push(LocalTCPConn{timeCreated: 2}, nil)
	takeScheduledWSMux(t, q, busy, 2)

	// A small send queue can still leave this carrier the better choice for
	// the reply, which otherwise shares the busy carrier's bulk traffic.
	quiet.pressure = func() int { return 1 }
	q.wait(busy)
	q.wait(quiet)
	q.push(LocalTCPConn{timeCreated: 3}, nil)
	takeScheduledWSMux(t, q, quiet, 3)

	// A large send backlog still matters more than activity.
	quiet.pressure = func() int { return 8 }
	q.wait(busy)
	q.wait(quiet)
	q.push(LocalTCPConn{timeCreated: 4}, nil)
	takeScheduledWSMux(t, q, busy, 4)
}

func TestWSSMuxSpreadsNewUsersAcrossCarriersWithFewerBulkStreams(t *testing.T) {
	q := newBalancedMuxLocalQueue(1)
	crowded, sibling := wsMuxWaiter(4, nil), wsMuxWaiter(20, nil)
	crowded.bulk, sibling.bulk = func() bool { return true }, func() bool { return true }
	crowded.bulkStreams.Store(3)
	sibling.bulkStreams.Store(1)
	q.wait(crowded)
	q.wait(sibling)
	q.push(LocalTCPConn{timeCreated: 1}, nil)
	takeScheduledWSMux(t, q, sibling, 1)

	// If there is no sibling with room, keep admitting on the only carrier.
	q.push(LocalTCPConn{timeCreated: 2}, nil)
	takeScheduledWSMux(t, q, crowded, 2)

	// At equal bulk load and healthy pressure, readiness still breaks the tie.
	crowded.bulkStreams.Store(1)
	q.wait(crowded)
	q.wait(sibling)
	q.push(LocalTCPConn{timeCreated: 3}, nil)
	takeScheduledWSMux(t, q, crowded, 3)

	// Equal nonzero pressure also leaves room for the bulk-count comparison.
	crowded.bulkStreams.Store(3)
	crowded.pressure = func() int { return 8 }
	sibling.pressure = crowded.pressure
	q.leave(sibling)
	q.wait(crowded)
	q.wait(sibling)
	q.push(LocalTCPConn{timeCreated: 4}, nil)
	takeScheduledWSMux(t, q, sibling, 4)
}

func TestWSSMuxBusyCarrierReturnBacklog(t *testing.T) {
	// Each carrier is downloading. One also has a user waiting for
	// the return path, invisible to the server's outbound TCP queue.
	older, peer := wsMuxWaiter(2, nil), wsMuxWaiter(1, nil)
	carriers := []*muxQueueWaiter{older, peer}
	older.bulk, peer.bulk = func() bool { return true }, func() bool { return true }
	older.bulkStreams.Store(1)
	peer.bulkStreams.Store(1)
	if chooseReadyCarrier(carriers, nil).waiter != peer {
		t.Error("stacked a second user behind a pending reply")
	}
	peer.pressure = func() int { return 1 }
	if chooseReadyCarrier(carriers, nil).waiter != older {
		t.Error("load overrode carrier pressure")
	}
	peer.pressure = nil
	<-older.slots
	if chooseReadyCarrier(carriers, nil).waiter != older {
		t.Error("release did not restore readiness order")
	}
	older.slots <- struct{}{}
	older.bulk, peer.bulk = nil, nil
	if chooseReadyCarrier(carriers, nil).waiter != older {
		t.Error("changed admission without WSSMux wire activity tracking")
	}
}

func TestWSSMuxCountsEachBulkStreamOnceAcrossBothDirections(t *testing.T) {
	var active atomic.Int32
	stream := wssMuxBulkStream{active: &active}
	stream.observe(&stream.readSample, wssMuxBulkStreamBytes-1)
	stream.observe(&stream.writeSample, wssMuxBulkStreamBytes-1)
	if got := active.Load(); got != 0 {
		t.Fatalf("short transfers counted as bulk: %d", got)
	}
	var directions sync.WaitGroup
	directions.Go(func() { stream.observe(&stream.readSample, 1) })
	directions.Go(func() { stream.observe(&stream.writeSample, 1) })
	directions.Wait()
	if got := active.Load(); got != 1 {
		t.Fatalf("duplex bulk stream counted %d times", got)
	}
	stream.release()
	if got := active.Load(); got != 0 {
		t.Fatalf("finished stream retained bulk load: %d", got)
	}
}

func TestWSSMuxIgnoresBulkSamplesFromBeforeAQuietPeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		quiet := wsMuxWaiter(1, nil)
		queued := wsMuxWaiter(1, func() int { return 1 })
		candidates := []*muxQueueWaiter{quiet, queued}
		stream := wssMuxBulkStream{active: &quiet.bulkStreams}
		defer stream.release()

		const half = wssMuxBulkStreamBytes / 2
		stream.observe(&stream.readSample, half)
		time.Sleep(wssMuxBulkIdleTime + time.Millisecond)
		stream.observe(&stream.readSample, half)
		if got := chooseReadyCarrier(candidates, nil).waiter; got != quiet {
			t.Fatal("stale partial bulk sample displaced the quiet carrier")
		}

		stream.observe(&stream.readSample, half)
		if got := chooseReadyCarrier(candidates, nil).waiter; got != queued {
			t.Fatal("a fresh burst did not steer admission away from the bulk stream")
		}
	})
}

func TestWSSMuxAgesOutBulkStreamsAndCountsTheirNextBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var active atomic.Int32
		stream := wssMuxBulkStream{active: &active}
		stream.observe(&stream.readSample, wssMuxBulkStreamBytes)
		time.Sleep(wssMuxBulkIdleTime / 2)
		stream.observe(&stream.writeSample, wssMuxBulkStreamBytes)
		time.Sleep(wssMuxBulkIdleTime/2 + time.Millisecond)
		synctest.Wait()
		if got := active.Load(); got != 1 {
			t.Fatalf("ongoing bulk stream lost its count: %d", got)
		}
		time.Sleep(wssMuxBulkIdleTime)
		synctest.Wait()
		if got := active.Load(); got != 0 {
			t.Fatalf("quiet stream retained its bulk count: %d", got)
		}
		stream.observe(&stream.readSample, wssMuxBulkStreamBytes)
		if got := active.Load(); got != 1 {
			t.Fatalf("resumed transfer did not regain its count: %d", got)
		}
		stream.release()
		time.Sleep(wssMuxBulkIdleTime)
		synctest.Wait()
		if got := active.Load(); got != 0 {
			t.Fatalf("release and expiry both decremented the count: %d", got)
		}
	})
}

func TestWSMuxReadinessOrderSurvivesIdleChecksAndDepartures(t *testing.T) {
	q := newBalancedMuxLocalQueue(1)
	workers := make([]*muxQueueWaiter, 6)
	for i := range workers {
		workers[i] = wsMuxWaiter(i, nil)
		q.wait(workers[i])
	}
	q.unwait(workers[2])
	q.unwait(workers[4])
	q.unwait(workers[4]) // already absent; other workers must remain linked
	q.wait(workers[2])
	q.leave(workers[5])
	q.wait(workers[4])
	for id, index := range []int{0, 1, 3, 2, 4} {
		q.push(LocalTCPConn{timeCreated: int64(id + 1)}, nil)
		takeScheduledWSMux(t, q, workers[index], int64(id+1))
	}
	if len(q.readyWaiters) != 0 || len(q.waiters) != 0 {
		t.Fatal("drained readiness queue retained departed workers")
	}
}

func wsMuxWaiter(load int, pressure func() int) *muxQueueWaiter {
	w := &muxQueueWaiter{ready: make(chan struct{}, 1), slots: make(chan struct{}, 128), pressure: pressure}
	for range load + 1 { // active relays plus the opener's reserved slot
		w.slots <- struct{}{}
	}
	return w
}

func takeScheduledWSMux(t *testing.T, q *muxLocalQueue, w *muxQueueWaiter, id int64) {
	t.Helper()
	select {
	case <-w.ready:
	default:
		t.Fatal("an available carrier did not receive its queued user immediately")
	}
	if local, ok := q.popFor(w); !ok || local.timeCreated != id {
		t.Fatalf("FIFO changed: got %d, %v; want %d", local.timeCreated, ok, id)
	}
}

func TestWSMuxQueueSpreadsNewUsersAcrossEveryAvailableCarrier(t *testing.T) {
	q := newBalancedMuxLocalQueue(4)
	carriers := make([]*muxQueueWaiter, 4)
	for i := range carriers {
		carriers[i] = wsMuxWaiter(0, nil)
		carriers[i].lastUse = uint64(i)
		q.wait(carriers[i])
	}
	for i, carrier := range carriers {
		id := int64(i + 1)
		if !q.push(LocalTCPConn{timeCreated: id}, nil) {
			t.Fatal("available queue refused the user")
		}
		takeScheduledWSMux(t, q, carrier, id)
		carrier.slots <- struct{}{} // this user's relay remains active
		q.wait(carrier)
	}
	if q.warmTimer != nil {
		t.Fatal("WebSocket users waited for a warm pair while other carriers were available")
	}
}

func TestWSMuxQueueAvoidsAStalledSocketEvenWhenOtherStreamsAreQuiet(t *testing.T) {
	q := newBalancedMuxLocalQueue(2)
	pressure := 64
	stalled := wsMuxWaiter(0, func() int { return pressure })
	draining := wsMuxWaiter(100, func() int { return 0 })
	q.wait(stalled)
	q.wait(draining)
	q.push(LocalTCPConn{timeCreated: 1}, nil)
	takeScheduledWSMux(t, q, draining, 1)
	q.wait(draining)
	pressure = 0 // the socket recovered; it is eligible again without a restart
	q.push(LocalTCPConn{timeCreated: 2}, nil)
	takeScheduledWSMux(t, q, stalled, 2)
}

func TestWSMuxQueueReassignsUsersWhenTheSelectedCarrierLeaves(t *testing.T) {
	q := newBalancedMuxLocalQueue(2)
	first, replacement := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
	first.lastUse, replacement.lastUse = 1, 2
	q.wait(first)
	q.wait(replacement)
	q.push(LocalTCPConn{timeCreated: 1}, nil)
	q.push(LocalTCPConn{timeCreated: 2}, nil)
	if q.selected != first {
		t.Fatal("test did not select the first carrier")
	}
	q.leave(first)
	takeScheduledWSMux(t, q, replacement, 1)
	q.wait(replacement)
	takeScheduledWSMux(t, q, replacement, 2)
}

func TestWSMuxQueueDoesNotGiveAUserToAClosedCarrierReportingZeroPressure(t *testing.T) {
	q := newBalancedMuxLocalQueue(2)
	done := make(chan struct{})
	closed := wsMuxWaiter(0, func() int { return 0 })
	closed.done = done
	live := wsMuxWaiter(100, func() int { return 0 })
	q.wait(closed)
	q.wait(live)
	close(done)
	q.push(LocalTCPConn{timeCreated: 1}, nil)
	takeScheduledWSMux(t, q, live, 1)
	select {
	case <-closed.ready:
		t.Fatal("a closed socket's zero pressure attracted a new user")
	default:
	}
}

func TestWSMuxQueuePreservesFIFOWhenACarrierClosesAfterNotification(t *testing.T) {
	q := newBalancedMuxLocalQueue(2)
	done := make(chan struct{})
	closing, live := wsMuxWaiter(0, nil), wsMuxWaiter(1, nil)
	closing.done = done
	q.wait(closing)
	q.wait(live)
	q.push(LocalTCPConn{timeCreated: 1}, nil)
	<-closing.ready // its worker woke before the failure was published
	close(done)
	q.push(LocalTCPConn{timeCreated: 2}, nil)
	if _, ok := q.popFor(closing); ok {
		t.Fatal("a closing carrier stole a user after its wake-up")
	}
	takeScheduledWSMux(t, q, live, 1)
	q.wait(live)
	takeScheduledWSMux(t, q, live, 2)
}

func TestMuxQueueNeverWaitsForAClosedWarmCarrier(t *testing.T) {
	q, _, spare := muxQueueWithWarmOpeners()
	done := make(chan struct{})
	close(done)
	for _, warm := range q.warm {
		warm.done = done
	}
	q.push(LocalTCPConn{timeCreated: 1}, nil)
	takeScheduledWSMux(t, q, spare, 1)
	if q.warmTimer != nil {
		t.Fatal("a departed warm carrier delayed a live spare")
	}
}

func BenchmarkWSMuxCarrierSelection(b *testing.B) {
	for _, count := range []int{8, 32, 128} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			q := newBalancedMuxLocalQueue(1)
			for range count {
				q.wait(wsMuxWaiter(0, func() int { return 0 }))
			}
			q.entries.PushBack(LocalTCPConn{})
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				q.mu.Lock()
				q.notify()
				selected := q.selected
				<-selected.ready
				q.lastUse++
				selected.lastUse = q.lastUse
				q.selected = nil
				q.mu.Unlock()
			}
		})
	}
}

func TestWSSMuxDrainPrefersOtherReadyCarriers(t *testing.T) {
	q := newBalancedMuxLocalQueue(4)
	drained := wsMuxWaiter(3, nil)
	drained.draining = func() bool { return true }
	sibling := wsMuxWaiter(0, func() int { return 8 })
	q.wait(drained)
	q.wait(sibling)
	q.push(LocalTCPConn{timeCreated: 1}, nil)
	takeScheduledWSMux(t, q, sibling, 1)
	q.push(LocalTCPConn{timeCreated: 2}, nil)
	select {
	case <-drained.ready:
		t.Fatal("draining carrier selected without a healthy sibling")
	default:
	}
	if !q.hasPending() {
		t.Fatal("waiting request was lost")
	}
}

type wsMuxEntryConn struct {
	net.Conn
	port int
}

func (c wsMuxEntryConn) LocalAddr() net.Addr {
	return &net.TCPAddr{Port: c.port}
}

func TestWSMuxInteractiveCarrierPreference(t *testing.T) {
	for _, tc := range []struct {
		name                string
		port                int
		reservedOnly        bool
		ordinaryBulk        bool
		ordinaryBusy        bool
		rankOrdinaryRTT     bool
		reservedBulkStreams int32
		wantReserved        bool
	}{
		{name: "interactive entry", port: 9001, wantReserved: true},
		{name: "ordinary entry", port: 9002},
		{name: "ordinary RTT preference keeps the reserve free", port: 9002, rankOrdinaryRTT: true},
		{name: "ordinary bulk preserves interactive capacity", port: 9002, ordinaryBulk: true},
		{name: "ordinary entry borrows idle spare", port: 9002, reservedOnly: true, wantReserved: true},
		{name: "ordinary congestion keeps the reserve free", port: 9002, ordinaryBusy: true},
		{name: "interactive entry avoids reserved bulk stream", port: 9001, reservedBulkStreams: 1},
		{name: "interactive entry can use the only carrier", port: 9001, reservedOnly: true, reservedBulkStreams: 1, wantReserved: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newBalancedMuxLocalQueue(2)
			q.interactive = &muxInteractiveQueue{port: 9001}
			ordinary, reserved := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
			q.interactive.setReserved(reserved)
			ordinary.bulk = func() bool { return tc.ordinaryBulk }
			if tc.ordinaryBusy {
				ordinary.pressure = func() int { return 64 }
			}
			if !tc.reservedOnly {
				q.wait(ordinary)
			}
			q.wait(reserved)
			reserved.bulkStreams.Store(tc.reservedBulkStreams)
			expected := ordinary
			if tc.rankOrdinaryRTT {
				q.rankRTT = true
				reserved.rtt = func(time.Time) time.Duration { return 10 * time.Millisecond }
				ordinary.rtt = func(time.Time) time.Duration { return 150 * time.Millisecond }
				fast := wsMuxWaiter(0, nil)
				fast.rtt = func(time.Time) time.Duration { return 50 * time.Millisecond }
				q.wait(fast)
				expected = fast
			}
			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: tc.port}}, nil) {
				t.Fatal("queue rejected test entry")
			}
			if tc.wantReserved {
				expected = reserved
			}
			if q.selected != expected {
				t.Fatal("queue selected the wrong carrier")
			}
		})
	}
}

func TestWSMuxInteractiveQueueBoundsBurstAndReservesAdmission(t *testing.T) {
	q := newBalancedMuxLocalQueue(8)
	q.interactive = &muxInteractiveQueue{port: 9001}
	push := func(port int) bool {
		return q.push(LocalTCPConn{conn: wsMuxEntryConn{port: port}}, nil)
	}
	for range 7 {
		if !push(9002) {
			t.Fatal("bulk queue stopped before reaching its limit")
		}
	}
	if push(9002) || !push(9001) {
		t.Fatal("bulk must leave space available for one interactive request")
	}
	for range 4 {
		if _, ok := q.pop(); !ok {
			t.Fatal("queue drained early")
		}
	}
	for range 4 {
		if !push(9001) {
			t.Fatal("interactive queue rejected under its limit")
		}
	}
	q.interactive.run = 0
	for _, want := range []int{9001, 9001, 9001, 9002, 9001} {
		entry, ok := q.pop()
		if !ok || localForwardPort(entry.conn) != want {
			t.Fatalf("admission order differed at port %d", want)
		}
	}
}

func TestWSMuxInteractiveBurstLeavesRoomForAnOrdinaryUser(t *testing.T) {
	for _, limit := range []int{2, 8} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			q := newBalancedMuxLocalQueue(limit)
			q.interactive = &muxInteractiveQueue{port: 9001}
			push := func(port int) bool {
				return q.push(LocalTCPConn{conn: wsMuxEntryConn{port: port}}, nil)
			}
			for range limit - 1 {
				if !push(9001) {
					t.Fatal("interactive queue filled early")
				}
			}
			if push(9001) || !push(9002) {
				t.Fatal("interactive traffic must leave room for an ordinary request")
			}
			if stats := q.wssMuxStats(); stats.Waiting != limit || stats.InteractiveWaiting != limit-1 ||
				stats.Limit != limit || stats.Rejected != 1 {
				t.Fatalf("unexpected full-queue stats: %+v", stats)
			}
			for range min(limit-1, 3) {
				entry, ok := q.pop()
				if !ok || localForwardPort(entry.conn) != 9001 {
					t.Fatal("interactive burst did not receive its turn")
				}
			}
			entry, ok := q.pop()
			if !ok || localForwardPort(entry.conn) != 9002 {
				t.Fatal("ordinary request did not progress")
			}
		})
	}
}

func TestWSSMuxAdmissionStatsDistinguishReadyAndAssignedCarriers(t *testing.T) {
	q := newBalancedMuxLocalQueue(2)
	first, second := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
	draining := wsMuxWaiter(0, nil)
	draining.draining = func() bool { return true }
	for _, waiter := range []*muxQueueWaiter{first, second, draining} {
		q.wait(waiter)
	}
	if stats := q.wssMuxStats(); stats.Waiting != 0 || stats.ReadyCarriers != 2 {
		t.Fatalf("unexpected empty-queue stats: %+v", stats)
	}
	if !q.push(LocalTCPConn{}, nil) {
		t.Fatal("queue rejected a request")
	}
	if stats := q.wssMuxStats(); stats.Waiting != 1 || stats.ReadyCarriers != 1 {
		t.Fatalf("unexpected assigned-queue stats: %+v", stats)
	}
	if _, ok := q.popFor(first); !ok {
		t.Fatal("assigned carrier could not take its request")
	}
	if stats := q.wssMuxStats(); stats.Waiting != 0 || stats.ReadyCarriers != 1 {
		t.Fatalf("unexpected drained-queue stats: %+v", stats)
	}
}

func TestWSSMuxInteractiveRTTKeepsAQuietCarrier(t *testing.T) {
	for _, tt := range []struct {
		name        string
		bulkStreams int32
		recentBulk  bool
	}{
		{name: "active bulk stream", bulkStreams: 1},
		{name: "recent bulk on the wire", recentBulk: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			q := newBalancedMuxLocalQueue(2)
			q.rankRTT = true
			q.interactive = &muxInteractiveQueue{port: 9001}
			reserved, slow := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
			busy, quiet := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
			reserved.bulkStreams.Store(1)
			slow.rtt = func(time.Time) time.Duration { return 140 * time.Millisecond }
			busy.rtt = func(time.Time) time.Duration { return 20 * time.Millisecond }
			busy.bulkStreams.Store(tt.bulkStreams)
			busy.bulk = func() bool { return tt.recentBulk }
			quiet.rtt = func(time.Time) time.Duration { return 50 * time.Millisecond }
			q.wait(reserved)
			q.wait(slow)
			q.wait(busy)
			q.wait(quiet)
			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9001}, timeCreated: 1}, nil) {
				t.Fatal("interactive request was rejected")
			}
			takeScheduledWSMux(t, q, quiet, 1)
		})
	}
}

func rankReadyCarrier(candidates []*muxQueueWaiter) muxCarrierChoice {
	now := time.Now()
	return preferLowerRTT(candidates, chooseReadyCarrier(candidates, nil), now, false)
}

func TestWSMuxCarrierRankingWithReceiveBackpressure(t *testing.T) {
	const capacity = 1024
	cfg := smux.DefaultConfig()
	cfg.Version, cfg.MaxFrameSize, cfg.MaxReceiveBuffer, cfg.MaxStreamBuffer = 1, capacity, capacity, capacity
	cfg.KeepAliveDisabled, cfg.ReadControlWhenFull = true, true
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	deadline := time.Now().Add(2 * time.Second)
	_ = left.SetDeadline(deadline)
	_ = right.SetDeadline(deadline)
	send, err := smux.Client(left, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer send.Close()
	receive, err := smux.Server(right, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer receive.Close()
	out, err := send.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	_ = receive.SetDeadline(deadline)
	in, err := receive.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	written := make(chan error, 1)
	go func() {
		_, err := out.Write(make([]byte, capacity+1))
		written <- err
	}()
	for !receive.ReceiveBackpressured() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !receive.ReceiveBackpressured() {
		t.Fatal("receiver did not wait for buffer space")
	}

	fast := &muxQueueWaiter{receiveSession: receive, rtt: func(time.Time) time.Duration { return 40 * time.Millisecond }}
	healthy := &muxQueueWaiter{rtt: func(time.Time) time.Duration { return 200 * time.Millisecond }}
	if got := rankReadyCarrier([]*muxQueueWaiter{fast, healthy}).waiter; got != healthy {
		t.Fatal("a blocked receiver displaced the healthy sibling")
	}
	healthy.pressure = func() int { return 1 }
	if got := chooseReadyCarrier([]*muxQueueWaiter{fast, healthy}, nil).waiter; got != healthy {
		t.Fatal("send pressure outranked a blocked receiver")
	}
	if got := chooseReadyCarrier([]*muxQueueWaiter{fast}, nil).waiter; got != fast {
		t.Fatal("the sole carrier was excluded")
	}
	t.Run("healthy sibling becomes ready before dequeue", func(t *testing.T) {
		q := newBalancedMuxLocalQueue(1)
		blocked := wsMuxWaiter(1, nil)
		blocked.receiveSession = receive
		sibling := wsMuxWaiter(1, nil)
		q.wait(blocked)
		q.push(LocalTCPConn{timeCreated: 1}, nil)
		if q.selected != blocked {
			t.Fatal("the only ready carrier was not selected")
		}
		q.wait(sibling)
		if _, ok := q.popFor(blocked); ok {
			t.Fatal("the blocked carrier dequeued work after the healthy sibling became ready")
		}
		if conn, ok := q.popFor(sibling); !ok || conn.timeCreated != 1 {
			t.Fatalf("the healthy carrier did not receive the original queued request: %v", ok)
		}
	})
	interactive := true
	fast.interactive.Store(true)
	if got := chooseReadyCarrier([]*muxQueueWaiter{fast}, &interactive).waiter; got != nil {
		t.Fatal("a blocked reserve was treated as available for interactive work")
	}

	_ = in.SetReadDeadline(deadline)
	if _, err := io.CopyN(io.Discard, in, capacity+1); err != nil {
		t.Fatal(err)
	}
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	if got := chooseReadyCarrier([]*muxQueueWaiter{fast}, &interactive).waiter; got != fast {
		t.Fatal("the drained carrier did not become eligible again")
	}
}

// The RTT fallback retains readiness order unless a faster ready socket
// has comparable pressure and room alongside existing bulk traffic.
func TestWSMuxPrefersMateriallyFasterReadyCarrier(t *testing.T) {
	slow := &muxQueueWaiter{rtt: func(time.Time) time.Duration { return 200 * time.Millisecond }}
	observed := 160 * time.Millisecond
	pressure := 0
	bulk := false
	fast := &muxQueueWaiter{
		rtt:      func(time.Time) time.Duration { return observed },
		pressure: func() int { return pressure },
		bulk:     func() bool { return bulk },
	}
	carriers := []*muxQueueWaiter{slow, fast}
	if got := rankReadyCarrier(carriers).waiter; got != slow {
		t.Fatal("a small RTT difference displaced the ready carrier")
	}
	observed = 40 * time.Millisecond
	if got := rankReadyCarrier(carriers).waiter; got != fast {
		t.Fatal("a much faster ready carrier was overlooked")
	}
	pressure = 1
	if got := rankReadyCarrier(carriers).waiter; got != slow {
		t.Fatal("the RTT fallback bypassed TCP pressure")
	}
	pressure, bulk = 0, true
	fast.bulkStreams.Store(1)
	if got := rankReadyCarrier(carriers).waiter; got != fast {
		t.Fatal("a single bulk relay disqualified a faster idle TCP send queue")
	}
	fast.bulkStreams.Store(2)
	if got := rankReadyCarrier(carriers).waiter; got != slow {
		t.Fatal("the RTT fallback steered into multiple bulk relays")
	}
	fast.bulkStreams.Store(0)
	fast.interactive.Store(true)
	if got := rankReadyCarrier(carriers).waiter; got != slow {
		t.Fatal("the RTT fallback displaced the normal carrier class")
	}
}

func TestWSMuxRTTRankingPreservesAdmissionConstraints(t *testing.T) {
	for _, tt := range []struct {
		name             string
		rtt, pressure    [3]int
		closed, draining bool
		want             int
	}{
		{name: "fastest later", rtt: [3]int{200, 80, 20}, want: 2},
		{name: "below old gate", rtt: [3]int{80, 40, 100}, want: 1},
		{name: "insignificant absolute difference", rtt: [3]int{40, 20, 200}},
		{name: "insignificant relative difference", rtt: [3]int{200, 160, 200}},
		{name: "missing preferred RTT", rtt: [3]int{0, 40, 20}},
		{name: "missing challenger RTT", rtt: [3]int{80, 0, 40}, want: 2},
		{name: "expired preferred RTT", rtt: [3]int{-1, 40, 20}},
		{name: "expired challenger RTT", rtt: [3]int{80, -1, 40}, want: 2},
		{name: "equal RTT different pressure", rtt: [3]int{40, 40, 40}, pressure: [3]int{1, 0, 2}, want: 1},
		{name: "all pressured with faster equal pressure", rtt: [3]int{200, 80, 20}, pressure: [3]int{2, 2, 3}, want: 1},
		{name: "normal lower pressure still wins", rtt: [3]int{200, 80, 20}, pressure: [3]int{2, 1, 2}, want: 1},
		{name: "faster carrier with higher pressure", rtt: [3]int{100, 40, 20}, pressure: [3]int{0, 0, 1}, want: 1},
		{name: "lowest RTT within a small gap", rtt: [3]int{100, 24, 21}, want: 2},
		{name: "readiness breaks exact RTT tie", rtt: [3]int{100, 24, 24}, want: 1},
		{name: "skip closed and draining siblings", rtt: [3]int{200, 40, 20}, closed: true, draining: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var carriers [3]muxQueueWaiter
			for i := range carriers {
				carriers[i].pressure = func() int { return tt.pressure[i] }
				carriers[i].rtt = func(time.Time) time.Duration { return time.Duration(tt.rtt[i]) * time.Millisecond }
			}
			if tt.closed {
				done := make(chan struct{})
				close(done)
				carriers[1].done = done
			}
			if tt.draining {
				carriers[2].draining = func() bool { return true }
			}
			waiters := []*muxQueueWaiter{&carriers[0], &carriers[1], &carriers[2]}
			if got := rankReadyCarrier(waiters).waiter; got != &carriers[tt.want] {
				t.Fatalf("selected carrier %p, want %d (%p)", got, tt.want, &carriers[tt.want])
			}
		})
	}
}

func TestWSMuxRTTRankingAvoidsSamplingSiblingsThatCannotWin(t *testing.T) {
	slower := &muxQueueWaiter{rtt: func(time.Time) time.Duration { return 200 * time.Millisecond }}
	fast := &muxQueueWaiter{rtt: func(time.Time) time.Duration { return 40 * time.Millisecond }}
	tied := &muxQueueWaiter{
		rtt: func(time.Time) time.Duration { return 40 * time.Millisecond },
		pressure: func() int {
			t.Error("inspected the socket of a later equivalent sibling")
			return 0
		},
	}
	fastest := &muxQueueWaiter{rtt: func(time.Time) time.Duration { return 20 * time.Millisecond }}
	if got := rankReadyCarrier([]*muxQueueWaiter{slower, fast, tied, fastest}).waiter; got != fastest {
		t.Fatal("missed a faster carrier after an equivalent sibling")
	}
}

func TestWSMuxRankingAllowsQueueProgressAndRevalidatesCarrier(t *testing.T) {
	for _, change := range []string{"close", "drain", "unwait and rejoin"} {
		t.Run(change, func(t *testing.T) {
			q := newBalancedMuxLocalQueue(2)
			started, release, pushed := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var resume sync.Once
			finish := func() { resume.Do(func() { close(release) }); <-pushed }
			defer finish()
			var calls atomic.Int32
			var draining atomic.Bool
			done := make(chan struct{})
			first := wsMuxWaiter(0, func() int {
				if calls.Add(1) == 1 {
					close(started)
					<-release
				}
				return 0
			})
			first.done, first.draining = done, draining.Load
			second := wsMuxWaiter(0, nil)
			q.wait(first)
			q.wait(second)
			go func() {
				q.push(LocalTCPConn{timeCreated: 1}, nil)
				close(pushed)
			}()
			<-started
			if !q.mu.TryLock() {
				t.Fatal("sampling held the queue lock")
			}
			q.mu.Unlock()
			switch change {
			case "close":
				close(done)
			case "drain":
				draining.Store(true)
			case "unwait and rejoin":
				q.unwait(first)
				q.wait(first)
			}
			if !q.push(LocalTCPConn{timeCreated: 2}, nil) {
				t.Fatal("second enqueue failed during ranking")
			}
			finish()
			takeScheduledWSMux(t, q, second, 1)
			if change == "unwait and rejoin" {
				takeScheduledWSMux(t, q, first, 2)
			} else {
				q.wait(second)
				takeScheduledWSMux(t, q, second, 2)
			}
		})
	}
}

func TestWSSMuxAssignmentReturnsWhileNextCarrierIsRanked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 4, MuxCon: 1}, silentLogger())
		q := server.newGen(ctx).localChannel
		first := wsMuxWaiter(0, nil)
		sampling, sampled := make(chan struct{}), make(chan struct{})
		var release sync.Once
		finishSample := func() { release.Do(func() { close(sampled) }) }
		defer finishSample()
		second := wsMuxWaiter(0, func() int {
			close(sampling)
			<-sampled
			return 0
		})
		q.wait(first)
		q.wait(second)
		if !q.push(LocalTCPConn{timeCreated: 1}, nil) || !q.push(LocalTCPConn{timeCreated: 2}, nil) {
			t.Fatal("could not queue both connections")
		}
		assigned := make(chan int64, 1)
		go func() {
			<-first.ready
			local, _ := q.popForAdmission(first, nil, nil)
			assigned <- local.timeCreated
		}()
		<-sampling
		synctest.Wait()
		select {
		case id := <-assigned:
			if id != 1 {
				t.Fatalf("first assignment = %d, want 1", id)
			}
		default:
			t.Fatal("first assignment is waiting for the next carrier's sample")
		}

		finishSample()
		synctest.Wait()
		takeScheduledWSMux(t, q, second, 2)
	})
}

func TestWSSMuxClosingCarrierLeavesWhileReplacementIsRanked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 4, MuxCon: 1}, silentLogger())
		q := server.newGen(ctx).localChannel
		closed := make(chan struct{})
		first := wsMuxWaiter(0, nil)
		first.done = closed
		sampling, sampled := make(chan struct{}), make(chan struct{})
		finishSample := sync.OnceFunc(func() { close(sampled) })
		defer finishSample()
		second := wsMuxWaiter(0, func() int {
			close(sampling)
			<-sampled
			return 0
		})
		q.wait(first)
		q.wait(second)
		if !q.push(LocalTCPConn{timeCreated: 1}, nil) {
			t.Fatal("could not queue connection")
		}
		<-first.ready
		close(closed)

		left := make(chan bool, 1)
		go func() {
			_, gotAssignment := q.popForSession(first, closed)
			q.leave(first)
			left <- gotAssignment
		}()
		<-sampling
		synctest.Wait()
		select {
		case gotAssignment := <-left:
			if gotAssignment {
				t.Fatal("closed carrier took the queued request")
			}
		default:
			t.Fatal("closing carrier waited for its replacement's pressure sample")
		}
		finishSample()
		synctest.Wait()
		takeScheduledWSMux(t, q, second, 1)
	})
}

func TestWSSMuxDrainUpdateOnlyRepeatsRankingWhenReadinessChanges(t *testing.T) {
	for _, tt := range []struct {
		name        string
		enableReady bool
		wantSamples int32
	}{
		{name: "change outside ready pool", wantSamples: 1},
		{name: "ready carrier stops draining", enableReady: true, wantSamples: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				server := NewWSMuxServer(ctx, &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 2, MuxCon: 1}, silentLogger())
				q := server.newGen(ctx).localChannel
				var draining atomic.Bool
				draining.Store(true)
				reopened := wsMuxWaiter(0, nil)
				reopened.draining = draining.Load
				started, resume := make(chan struct{}), make(chan struct{})
				finish := sync.OnceFunc(func() { close(resume) })
				defer finish()
				var samples atomic.Int32
				first := wsMuxWaiter(0, func() int {
					if samples.Add(1) == 1 {
						close(started)
						<-resume
					}
					if tt.enableReady {
						return 1
					}
					return 0
				})
				q.wait(first)
				if tt.enableReady {
					q.wait(reopened)
				}
				if !q.push(LocalTCPConn{timeCreated: 1}, nil) {
					t.Fatal("could not queue user")
				}
				<-started
				q.applyDrain(func() { draining.Store(false) })
				finish()
				synctest.Wait()
				if got := samples.Load(); got != tt.wantSamples {
					t.Fatalf("drain update sampled the first carrier %d times, want %d", got, tt.wantSamples)
				}
				if tt.enableReady {
					takeScheduledWSMux(t, q, reopened, 1)
				} else {
					takeScheduledWSMux(t, q, first, 1)
				}
			})
		})
	}
}

func TestWSMuxDrainAfterNotificationPreservesFIFO(t *testing.T) {
	q := newBalancedMuxLocalQueue(2)
	var draining atomic.Bool
	first, second := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
	first.draining = draining.Load
	q.wait(first)
	q.wait(second)
	q.push(LocalTCPConn{timeCreated: 1}, nil)
	q.push(LocalTCPConn{timeCreated: 2}, nil)
	<-first.ready
	draining.Store(true)
	if _, ok := q.popFor(first); ok {
		t.Fatal("draining carrier consumed a request after notification")
	}
	takeScheduledWSMux(t, q, second, 1)
	draining.Store(false)
	q.wait(first)
	takeScheduledWSMux(t, q, first, 2)
}

func TestWSMuxPoolChangesDuringRanking(t *testing.T) {
	for _, change := range []string{"add", "remove unrelated", "remove selected", "cancel owner", "drain selected"} {
		t.Run(change, func(t *testing.T) {
			q := newBalancedMuxLocalQueue(3)
			started, release, pushed := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			var draining atomic.Bool
			ownerDone := make(chan struct{})
			first := wsMuxWaiter(0, func() int {
				if calls.Add(1) == 1 {
					close(started)
					<-release
				}
				return 0
			})
			first.ownerDone, first.draining = ownerDone, draining.Load
			second, third := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
			q.wait(first)
			q.wait(second)
			if change == "remove unrelated" {
				q.wait(third)
			}
			go func() {
				q.push(LocalTCPConn{timeCreated: 1}, nil)
				close(pushed)
			}()
			<-started
			switch change {
			case "add":
				q.wait(third)
			case "remove unrelated":
				q.leave(second)
			case "remove selected":
				q.leave(first)
			case "cancel owner":
				close(ownerDone)
			case "drain selected":
				q.applyDrain(func() { draining.Store(true) })
			}
			close(release)
			<-pushed
			if change == "remove unrelated" {
				takeScheduledWSMux(t, q, first, 1)
				if calls.Load() != 1 {
					t.Fatalf("unrelated departure forced %d rank passes, want one", calls.Load())
				}
				q.push(LocalTCPConn{timeCreated: 2}, nil)
				takeScheduledWSMux(t, q, third, 2)
				return
			}
			if change == "add" {
				takeScheduledWSMux(t, q, first, 1)
				if calls.Load() != 1 {
					t.Fatalf("append forced %d rank passes, want one", calls.Load())
				}
				q.push(LocalTCPConn{timeCreated: 2}, nil)
				takeScheduledWSMux(t, q, second, 2)
				q.push(LocalTCPConn{timeCreated: 3}, nil)
				takeScheduledWSMux(t, q, third, 3)
				return
			}
			takeScheduledWSMux(t, q, second, 1)
			if _, ok := q.popFor(first); ok {
				t.Fatal("invalid carrier consumed a request")
			}
			q.push(LocalTCPConn{timeCreated: 2}, nil)
			if change == "drain selected" {
				q.applyDrain(func() { draining.Store(false) })
				takeScheduledWSMux(t, q, first, 2)
			} else {
				q.wait(third)
				takeScheduledWSMux(t, q, third, 2)
			}
		})
	}
}

func TestWSMuxOneAssignmentPerNotification(t *testing.T) {
	q := newBalancedMuxLocalQueue(2)
	waiter := wsMuxWaiter(0, nil)
	q.wait(waiter)
	q.push(LocalTCPConn{timeCreated: 1}, nil)
	q.push(LocalTCPConn{timeCreated: 2}, nil)
	<-waiter.ready

	popped := make(chan LocalTCPConn, 2)
	var attempts sync.WaitGroup
	for range 2 {
		attempts.Go(func() {
			if local, ok := q.popFor(waiter); ok {
				popped <- local
			}
		})
	}
	attempts.Wait()
	if len(popped) != 1 || (<-popped).timeCreated != 1 {
		t.Fatal("concurrent pops did not claim exactly the first request")
	}
	q.wait(waiter)
	takeScheduledWSMux(t, q, waiter, 2)
}

// A bulk smux Write awaiting credit can outlive both activity windows
// while the carrier's local TCP send queue is empty.
func TestWSSMuxBlockedBulkWriteKeepsClassification(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hot, quiet := wsMuxWaiter(1, nil), wsMuxWaiter(1, nil)
		candidates := []*muxQueueWaiter{hot, quiet}
		a, b := net.Pipe()
		defer a.Close()
		defer b.Close()
		relay := wssMuxBulkStream{Conn: a, active: &hot.bulkStreams}
		defer relay.release()
		relay.observe(&relay.readSample, wssMuxBulkStreamBytes)
		done := make(chan error, 1)
		go func() { _, err := relay.Write([]byte{1}); done <- err }()
		synctest.Wait()
		time.Sleep(2*wssMuxBulkIdleTime + time.Millisecond)
		synctest.Wait()
		if got := chooseReadyCarrier(candidates, nil).waiter; got != quiet {
			t.Error("selected blocked bulk writer over idle sibling")
		}
		if got := chooseReadyCarrier(candidates[:1], nil).waiter; got != hot {
			t.Error("bulk hint prevented admission on the only carrier")
		}
		var payload [1]byte
		if _, err := b.Read(payload[:]); err != nil || payload[0] != 1 {
			t.Fatal("write did not drain", err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		time.Sleep(wssMuxBulkIdleTime)
		synctest.Wait()
		if got := hot.bulkStreams.Load(); got != 0 {
			t.Fatalf("drained stream retained bulk count %d", got)
		}
	})
}
