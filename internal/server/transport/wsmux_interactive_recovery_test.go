package transport

import (
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/backpack/backpack/config"
)

func TestWSSMuxInteractiveReserveMovesToAnExistingCarrier(t *testing.T) {
	for _, event := range []string{"departure", "drain"} {
		t.Run(event, func(t *testing.T) {
			q := newBalancedMuxLocalQueue(4)
			q.interactive = &muxInteractiveQueue{port: 9001}
			var draining atomic.Bool
			first := wsMuxWaiter(0, nil)
			first.draining = draining.Load
			replacement, ordinary := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
			q.wait(first)
			q.wait(replacement)
			q.wait(ordinary)

			if event == "departure" {
				q.leave(first)
			} else {
				q.applyDrain(func() { draining.Store(true) })
			}

			// Both remaining carriers are already open. The ordinary user
			// should leave the new reserve available for the interactive port.
			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 1}, nil) {
				t.Fatal("ordinary request was rejected")
			}
			takeScheduledWSMux(t, q, ordinary, 1)
			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9001}, timeCreated: 2}, nil) {
				t.Fatal("interactive request was rejected")
			}
			takeScheduledWSMux(t, q, replacement, 2)
		})
	}
}

func TestWSSMuxMovingTheInteractiveReservePrefersAnIdleCarrier(t *testing.T) {
	for _, tt := range []struct {
		name      string
		drain     bool
		idleReady bool
		idleLater bool
	}{
		{name: "reserve departs", idleReady: true},
		{name: "reserve drains", drain: true, idleReady: true},
		{name: "all surviving carriers are busy"},
		{name: "a busy survivor becomes idle", idleLater: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			q := newBalancedMuxLocalQueue(4)
			q.interactive = &muxInteractiveQueue{port: 9001}
			first := wsMuxWaiter(0, nil)
			var draining atomic.Bool
			first.draining = draining.Load
			busy := wsMuxWaiter(1, nil)
			busy.bulkStreams.Store(1)
			laterLoad := 1
			if tt.idleReady {
				laterLoad = 0
			}
			later := wsMuxWaiter(laterLoad, nil)
			q.wait(first)
			q.wait(busy)
			q.wait(later)

			if tt.drain {
				q.applyDrain(func() { draining.Store(true) })
			} else {
				q.leave(first)
			}

			reserve, ordinary := busy, later
			if tt.idleReady {
				reserve, ordinary = later, busy
			}
			if q.interactive.reserved != reserve {
				t.Fatal("the replacement reserve did not prefer the idle carrier")
			}
			if tt.idleLater {
				q.unwait(later)
				if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9001}, timeCreated: 1}, nil) {
					t.Fatal("interactive request was rejected on the shared reserve")
				}
				takeScheduledWSMux(t, q, busy, 1)
				busy.slots <- struct{}{} // the two active relays and the next opener
				q.wait(busy)
				<-later.slots // the sibling's existing relay finishes
				q.wait(later)
				reserve, ordinary = later, busy
			}
			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 2}, nil) {
				t.Fatal("ordinary request was rejected")
			}
			takeScheduledWSMux(t, q, ordinary, 2)
			if q.interactive.reserved != reserve {
				t.Fatal("the reserve did not move to the carrier that became idle")
			}
			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9001}, timeCreated: 3}, nil) {
				t.Fatal("interactive request was rejected")
			}
			takeScheduledWSMux(t, q, reserve, 3)
		})
	}
}

func TestWSSMuxReranksWhenAnOpeningCarrierGivesUpTheReserve(t *testing.T) {
	t.Run("worker departure", func(t *testing.T) { testWSSMuxReserveLossDuringRanking(t, false) })
	t.Run("wire closed before worker departure", func(t *testing.T) { testWSSMuxReserveLossDuringRanking(t, true) })
}

func testWSSMuxReserveLossDuringRanking(t *testing.T, closeWire bool) {
	t.Helper()
	q := newBalancedMuxLocalQueue(4)
	q.interactive = &muxInteractiveQueue{port: 9001}
	first := wsMuxWaiter(0, nil)
	firstClosed := make(chan struct{})
	first.done = firstClosed
	started, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	var blocked sync.Once
	replacement := wsMuxWaiter(0, func() int {
		blocked.Do(func() {
			close(started)
			<-resume
		})
		return 0
	})
	ordinary := wsMuxWaiter(0, nil)
	q.wait(first)
	q.wait(replacement)
	q.wait(ordinary)
	q.unwait(first) // Opening a stream takes it off the ready list.

	pushed := make(chan bool, 1)
	go func() {
		pushed <- q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 1}, nil)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("carrier ranking did not start")
	}
	if closeWire {
		close(firstClosed)
	} else {
		q.leave(first)
	}
	unblock()
	select {
	case ok := <-pushed:
		if !ok {
			t.Fatal("ordinary request was rejected")
		}
	case <-time.After(time.Second):
		t.Fatal("carrier ranking did not finish")
	}
	takeScheduledWSMux(t, q, ordinary, 1)
	if q.interactive.reserved != replacement {
		t.Fatal("the available replacement did not inherit the reserve")
	}
	if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9001}, timeCreated: 2}, nil) {
		t.Fatal("interactive request was rejected")
	}
	takeScheduledWSMux(t, q, replacement, 2)
}

func TestWSSMuxInteractiveReserveSkipsAnAssignedOrdinaryCarrier(t *testing.T) {
	q := newBalancedMuxLocalQueue(4)
	q.interactive = &muxInteractiveQueue{port: 9001}
	reserved, assigned, spare := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
	q.wait(reserved)
	q.wait(assigned)
	q.wait(spare)

	if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 1}, nil) {
		t.Fatal("ordinary request was rejected")
	}
	if q.selected != assigned {
		t.Fatal("ordinary request was not assigned before reserve loss")
	}

	q.leave(reserved)
	if got := q.interactive.reserved; got != spare {
		t.Fatal("replacement reserve was assigned to a carrier already scheduled for ordinary work")
	}
	if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9001}, timeCreated: 2}, nil) {
		t.Fatal("interactive request was rejected")
	}
	takeScheduledWSMux(t, q, assigned, 1)
	takeScheduledWSMux(t, q, spare, 2)
}

func TestWSSMuxInteractiveReserveSurvivesAFullOrdinaryCarrier(t *testing.T) {
	for _, event := range []string{"slot returns", "drain", "departure"} {
		t.Run(event, func(t *testing.T) {
			q := newBalancedMuxLocalQueue(4)
			q.interactive = &muxInteractiveQueue{port: 9001, run: 3}
			reserve, ordinary := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
			var draining atomic.Bool
			ordinary.draining = draining.Load
			q.wait(reserve)
			q.wait(ordinary)
			q.unwait(ordinary) // All stream slots are in use.

			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 1}, nil) {
				t.Fatal("ordinary request was rejected")
			}
			if q.selected != nil {
				t.Fatal("ordinary request took the reserved carrier while its sibling was full")
			}
			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9001}, timeCreated: 2}, nil) {
				t.Fatal("interactive request was rejected")
			}
			takeScheduledWSMux(t, q, reserve, 2)
			q.wait(reserve)

			switch event {
			case "slot returns":
				q.wait(ordinary)
				takeScheduledWSMux(t, q, ordinary, 1)
			case "drain":
				q.applyDrain(func() { draining.Store(true) })
				takeScheduledWSMux(t, q, reserve, 1)
			case "departure":
				q.leave(ordinary)
				takeScheduledWSMux(t, q, reserve, 1)
			}
		})
	}
}

func TestWSSMuxInteractiveReserveReassignsOrdinaryUserWhenCarrierArrives(t *testing.T) {
	q := newBalancedMuxLocalQueue(4)
	q.interactive = &muxInteractiveQueue{port: 9001}
	reserve, ordinary := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
	q.wait(reserve)
	if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 1}, nil) {
		t.Fatal("ordinary request was rejected")
	}
	if q.selected != reserve {
		t.Fatal("the sole carrier did not initially receive the request")
	}
	q.wait(ordinary)
	if _, ok := q.popFor(reserve); ok {
		t.Fatal("the reserve took ordinary traffic after another carrier arrived")
	}
	takeScheduledWSMux(t, q, ordinary, 1)
}

func TestWSSMuxSlowOpenCanRetryOnTheReserveWhenTheOrdinaryCarrierDrains(t *testing.T) {
	q := newBalancedMuxLocalQueue(4)
	q.interactive = &muxInteractiveQueue{port: 9001}
	reserve, ordinary := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
	var draining atomic.Bool
	ordinary.draining = draining.Load
	q.wait(reserve)
	q.wait(ordinary)
	q.unwait(ordinary)
	q.applyDrain(func() { draining.Store(true) })

	if !q.pushLocal(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 1}, nil, true) {
		t.Fatal("retry could not borrow the remaining carrier")
	}
	takeScheduledWSMux(t, q, reserve, 1)
}

func TestWSSMuxInteractiveReserveRecoversAfterSharingTheOnlyCarrier(t *testing.T) {
	for _, tc := range []struct {
		name              string
		firstPort         int
		borrowDuringRelay bool
		moveReserve       bool
	}{
		{name: "ordinary relay on the only carrier", firstPort: 9002, moveReserve: true},
		{name: "interactive relay stays protected", firstPort: 9001},
		{name: "ordinary relay borrows a carrier already serving interactive traffic", firstPort: 9001, borrowDuringRelay: true, moveReserve: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newBalancedMuxLocalQueue(4)
			q.interactive = &muxInteractiveQueue{port: 9001}
			original, fresh := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
			q.wait(original)
			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: tc.firstPort}, timeCreated: 1}, nil) {
				t.Fatal("request on the only carrier was rejected")
			}
			takeScheduledWSMux(t, q, original, 1)
			original.slots <- struct{}{} // the earlier relay and the next opener
			q.wait(original)
			if tc.borrowDuringRelay {
				if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 2}, nil) {
					t.Fatal("ordinary request was rejected on the only carrier")
				}
				takeScheduledWSMux(t, q, original, 2)
				original.slots <- struct{}{} // both relays and the next opener
				q.wait(original)
			}
			if tc.moveReserve {
				original.bulkStreams.Store(1)
			}
			q.wait(fresh)
			reserved, ordinary := original, fresh
			if tc.moveReserve {
				reserved, ordinary = fresh, original
			}
			if q.interactive.reserved != reserved {
				t.Fatal("interactive reservation did not match the live relays")
			}

			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9001}, timeCreated: 3}, nil) {
				t.Fatal("interactive request was rejected")
			}
			takeScheduledWSMux(t, q, reserved, 3)
			q.wait(reserved)
			if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 4}, nil) {
				t.Fatal("ordinary request was rejected")
			}
			takeScheduledWSMux(t, q, ordinary, 4)
		})
	}
}

func TestWSSMuxInteractiveQueueAdmitsBothClassesAtItsSmallestSize(t *testing.T) {
	t.Setenv("BP_WSSMUX_INTERACTIVE_PORT", "9001")
	t.Setenv("BP_WSSMUX_DRAIN_PEERS", "")
	synctest.Test(t, func(t *testing.T) {
		server := NewWSMuxServer(t.Context(), &WsMuxConfig{Mode: config.WSSMUX, ChannelSize: 1, MuxCon: 1}, silentLogger())
		q := server.newGen(t.Context()).localChannel
		reserved, ordinary := wsMuxWaiter(0, nil), wsMuxWaiter(0, nil)
		q.wait(reserved)
		q.wait(ordinary)
		q.unwait(ordinary) // the ordinary carrier is live but cannot open another stream
		if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 1}, nil) {
			t.Fatal("ordinary request was rejected")
		}
		if !q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9001}, timeCreated: 2}, nil) {
			t.Fatal("the ordinary request kept the idle reserve from serving the interactive user")
		}
		if q.push(LocalTCPConn{conn: wsMuxEntryConn{port: 9002}, timeCreated: 3}, nil) {
			t.Fatal("the ordinary class accepted another user beyond its queue limit")
		}
		synctest.Wait()
		takeScheduledWSMux(t, q, reserved, 2)
		q.wait(ordinary)
		synctest.Wait()
		takeScheduledWSMux(t, q, ordinary, 1)
	})
}
