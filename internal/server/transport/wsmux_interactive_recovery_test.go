package transport

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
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
