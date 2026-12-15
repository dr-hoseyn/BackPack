package smux

import (
	"errors"
	"io"
	"testing"
	"time"
)

func lanCreditFixture(limit int, shared bool) *stream {
	sess := wssMuxCreditSession()
	sess.config.MaxStreamBuffer = limit
	sess.config.GrowReceiveWindow = true
	sess.fanout.Store(1)
	if shared {
		sess.fanout.Store(2)
	}
	return newStream(3, 32752, sess)
}

func drainCreditBytes(t *testing.T, s *stream, count int) {
	t.Helper()
	buf := make([]byte, 32752)
	for count > 0 {
		n := min(count, len(buf))
		s.pushBytes(defaultAllocator.Get(n))
		if _, err := io.ReadFull(s, buf[:n]); err != nil {
			t.Fatal(err)
		}
		count -= n
	}
}

func checkUpdate(t *testing.T, s *stream, consumed, window uint32) {
	t.Helper()
	if len(s.sess.shaper) != 1 {
		t.Fatalf("expected one credit update at %d, got %d", consumed, len(s.sess.shaper))
	}
	r := <-s.sess.shaper
	if r.frame.cmd != cmdUPD || r.consumed != consumed || r.window != window {
		t.Fatalf("got consumed=%d window=%d, want %d %d", r.consumed, r.window, consumed, window)
	}
}

func TestWSSMuxLANInitialCredit(t *testing.T) {
	for _, tc := range []struct {
		name                string
		limit               int
		packed, batch, grow bool
	}{
		{"smaller", initialPeerWindow / 2, true, false, true},
		{"ordinary", 2 * initialPeerWindow, true, false, false},
		{"generic", 2 * initialPeerWindow, false, false, true},
		{"batch", 2 * initialPeerWindow, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess := wssMuxCreditSession()
			sess.config.MaxStreamBuffer = tc.limit
			sess.config.GrowReceiveWindow = tc.grow
			sess.config.PackSmallReceiveFrames = tc.packed
			sess.config.BatchWrites = tc.batch
			s := newStream(3, 32752, sess)
			drainCreditBytes(t, s, 1)
			checkUpdate(t, s, 1, uint32(tc.limit))
		})
	}
}

func TestWSSMuxLANSynchronousCredit(t *testing.T) {
	sess := wssMuxCreditSession()
	sess.config.AsyncWindowUpdates = false
	sess.config.GrowReceiveWindow = true
	sess.config.MaxStreamBuffer = 2 * initialPeerWindow
	s := newStream(3, 32752, sess)
	s.bufferLock.Lock()
	defer s.bufferLock.Unlock()
	if n, notify := s.accountRead(1); n != 1 || !notify || s.receiveCredit() != 2*initialPeerWindow {
		t.Fatal("synchronous first-read update changed")
	}
}

func TestWSSMuxLANThresholdAndGrowth(t *testing.T) {
	const limit = 2 * initialPeerWindow
	for _, writeTo := range []bool{false, true} {
		s := lanCreditFixture(limit, true)
		drainCreditBytes(t, s, 1)
		drainCreditBytes(t, s, smallFrameLimit-1)
		if len(s.sess.shaper) != 0 || s.receiveCredit() != initialPeerWindow {
			t.Fatal("unnecessary update for a small request")
		}
		s.pushBytes(defaultAllocator.Get(1))
		if writeTo {
			if err := s.SetReadDeadline(time.Unix(1, 0)); err != nil {
				t.Fatal(err)
			}
			if n, err := s.WriteTo(io.Discard); n != 1 || !errors.Is(err, ErrTimeout) {
				t.Fatal(n, err)
			}
			if err := s.SetReadDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
		} else if _, err := s.ReadCoalesced(make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		const first = smallFrameLimit + 1
		checkUpdate(t, s, first, initialPeerWindow)
		s.sess.fanout.Store(1)
		drainCreditBytes(t, s, initialPeerWindow/2-1)
		if len(s.sess.shaper) != 0 {
			t.Fatal("early update")
		}
		drainCreditBytes(t, s, 1)
		checkUpdate(t, s, first+initialPeerWindow/2, limit)
		s.sess.fanout.Store(3)
		drainCreditBytes(t, s, limit/2)
		checkUpdate(t, s, first+initialPeerWindow/2+limit/2, limit)
	}
}

func TestWSSMuxLANSoloAndLimits(t *testing.T) {
	for _, limit := range []int{initialPeerWindow, initialPeerWindow + 1, 2 * initialPeerWindow} {
		s := lanCreditFixture(limit, false)
		drainCreditBytes(t, s, 32752)
		checkUpdate(t, s, 32752, uint32(limit))
		s.numRead = ^uint32(0) - uint32(limit/2) + 1
		drainCreditBytes(t, s, limit/2)
		checkUpdate(t, s, 0, uint32(limit))
	}
}
