package smux

import (
	"errors"
	"io"
	"testing"
	"time"
)

func stripedTestSession() *Session {
	return &Session{
		config: DefaultConfig(), payloadSlots: make(chan struct{}, maxWritePayloads),
		stripes: newIOStripes(), die: make(chan struct{}),
		chSocketReadError: make(chan struct{}), chSocketWriteError: make(chan struct{}),
		chProtoError: make(chan struct{}), shaper: make(chan writeRequest, 2*ioStripes),
		sq: NewShaperQueue(),
	}
}

func TestHybridStripeBudgetAndDrain(t *testing.T) {
	s := stripedTestSession()
	var small, large int
	for i := range s.stripes {
		id := uint32(1 + 2*i)
		group := s.stripe(id)
		if group != s.stripes[i] || group != s.stripe(id+2*ioStripes) {
			t.Fatal("wrong stripe", id)
		}
		small += cap(group.small)
		large += cap(group.slots)
		for _, n := range []int{smallFrameLimit, smallFrameLimit + 1} {
			f := Frame{sid: id, cmd: cmdPSH, data: make([]byte, n)}
			if _, err := queueWriteFrame[struct{}](s, f, nil, CLSDATA, writeCancellation{}); err != nil {
				t.Fatal(err)
			}
		}
		if len(group.small) != 1 || len(group.slots) != 1 {
			t.Fatal("wrong payload class", id)
		}
	}
	if small != smallFrameSlots || large > maxWritePayloads || large < maxWritePayloads-1 {
		t.Fatal(small, large)
	}
	for range ioStripes {
		s.sq.Push(<-s.shaper)
	}
	s.discardPendingWrites(io.ErrClosedPipe)
	for _, group := range s.stripes {
		if len(group.small)+len(group.slots) != 0 {
			t.Fatal("admissions leaked")
		}
	}
}

func TestHybridStripeSaturation(t *testing.T) {
	s := stripedTestSession()
	g := s.stripe(1)
	for range cap(g.small) {
		g.small <- struct{}{}
	}
	timeout := make(chan struct{})
	close(timeout)
	if err := reserveWritePayload(s, 1, 1, timeout, nil); err != ErrTimeout {
		t.Fatal(err)
	}
	if err := reserveWritePayload[struct{}](s, 1, 1, nil, timeout); err != io.ErrClosedPipe {
		t.Fatal(err)
	}
	for _, f := range []Frame{{sid: 3, data: make([]byte, 1)}, {sid: 1, data: make([]byte, smallFrameLimit+1)}} {
		if err := reserveWritePayload(s, f.sid, len(f.data), time.After(time.Second), nil); err != nil {
			t.Fatal(err)
		}
		s.releaseWritePayload(defaultAllocator.Get(len(f.data)), f.sid)
	}
	s.notifyWriteError(io.ErrUnexpectedEOF)
	if err := reserveWritePayload(s, 1, 1, time.After(time.Second), nil); err != io.ErrUnexpectedEOF {
		t.Fatal(err)
	}
}

func TestHybridStripeTerminalWakeups(t *testing.T) {
	for _, tc := range []struct {
		name string
		read bool
		fire func(*Session)
		want error
	}{
		{"read", true, func(s *Session) { s.notifyReadError(io.ErrUnexpectedEOF) }, io.ErrUnexpectedEOF},
		{"protocol", true, func(s *Session) { s.notifyProtoError(ErrInvalidProtocol) }, ErrInvalidProtocol},
		{"write", false, func(s *Session) { s.notifyWriteError(io.ErrUnexpectedEOF) }, io.ErrUnexpectedEOF},
		{"shutdown", false, func(s *Session) { s.beginClose() }, io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := stripedTestSession()
			results := make(chan error, ioStripes)
			for i := range s.stripes {
				id := uint32(2 * (i + 1))
				go func() {
					if tc.read {
						results <- newStream(id, 1024, s).waitRead()
						return
					}
					_, err := waitWriteFrame[struct{}](s, id, nil, nil, 0, writeCancellation{})
					results <- err
				}()
			}
			tc.fire(s)
			tc.fire(s)
			timeout := time.After(3 * time.Second)
			for range s.stripes {
				select {
				case err := <-results:
					if !errors.Is(err, tc.want) {
						t.Fatal(err)
					}
				case <-timeout:
					t.Fatal("blocked waiter")
				}
			}
		})
	}
}
