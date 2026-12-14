package smux

import (
	"errors"
	"fmt"
	"io"
	"testing"
	"time"
)

// A full close must reuse a FIN already admitted by CloseWrite, even
// when the writer is still blocked or the peer has not replied yet.
func TestCloseOwnsOneFINAfterCloseWrite(t *testing.T) {
	for _, version := range []int{1, 2} {
		for _, inFlight := range []bool{false, true} {
			t.Run(fmt.Sprintf("v%d/inflight=%t", version, inFlight), func(t *testing.T) {
				cfg := DefaultConfig()
				cfg.Version = version
				sess := &Session{config: cfg, die: make(chan struct{}), shaper: make(chan writeRequest, 2), streams: make(map[uint32]*stream)}
				defer close(sess.die)
				st := newStream(3, cfg.MaxFrameSize, sess)
				sess.streams[st.id] = st
				half := make(chan error, 1)
				go func() { half <- st.CloseWrite() }()
				var fin writeRequest
				select {
				case fin = <-sess.shaper:
					if fin.frame.cmd != cmdFIN || fin.frame.sid != st.id {
						t.Fatal("expected FIN for the closing stream")
					}
				case <-time.After(time.Second):
					t.Fatal("missing initial FIN")
				}
				if !inFlight {
					fin.result <- writeResult{}
					if err := <-half; err != nil {
						t.Fatal(err)
					}
				}
				full := make(chan error, 1)
				go func() { full <- st.Close() }()
				select {
				case extra := <-sess.shaper:
					t.Fatalf("full close queued another command %d after FIN", extra.frame.cmd)
				case err := <-full:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("full close waited for a previously admitted FIN")
				}
				if inFlight {
					select {
					case err := <-half:
						if !errors.Is(err, io.ErrClosedPipe) {
							t.Fatalf("interrupted half-close returned %v", err)
						}
					case <-time.After(time.Second):
						t.Fatal("CloseWrite still waiting on the carrier after Close")
					}
					fin.result <- writeResult{}
				}
				if got := sess.NumStreams(); got != 0 {
					t.Fatalf("%d streams remain registered", got)
				}
			})
		}
	}
}

func TestCloseTakesOverBlockedFINAdmission(t *testing.T) {
	cfg := DefaultConfig()
	sess := &Session{config: cfg, die: make(chan struct{}), shaper: make(chan writeRequest), streams: make(map[uint32]*stream)}
	defer close(sess.die)
	st := newStream(3, cfg.MaxFrameSize, sess)
	sess.streams[st.id] = st

	// No receiver can accept the half-close FIN. Full close must wake
	// CloseWrite before a shaper slot becomes available.
	half := make(chan error, 1)
	go func() { half <- st.CloseWrite() }()
	<-st.chWriteClosed
	full := make(chan error, 1)
	go func() { full <- st.Close() }()
	select {
	case err := <-half:
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("interrupted half-close returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("CloseWrite did not relinquish FIN admission")
	}
	select {
	case req := <-sess.shaper:
		if req.frame.cmd != cmdFIN || req.frame.sid != st.id {
			t.Fatal("expected the full close to send FIN")
		}
		req.result <- writeResult{}
	case <-time.After(time.Second):
		t.Fatal("Close lost the unadmitted FIN")
	}
	select {
	case err := <-full:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not finish after sending FIN")
	}
}
