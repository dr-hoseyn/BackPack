package smux

import (
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func wssMuxCreditSession() *Session {
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.PackSmallReceiveFrames = true
	cfg.AsyncWindowUpdates = true
	return &Session{config: cfg, shaper: make(chan writeRequest, 2), die: make(chan struct{})}
}

func BenchmarkWSSMuxStreamCreate(b *testing.B) {
	sess := wssMuxCreditSession()
	b.ReportAllocs()
	for b.Loop() {
		_ = newStream(1, 32752, sess)
	}
}

func TestWSSMuxFirstCredit(t *testing.T) {
	sess := wssMuxCreditSession()
	for i := range 96 {
		st := newStream(uint32(i*2+1), 32752, sess)
		if st.writerReady.Load() {
			t.Fatal("allocated waiter before window exhaustion")
		}
		atomic.StoreUint32(&st.peerWindow, 0)
		done := make(chan error, 1)
		go func() { _, err := st.Write([]byte("x")); done <- err }()
		timeout := time.NewTimer(2 * time.Second)
		if i%3 != 0 {
			for !st.writerReady.Load() {
				select {
				case <-timeout.C:
					t.Fatal("missing waiter")
				default:
					runtime.Gosched()
				}
			}
		}
		if i%3 == 2 {
			if err := st.SetWriteDeadline(time.Unix(1, 0)); err != nil {
				t.Fatal(err)
			}
		} else {
			st.update(0, 1024)
			select {
			case req := <-sess.shaper:
				sess.releaseWritePayload(req.payload, req.frame.sid)
				req.result <- writeResult{n: 1}
			case <-timeout.C:
				t.Fatal("lost credit")
			}
		}
		select {
		case err := <-done:
			if i%3 == 2 {
				if !errors.Is(err, ErrTimeout) {
					t.Fatalf("expected deadline, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		case <-timeout.C:
			t.Fatal("blocked writer")
		}
		timeout.Stop()
	}
}
