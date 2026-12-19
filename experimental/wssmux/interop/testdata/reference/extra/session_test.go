package smux

import (
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestS2CreditEdge(t *testing.T) {
	for _, r := range []struct{ free, limit, want int }{{524287, 524288, 262144}, {524288, 524288, 524288}, {524289, 524288, 524288}, {524288, 65536, 65536}} {
		sess := wssMuxCreditSession()
		sess.config.MaxReceiveBuffer = 1048576
		sess.config.MaxStreamBuffer = r.limit
		sess.ordinaryWSSMux = true
		s := newStream(3, 32752, sess)
		if r.limit >= 262144 {
			atomic.StoreInt32(&sess.bucket, 1)
			drainCreditBytes(t, s, 256)
			if len(sess.shaper) != 0 {
				t.Fatal("grant before threshold")
			}
		}
		atomic.StoreInt32(&sess.bucket, int32(r.free))
		drainCreditBytes(t, s, 1)
		used := uint32(257)
		if r.limit < 262144 {
			used = 1
		}
		checkUpdate(t, s, used, uint32(r.want))
		if atomic.LoadInt32(&sess.bucket) != int32(r.free+1) {
			t.Fatal("wrong restitution")
		}
	}
}
func TestS2Rotation(t *testing.T) {
	q := NewShaperQueue()
	q.joinAfterRound = true
	data := make([]byte, 64)
	for id := uint32(1); id < 16; id += 2 {
		for turn := uint32(1); turn <= 64; turn++ {
			q.Push(writeRequest{frame: Frame{2, cmdPSH, id, data}, seq: turn, class: CLSDATA})
		}
	}
	for turn := uint32(1); turn <= 64; turn++ {
		ids := map[uint32]bool{}
		for range 8 {
			r, ok := q.Pop()
			if !ok || ids[r.frame.sid] || r.seq != turn {
				t.Fatal("missing or repeated turn", turn, r.frame.sid, r.seq)
			}
			ids[r.frame.sid] = true
		}
	}
	if !q.IsEmpty() {
		t.Fatal("stale requests")
	}
}
func TestS2Exhaustion(t *testing.T) {
	s := &Session{nextStreamID: 0xfffffffd}
	if id, ok := s.allocStreamID(); !ok || id != 0xffffffff {
		t.Fatal("last odd ID")
	}
	for range 2 {
		if _, ok := s.allocStreamID(); ok {
			t.Fatal("ID reuse")
		}
	}
}

// Inspect the protected map directly after shutdown. The public NumStreams
// deliberately returns zero for closed sessions, even with a retained tail.
func TestS2Registry(t *testing.T) {
	for _, retain := range []bool{false, true} {
		a, b := net.Pipe()
		cfg := DefaultConfig()
		cfg.Version = 2
		cfg.KeepAliveDisabled = true
		left, err := Client(a, cfg)
		if err != nil {
			t.Fatal(err)
		}
		right, err := Server(b, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer left.Close()
		defer right.Close()
		x, err := left.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		y, err := right.AcceptStream()
		if err != nil {
			t.Fatal(err)
		}
		if retain {
			y.PreserveCompletedReads()
		}
		if _, err := x.Write([]byte("tail")); err != nil {
			t.Fatal(err)
		}
		if err := x.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-y.chFinEvent:
		case <-time.After(3 * time.Second):
			t.Fatal("no FIN")
		}
		if err := right.Close(); err != nil {
			t.Fatal(err)
		}
		count := func() int { right.streamLock.Lock(); defer right.streamLock.Unlock(); return len(right.streams) }
		if retain {
			if count() != 1 {
				t.Fatal("lost drain owner")
			}
			buf, err := io.ReadAll(y)
			if err != nil || string(buf) != "tail" {
				t.Fatal("retained tail", err)
			}
		} else if count() != 0 {
			t.Fatal("retained forced stream")
		}
		y.Close()
		left.Close()
		if u, _ := right.ReceiveBufferUsage(); count() != 0 || u != 0 {
			t.Fatal("unreclaimed tail")
		}
	}
}
