package smux

import (
	"net"
	"sync/atomic"
	"testing"
)

// Stream 1 has a queued second turn. Inserting a new one-shot stream
// before every pop used to strand that turn behind an ever-moving tail.
func TestWSSMuxArrivalsCannotExtendRound(t *testing.T) {
	for _, promote := range []bool{false, true} {
		q := NewShaperQueue()
		q.joinAfterRound = true
		bulk := make([]byte, 32752)
		push := func(id, seq uint32, data []byte) {
			q.Push(writeRequest{frame: Frame{2, cmdPSH, id, data}, seq: seq, class: CLSDATA})
		}
		push(1, 1, bulk)
		push(1, 2, bulk)
		push(3, 3, bulk)
		first, ok, _ := q.popForSend(promote)
		if !ok || first.seq != 1 {
			t.Fatal("wrong first turn")
		}
		var found bool
		// At most one promotion can precede each of the two remaining turns.
		for seq := uint32(4); seq < 8; seq++ {
			push(2*seq+1, seq, bulk[:64])
			got, ok, _ := q.popForSend(promote)
			if !ok {
				t.Fatal("lost request")
			}
			if got.frame.sid == 1 {
				if got.seq != 2 {
					t.Fatal("reordered data")
				}
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("second turn starved, short promotion=%v", promote)
		}
		for !q.IsEmpty() {
			q.Pop()
		}
	}
}

func BenchmarkWSSMuxArrivalTurn(b *testing.B) {
	for _, fair := range []bool{false, true} {
		name := "fixed-tail"
		if fair {
			name = "after-round"
		}
		b.Run(name, func(b *testing.B) {
			q := NewShaperQueue()
			q.joinAfterRound = fair
			data := make([]byte, 32752)
			q.Push(writeRequest{frame: Frame{2, cmdPSH, 1, data}})
			q.Push(writeRequest{frame: Frame{2, cmdPSH, 1, data}, seq: 1})
			q.Push(writeRequest{frame: Frame{2, cmdPSH, 3, data}})
			q.Push(writeRequest{frame: Frame{2, cmdPSH, 5, data}})
			var turns, total int64
			b.ReportAllocs()
			for b.Loop() {
				r, _, _ := q.popForSend(true)
				turns++
				if r.frame.sid == 1 {
					total++
					r.seq += 2
				} else {
					r.frame.sid += 4
				}
				// One backlogged stream and two one-shot arrivals at all times.
				q.Push(r)
			}
			b.ReportMetric(float64(total)/float64(turns), "share")
		})
	}
}

type ordinaryWire struct{ net.Conn }

func (ordinaryWire) OrdinaryWSSMux() bool { return true }

func TestWSSMuxCreditLimits(t *testing.T) {
	for _, tc := range []struct{ version, limit, bucket, want int }{
		{1, 1 << 20, 1 << 20, 1 << 20},
		{2, 1 << 20, 1 << 20, 512 << 10},
		{2, 384 << 10, 1 << 20, 384 << 10},
		{2, 384 << 10, 384 << 10, initialPeerWindow},
		{2, 64 << 10, 1 << 20, 64 << 10},
	} {
		cfg := wssMuxCreditSession().config
		cfg.Version = tc.version
		cfg.MaxStreamBuffer = tc.limit
		cfg.MaxReceiveBuffer = tc.bucket
		cfg.KeepAliveDisabled = true
		a, b := net.Pipe()
		s, err := Client(ordinaryWire{a}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if s.config.MaxStreamBuffer != tc.want || cfg.MaxStreamBuffer != tc.limit || s.sq.joinAfterRound != (tc.version == 2) {
			t.Errorf("case %+v: session=%d shared=%d fair=%v", tc, s.config.MaxStreamBuffer, cfg.MaxStreamBuffer, s.sq.joinAfterRound)
		}
		s.Close()
		b.Close()
	}
}

func TestWSSMuxCreditPressureRecovery(t *testing.T) {
	sess := wssMuxCreditSession()
	sess.config.MaxReceiveBuffer = 4 << 20
	sess.config.MaxStreamBuffer = 2 << 20
	sess.ordinaryWSSMux = true
	sess.fanout.Store(12)
	s := newStream(3, 32752, sess)
	// Simulate other streams occupying more than half of the session.
	atomic.StoreInt32(&sess.bucket, 1<<20)
	drainCreditBytes(t, s, smallFrameLimit)
	if len(sess.shaper) != 0 {
		t.Fatal("granted credit for a greeting")
	}
	drainCreditBytes(t, s, 1)
	checkUpdate(t, s, smallFrameLimit+1, initialPeerWindow)
	atomic.StoreInt32(&sess.bucket, 3<<20)
	drainCreditBytes(t, s, initialPeerWindow/2)
	const consumed = smallFrameLimit + 1 + initialPeerWindow/2
	checkUpdate(t, s, consumed, 2<<20)
	atomic.StoreInt32(&sess.bucket, 1)
	drainCreditBytes(t, s, 1<<20)
	checkUpdate(t, s, consumed+1<<20, 2<<20)
}
