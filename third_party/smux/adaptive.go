package smux

import (
	"sync/atomic"
	"time"
)

// Promote at most one small stream head ahead of a bulk turn. Splice
// the whole stream so FIN, data and control ordering stay with its heap.
// The displaced head goes next even under continuous small admissions.
func (q *shaperQueue) promoteShort(dataOnly bool) {
	if q.servedShort {
		q.servedShort = false
		return
	}
	prev := q.beforeNext
	first := prev.next
	if first == prev || first.requests[0].wireSize() <= batchBytes {
		return
	}
	p := first
	for range 16 {
		item := p.next
		if item == first {
			return
		}
		// The regular WSSMux sender leaves opens and window updates
		// in round-robin order, including on all-bulk transfers.
		head := &item.requests[0]
		if head.wireSize() <= headerSize+4096 && (!dataOnly ||
			(head.frame.cmd == cmdPSH && q.recentBulk&streamBit(head.frame.sid) == 0)) {
			p.next = item.next
			if q.tail == item {
				q.tail = p
			}
			if item == prev {
				prev = p
				q.beforeNext = p
			}
			item.next = first
			prev.next = item
			q.servedShort = true
			return
		}
		p = item
	}
}

func (s *stream) receiveCredit() uint32 {
	if w := s.receiveLimit.Load(); w != 0 {
		return w
	}
	return uint32(s.sess.config.MaxStreamBuffer)
}

// Batched sessions grow on fast drains. Regular WSSMux grows when the
// bucket has headroom, LAN when a single stream remains. Never revoke
// advertised bytes.
func (s *stream) advanceCredit() {
	drained := s.incr
	s.incr = 0
	w := s.receiveLimit.Load()
	if w != 0 && s.sess.payloadSlots == nil {
		if s.sess.ordinaryWSSMux {
			// A short target or greeting says little about drain speed.
			// Retry at half-window intervals if other streams are busy.
			if atomic.LoadInt32(&s.sess.bucket) >= int32(s.sess.config.MaxReceiveBuffer/2) {
				s.receiveLimit.Store(0)
			}
		} else if s.sess.fanout.Load() == 1 {
			s.receiveLimit.Store(0)
		}
		s.windowUpdateThreshold = s.receiveCredit() / 2
		return
	}
	if w != 0 && w < uint32(s.sess.config.MaxStreamBuffer) {
		// A large first read identifies a bulk transfer before a long RTT
		// can stall the next half-window. Small reads retain the v2 start.
		if s.creditAt.IsZero() && drained >= batchBytes && atomic.LoadInt32(&s.sess.bucket) >= int32(s.sess.config.MaxReceiveBuffer/2) {
			w = min(2<<20, uint32(s.sess.config.MaxStreamBuffer))
			s.receiveLimit.Store(w)
			s.windowUpdateThreshold = w / 2
		}
		s.growCredit(w, time.Now())
	}
}

func (s *stream) growCredit(w uint32, now time.Time) {
	// Half a window within about one RTT on the measured single-link path.
	// Avoid growing when other streams occupy most of the receive budget.
	if !s.creditAt.IsZero() && now.Sub(s.creditAt) <= 100*time.Millisecond &&
		atomic.LoadInt32(&s.sess.bucket) >= int32(s.sess.config.MaxReceiveBuffer/2) {
		w = min(w*2, uint32(s.sess.config.MaxStreamBuffer))
		s.receiveLimit.Store(w)
		s.windowUpdateThreshold = w / 2
	}
	s.creditAt = now
}
