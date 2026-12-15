package smux

import (
	"encoding/binary"
	"io"
	"runtime"
)

const (
	maxBatchFrames = 16
	vectorLimit    = 64
	batchBytes     = 16 << 10
)

func (r *writeRequest) wireSize() int {
	if r.result == nil && r.frame.cmd == cmdUPD {
		return headerSize + szCmdUPD
	}
	return headerSize + len(r.frame.data)
}

// Take the round-robin sequence after any bounded short-write promotion.
// Never wait for more data or skip a frame just to fill the batch.
func (q *shaperQueue) takeBatch(dst []writeRequest) (int, bool) {
	return q.takeFrames(dst, batchBytes, false)
}

// When extending an individual write, stop before a SYN. Reverse openers
// may withhold it until its target arrives. Only a standalone first frame
// can exceed the remaining byte budget.
func (q *shaperQueue) takeFrames(dst []writeRequest, space int, following bool) (int, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	full := q.count.Load() >= maxShaperSize
	if q.preferShort && q.beforeNext != nil && len(dst) > 0 {
		q.promoteShort(false)
	}
	n := 0
	for n < len(dst) && q.beforeNext != nil {
		next := &q.beforeNext.next.requests[0]
		size := next.wireSize()
		if (following && next.frame.cmd == cmdSYN) || ((following || n > 0) && size > space) {
			break
		}
		dst[n], _, _ = q.popLocked()
		n++
		space -= size
	}
	return n, full && n != 0
}

type queuedFrameWriter interface {
	frameBatchWriter
	QueuedFrameLimit() int
}

type queuedFrames struct {
	headers  [maxBatchFrames][headerSize + szCmdUPD]byte
	parts    [2 * maxBatchFrames][]byte
	requests [maxBatchFrames]writeRequest
}

// Keep the regular sender's payload accounting and round-robin order.
// These small frames never need owned storage or bulk splitting.
func (s *Session) writeQueued(w queuedFrameWriter, batch *queuedFrames, first writeRequest, space int) error {
	batch.requests[0] = first
	extra, full := s.sq.takeFrames(batch.requests[1:], space, true)
	// The shaper may have filled again after the first pop.
	if full {
		s.notifyShaperConsumed()
	}
	return s.writeFrameParts(w, batch.headers[:], batch.parts[:], batch.requests[:1+extra])
}

// The sender owns the scratch space and all dequeued payloads until Write
// completes. A short write is terminal, including for the last partial frame.
func (s *Session) writeBatch(buf []byte, requests []writeRequest) error {
	used := 0
	for i := range requests {
		r := &requests[i]
		size := r.wireSize()
		b := buf[used : used+size]
		b[0], b[1] = r.frame.ver, r.frame.cmd
		binary.LittleEndian.PutUint16(b[2:], uint16(size-headerSize))
		binary.LittleEndian.PutUint32(b[4:], r.frame.sid)
		if r.result == nil && r.frame.cmd == cmdUPD {
			binary.LittleEndian.PutUint32(b[headerSize:], r.consumed)
			binary.LittleEndian.PutUint32(b[headerSize+4:], r.window)
		} else {
			copy(b[headerSize:], r.frame.data)
		}
		used += size
	}
	written, err := s.conn.Write(buf[:used])
	return s.finishBatch(requests, used, written, err)
}

func (s *Session) finishBatch(requests []writeRequest, used, written int, err error) error {
	if written != used && err == nil {
		err = io.ErrShortWrite
	}
	for i := range requests {
		r := &requests[i]
		size := r.wireSize()
		s.releaseWritePayload(r.payload, r.frame.sid)
		if r.result != nil {
			n := min(max(written-headerSize, 0), size-headerSize)
			r.result <- writeResult{n: n, err: err}
		}
		written -= size
		*r = writeRequest{}
	}
	return err
}

// Only a frame-aware writer may consume these alternating header/body pairs.
// It must consume the entire vector synchronously before returning.
type frameBatchWriter interface{ WriteFrameBatch([][]byte) (int, error) }

// An ownedFrameWriter may prepend headers into the first FrameHeadroom
// bytes and mutate the remaining payload in place. It must not retain
// either slice. The returned count includes the smux header only once.
type ownedFrameWriter interface {
	WriteOwnedFrame(header, storage []byte) (int, error)
}

// A pair writer accepts an additional header and its short payload at
// the end of storage. Both frames belong to the same admitted request.
// The header slices are immutable and the count includes both headers.
type ownedPairWriter interface {
	WriteOwnedPair(first, tail, storage []byte) (int, error)
}

func (r *writeRequest) owned() bool {
	return r.payload != nil && len(*r.payload) == len(r.frame.data)+FrameHeadroom
}

type frameVectors struct {
	headers [vectorLimit][headerSize + szCmdUPD]byte
	parts   [2 * vectorLimit][]byte
}

// Insert a second header in spare private storage. The suffix is a short
// tail for batch writers or up to one more full frame for LAN transfers.
func (s *Session) writePair(w ownedPairWriter, r *writeRequest, firstHeader, tailHeader []byte) error {
	first := s.config.MaxFrameSize
	tail := len(r.frame.data) - first
	binary.LittleEndian.PutUint16(firstHeader[2:], uint16(first))
	copy(tailHeader, firstHeader)
	binary.LittleEndian.PutUint16(tailHeader[2:], uint16(tail))
	end := len(*r.payload) + headerSize
	storage := (*r.payload)[:end:end]
	off := FrameHeadroom + first
	copy(storage[off+headerSize:], storage[off:off+tail])
	copy(storage[off:], tailHeader)
	n, err := w.WriteOwnedPair(firstHeader, tailHeader, storage)
	if err == nil && n != first+tail+2*headerSize {
		err = io.ErrShortWrite
	}
	// Credit only the payload from each complete or partial frame.
	count := min(first, max(n-headerSize, 0)) + min(tail, max(n-first-2*headerSize, 0))
	s.releaseWritePayload(r.payload, r.frame.sid)
	r.result <- writeResult{n: count, err: err}
	*r = writeRequest{}
	return err
}

// A bulk write consumes one scheduler turn. Keep the individual PSH
// frames aligned to the configured size so the receiver can start
// processing the first piece while the remaining pieces are sent.
func (s *Session) writeBulk(w frameBatchWriter, v *frameVectors, r *writeRequest) error {
	data := r.frame.data
	h := v.headers[0][:headerSize:headerSize]
	h[0], h[1] = r.frame.ver, cmdPSH
	binary.LittleEndian.PutUint32(h[4:], r.frame.sid)
	const shortTail = 256
	tail := len(data) - s.config.MaxFrameSize
	if tail > 0 && tail <= shortTail && tail <= s.config.MaxFrameSize && r.owned() && cap(*r.payload)-len(*r.payload) >= headerSize {
		if pair, ok := w.(ownedPairWriter); ok {
			return s.writePair(pair, r, h, v.headers[1][:headerSize:headerSize])
		}
	}
	count := 0
	var err error
	for len(data) > 0 {
		size := min(len(data), s.config.MaxFrameSize)
		binary.LittleEndian.PutUint16(h[2:], uint16(size))
		v.parts[0], v.parts[1] = h, data[:size:size]
		var n int
		if r.owned() {
			// The previous piece has been consumed synchronously. Its tail
			// now provides the prefix without touching the next piece.
			start := len(r.frame.data) - len(data)
			end := start + FrameHeadroom + size
			n, err = w.(ownedFrameWriter).WriteOwnedFrame(h, (*r.payload)[start:end:end])
		} else {
			n, err = w.WriteFrameBatch(v.parts[:2])
		}
		count += min(max(n-headerSize, 0), size)
		if n != size+headerSize && err == nil {
			err = io.ErrShortWrite
		}
		if err != nil {
			break
		}
		data = data[size:]
	}
	clear(v.parts[:2])
	s.releaseWritePayload(r.payload, r.frame.sid)
	r.result <- writeResult{n: count, err: err}
	*r = writeRequest{}
	return err
}

func (s *Session) writeVectors(w frameBatchWriter, v *frameVectors, requests []writeRequest) error {
	if len(requests) == 1 && requests[0].frame.cmd == cmdPSH && s.config.MaxFrameSize > 0 {
		r := &requests[0]
		split := len(r.frame.data) > batchBytes && s.config.MaxFrameSize >= batchBytes/2 && len(r.frame.data) > s.config.MaxFrameSize
		if split || r.owned() {
			return s.writeBulk(w, v, r)
		}
	}
	return s.writeFrameParts(w, v.headers[:], v.parts[:], requests)
}

// Regular and framed senders share the encoding but have different batch limits.
func (s *Session) writeFrameParts(w frameBatchWriter, headers [][headerSize + szCmdUPD]byte, parts [][]byte, requests []writeRequest) error {
	used := 0
	for i := range requests {
		r := &requests[i]
		h := headers[i][:]
		size := r.wireSize()
		h[0], h[1] = r.frame.ver, r.frame.cmd
		binary.LittleEndian.PutUint16(h[2:], uint16(size-headerSize))
		binary.LittleEndian.PutUint32(h[4:], r.frame.sid)
		body := r.frame.data
		if r.result == nil && r.frame.cmd == cmdUPD {
			body = h[headerSize:]
			binary.LittleEndian.PutUint32(body, r.consumed)
			binary.LittleEndian.PutUint32(body[4:], r.window)
		}
		parts[2*i], parts[2*i+1] = h[:headerSize:headerSize], body
		used += size
	}
	parts = parts[:2*len(requests)]
	written, err := w.WriteFrameBatch(parts)
	clear(parts)
	return s.finishBatch(requests, used, written, err)
}

// When the queue was empty, one tiny PSH per stream is already a fair
// turn. On a repeated ID, hash collision, control or larger frame, return
// the entire prefix to the normal scheduler, including the last request.
// Only the sender reads shaper. It never waits for a new admission here.
func (s *Session) tinyBatch(first writeRequest, dst []writeRequest) int {
	var seen [32]uint64
	n := min(len(dst), batchBytes/(headerSize+smallFrameLimit), 1+len(s.shaper))
	r := first
	for i := 0; i < n; i++ {
		if i > 0 {
			r = <-s.shaper
		}
		dst[i] = r
		slot := (r.frame.sid >> 1) % (64 * uint32(len(seen)))
		mask := uint64(1) << (slot % 64)
		if r.frame.cmd != cmdPSH || len(r.frame.data) > smallFrameLimit || seen[slot/64]&mask != 0 {
			for j := 0; j <= i; j++ {
				s.sq.pushLocked(dst[j])
			}
			clear(dst[:i+1])
			return 0
		}
		seen[slot/64] |= mask
	}
	return n
}

// directBatch is called only by the sole sender with an empty scheduler.
// A prefix with one data frame per stream is already in round-robin order.
// Bound the lookahead by the first size, but validate every actual length.
// Any ambiguity hands the entire consumed prefix back to the scheduler.
func (s *Session) directBatch(first writeRequest, dst []writeRequest) int {
	n := min(16, len(dst), 1+len(s.shaper), batchBytes/first.wireSize())
	var seen uint64
	left := batchBytes
	r := first
	for i := 0; i < n; i++ {
		if i != 0 {
			r = <-s.shaper
		}
		dst[i] = r
		bit := uint64(1) << ((r.frame.sid >> 1) & 63)
		left -= r.wireSize()
		if r.frame.cmd != cmdPSH || left < 0 || seen&bit != 0 {
			for j := 0; j <= i; j++ {
				s.sq.pushLocked(dst[j])
			}
			clear(dst[:i+1])
			return 0
		}
		seen |= bit
	}
	return n
}

// growFrameQueue runs only on the sole framed sender. Admissions hold the
// read side of writeReqLock until their send completes. A blocking Lock
// could deadlock against a writer waiting for this goroutine to drain a
// full channel. On contention, continue sending and retry next turn.
func (s *Session) growFrameQueue() bool {
	if !s.writeReqLock.TryLock() {
		return false
	}
	defer s.writeReqLock.Unlock()
	if s.IsClosed() {
		return false
	}
	// The sender is the only reader, all producers are excluded and
	// finishShaper has not yet run. Transfer ownership in FIFO order.
	next := make(chan writeRequest, smallFrameSlots+maxWritePayloads)
	for len(s.shaper) != 0 {
		next <- <-s.shaper
	}
	s.shaper = next
	return true
}

// A scheduler handoff can let other runnable writers share one TLS record.
// Never yield for a lone stream, a control frame, a full batch or bulk data.
func (s *Session) yieldForBatch(r writeRequest) bool {
	if !s.config.YieldForBatch || (s.config.DelayedWrites != nil && s.config.DelayedWrites.Load()) || s.config.Version != 2 || r.frame.cmd != cmdPSH ||
		len(r.frame.data) <= smallFrameLimit || r.wireSize() > batchBytes/2 || len(s.shaper) != 0 {
		return false
	}
	// The paced screen showed a CPU regression with only two streams
	// per carrier. Keep this opt-in path out of high fan-out sessions.
	n := s.fanout.Load()
	return n >= 8 && n <= 16
}

// A single owner can schedule and send without waking another goroutine.
func (s *Session) sendFramed(w frameBatchWriter) {
	defer s.finishShaper()
	var v frameVectors
	var reqs [vectorLimit]writeRequest
	// This goroutine owns the queue up to finishShaper. Close waits
	// for chShaperDone before draining any remaining admissions.
	q := s.sq
	q.preferShort = s.config.PreferShortWrites && s.config.Version == 2
	direct := s.config.DirectBatch && s.config.Version == 2
	adaptive := s.config.DelayedWrites
	if s.config.Version != 2 {
		adaptive = nil
	}
	compact := s.config.CompactWrites && s.config.Version == 2 && len(s.stripes) != 0
	for {
		select {
		case <-s.die:
			return
		default:
		}
		// A high-fan-out carrier can have one data producer per stream.
		// Restore its original queue once, without shrinking on churn.
		if compact && s.fanout.Load() >= maxShaperSize && s.growFrameQueue() {
			compact = false
		}
		if q.Len() == 0 {
			select {
			case <-s.die:
				return
			case r := <-s.shaper:
				if s.yieldForBatch(r) {
					runtime.Gosched()
				}
				// Give ready producers one scheduling turn on a busy carrier.
				// Never sleep, spin or wait for a second request.
				if q.preferShort && r.frame.cmd == cmdPSH && len(r.frame.data) <= smallFrameLimit && s.fanout.Load() >= 256 {
					if len(s.shaper) < 4 {
						runtime.Gosched()
					}
					if n := s.tinyBatch(r, reqs[:]); n > 0 {
						if err := s.writeVectors(w, &v, reqs[:n]); err != nil {
							s.notifyWriteError(err)
							return
						}
						continue
					}
				} else if len(s.shaper) == 0 {
					reqs[0] = r
					if err := s.writeVectors(w, &v, reqs[:1]); err != nil {
						s.notifyWriteError(err)
						return
					}
					continue
				} else if (direct || (adaptive != nil && adaptive.Load())) && r.frame.cmd == cmdPSH && len(r.frame.data) > smallFrameLimit && r.wireSize() <= batchBytes/2 {
					if n := s.directBatch(r, reqs[:]); n > 0 {
						if err := s.writeVectors(w, &v, reqs[:n]); err != nil {
							s.notifyWriteError(err)
							return
						}
						continue
					}
				} else {
					q.pushLocked(r)
				}
			}
		}
		for range min(len(s.shaper), vectorLimit, maxShaperSize-q.Len()) {
			q.pushLocked(<-s.shaper)
		}
		size := min(vectorLimit, max(maxBatchFrames, q.Len()/2))
		n, _ := q.takeBatch(reqs[:size])
		if err := s.writeVectors(w, &v, reqs[:n]); err != nil {
			s.notifyWriteError(err)
			return
		}
	}
}

func (s *Session) sendBatches() {
	if s.payloadSlots != nil {
		s.sendFramed(s.conn.(frameBatchWriter))
		return
	}
	buf := make([]byte, max(batchBytes, s.config.MaxFrameSize+headerSize))
	requests := make([]writeRequest, maxBatchFrames)
	for {
		select {
		case <-s.die:
			return
		case <-s.chShaperPending:
			for {
				n, full := s.sq.takeBatch(requests)
				if full || n == 0 {
					s.notifyShaperConsumed()
				}
				if n == 0 {
					break
				}
				if err := s.writeBatch(buf, requests[:n]); err != nil {
					s.notifyWriteError(err)
					return
				}
			}
		}
	}
}
