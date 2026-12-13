package smux

import (
	"encoding/binary"
	"io"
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

// Take the same round-robin sequence as Pop. Never wait for more data or
// skip the next scheduled stream to fit a smaller request. A single large
// frame can always make progress.
func (q *shaperQueue) takeBatch(dst []writeRequest) (int, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	full := q.count.Load() >= maxShaperSize
	n, space := 0, batchBytes
	for n < len(dst) && q.beforeNext != nil {
		size := q.beforeNext.next.requests[0].wireSize()
		if n > 0 && size > space {
			break
		}
		dst[n], _, _ = q.popLocked()
		n++
		space -= size
	}
	return n, full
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
			binary.LittleEndian.PutUint32(b[headerSize+4:], uint32(s.config.MaxStreamBuffer))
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

type frameVectors struct {
	headers [vectorLimit][headerSize + szCmdUPD]byte
	parts   [2 * vectorLimit][]byte
}

func (s *Session) writeVectors(w frameBatchWriter, v *frameVectors, requests []writeRequest) error {
	used := 0
	for i := range requests {
		r := &requests[i]
		h := v.headers[i][:]
		size := r.wireSize()
		h[0], h[1] = r.frame.ver, r.frame.cmd
		binary.LittleEndian.PutUint16(h[2:], uint16(size-headerSize))
		binary.LittleEndian.PutUint32(h[4:], r.frame.sid)
		body := r.frame.data
		if r.result == nil && r.frame.cmd == cmdUPD {
			body = h[headerSize:]
			binary.LittleEndian.PutUint32(body, r.consumed)
			binary.LittleEndian.PutUint32(body[4:], uint32(s.config.MaxStreamBuffer))
		}
		v.parts[2*i], v.parts[2*i+1] = h[:headerSize:headerSize], body
		used += size
	}
	parts := v.parts[:2*len(requests)]
	written, err := w.WriteFrameBatch(parts)
	clear(parts)
	return s.finishBatch(requests, used, written, err)
}

func (s *Session) sendBatches() {
	// Fixed per-session scratch. The largest possible frame is a uint16
	// payload plus its header. Ordinary sessions only need one record.
	var buf []byte
	var vectors *frameVectors
	w, ok := s.conn.(frameBatchWriter)
	if ok {
		vectors = new(frameVectors)
	} else {
		buf = make([]byte, max(batchBytes, s.config.MaxFrameSize+headerSize))
	}
	limit := maxBatchFrames
	if s.payloadSlots != nil {
		limit = vectorLimit
	}
	requests := make([]writeRequest, limit)
	for {
		select {
		case <-s.die:
			return
		case <-s.chShaperPending:
			for {
				// Grow only when there is already a backlog. Leave at least
				// one more batch for the next turn under sustained load.
				size := maxBatchFrames
				if s.payloadSlots != nil {
					size = min(vectorLimit, max(maxBatchFrames, s.sq.Len()/2))
				}
				n, full := s.sq.takeBatch(requests[:size])
				if full || n == 0 {
					s.notifyShaperConsumed()
				}
				if n == 0 {
					break
				}
				var err error
				if vectors != nil {
					err = s.writeVectors(w, vectors, requests[:n])
				} else {
					err = s.writeBatch(buf, requests[:n])
				}
				if err != nil {
					s.notifyWriteError(err)
					return
				}
			}
		}
	}
}
