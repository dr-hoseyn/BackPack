// MIT License
//
// Copyright (c) 2016-2017 xtaci
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package smux

import (
	"encoding/binary"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/transport/v5/deadline"
)

// Stream is a wrapper around stream that exposes the public API.
type Stream struct {
	*stream
}

// Stream implements net.Conn
type stream struct {
	id   uint32 // Stream identifier
	sess *Session

	bufferRing bufferRing // ring buffer for ordered incoming data

	bufferLock sync.Mutex // Mutex to protect access to buffers
	frameSize  int        // Maximum frame size for the stream

	// wakeup channels
	chReaderWakeup chan struct{}
	chWriterWakeup chan struct{}

	// stream closing
	die            chan struct{}
	dieOnce        sync.Once
	forcedClose    atomic.Uint32 // Set when Close or Session.Close aborts the stream.
	chWriteAborted chan struct{} // Explicit stream Close interrupts admitted writes.
	abortWriteOnce sync.Once

	v2WriteLock sync.Mutex // Serializes v2 window reservations between writers.
	dataWriteMu sync.Mutex // Orders data admission before the local FIN.

	// to handle FIN event(i.e. EOF from remote)
	chFinEvent   chan struct{}
	finEventOnce sync.Once // Ensures chFinEvent is closed only once

	// half-close support
	chWriteClosed        chan struct{}
	writeClosedOnce      sync.Once   // Ensures chWriteClosed is closed only once
	writerReady          atomic.Bool // publishes a lazily created v2 wakeup channel
	finAwaitingAdmission atomic.Bool // The write side is closed but FIN has not queued.
	preservePeerTail     atomic.Bool

	// read/write deadline
	readDeadline, writeDeadline *deadline.Deadline

	// v2 stream fields(flow control)
	numRead             uint32        // count num of bytes read
	numWritten          atomic.Uint32 // count num of bytes written
	incr                uint32        // bytes sent since last window update
	windowUpdatePending atomic.Bool   // a deferred receive-credit update needs retrying

	// UPD command
	peerConsumed          atomic.Uint32 // num of bytes the peer has consumed
	peerWindow            uint32        // peer window, initialized to 256KB, updated by peer
	windowUpdateThreshold uint32        // protected by bufferLock
	receiveLimit          atomic.Uint32 // zero selects the configured constant
	creditAt              time.Time     // protected by bufferLock
}

type bufferRing struct {
	bufs   []*[]byte
	head   int
	tail   int
	size   int
	offset int // only the head can be partially consumed
	mask   int // bitmask for fast modulo when capacity is power of 2
}

const defaultBufferRingCapacity = 8

// newBufferRing creates an empty ring with power-of-two capacity.
func newBufferRing(capacity int) bufferRing {
	if capacity < 1 {
		capacity = 1
	}
	// Round up to a power of two so ring indices can use a bitmask.
	cap := 1
	for cap < capacity {
		cap <<= 1
	}
	return bufferRing{
		bufs: make([]*[]byte, cap),
		mask: cap - 1,
	}
}

// len returns the number of buffers currently stored in the ring.
func (r *bufferRing) len() int {
	return r.size
}

// grow doubles the ring capacity while preserving buffer order.
func (r *bufferRing) grow() {
	newCap := len(r.bufs) * 2
	newBufs := make([]*[]byte, newCap)
	for i := 0; i < r.size; i++ {
		idx := (r.head + i) & r.mask
		newBufs[i] = r.bufs[idx]
	}
	r.bufs = newBufs
	r.head = 0
	r.tail = r.size
	r.mask = newCap - 1
}

// push appends a buffer and its allocator handle to the ring.
func (r *bufferRing) push(buf *[]byte) {
	if r.bufs == nil {
		*r = newBufferRing(defaultBufferRingCapacity)
	} else if r.size == len(r.bufs) {
		r.grow()
	}
	r.bufs[r.tail] = buf
	r.tail = (r.tail + 1) & r.mask
	r.size++
}

// appendSmall packs adjacent short payloads already waiting on this stream.
// Grow only as needed and leave the head offset valid after a partial read.
func (r *bufferRing) appendSmall(buf *[]byte) bool {
	const maxSmallFrame = 64
	const maxPackedFrame = 256
	n := len(*buf)
	if r.size == 0 || n > maxSmallFrame {
		return false
	}
	tail := (r.tail - 1) & r.mask
	last := r.bufs[tail]
	total := len(*last) + n
	if total > maxPackedFrame {
		return false
	}

	if total <= cap(*last) {
		*last = append(*last, (*buf)...)
	} else {
		combined := defaultAllocator.Get(total)
		copied := copy(*combined, *last)
		copy((*combined)[copied:], *buf)
		r.bufs[tail] = combined
		defaultAllocator.Put(last)
	}
	defaultAllocator.Put(buf)
	return true
}

// pop removes and returns the oldest buffer and allocator handle.
func (r *bufferRing) pop() (buf []byte, head *[]byte, ok bool) {
	if r.size == 0 {
		return nil, nil, false
	}
	owner := r.bufs[r.head]
	data := (*owner)[r.offset:]
	r.removeFront()
	return data, owner, true
}

func (r *bufferRing) removeFront() {
	r.bufs[r.head] = nil
	r.offset = 0
	r.head = (r.head + 1) & r.mask
	r.size--
	if r.size == 0 {
		r.tail = r.head
		r.shrinkIfEmpty()
	}
}

// shrinkIfEmpty restores the default capacity after a large ring is drained.
func (r *bufferRing) shrinkIfEmpty() {
	if r.size == 0 && len(r.bufs) > defaultBufferRingCapacity {
		*r = newBufferRing(defaultBufferRingCapacity)
	}
}

// consumeFront copies data from the front buffer into b and recycles the buffer
// when fully consumed. It returns the number of bytes copied and the recycled
// buffer, if any.
func (r *bufferRing) consumeFront(b []byte) (n int, recycled *[]byte) {
	if r.size == 0 {
		return 0, nil
	}
	owner := r.bufs[r.head]
	n = copy(b, (*owner)[r.offset:])
	r.offset += n

	// Release the allocator buffer once all of its data has been consumed.
	if r.offset == len(*owner) {
		recycled = owner
		r.removeFront()
	}
	return n, recycled
}

// consumeRead copies the first piece and, for a bulk reader with room,
// one more whole, already queued piece. The caller holds bufferLock.
func (r *bufferRing) consumeRead(b []byte, coalesce bool, updateAt int) (n int, first, second *[]byte) {
	n, first = r.consumeFront(b)
	if coalesce && n > 0 && n >= len(b)/4 && r.size > 0 {
		// Keep short queued pieces on the normal read path as well.
		next := len(*r.bufs[r.head]) - r.offset
		// If consuming the second piece would trigger a synchronous
		// window update, let the caller forward the first piece now.
		advancesUpdate := n < updateAt && next >= updateAt-n
		if next >= len(b)/4 && next <= len(b)-n && !advancesUpdate {
			var more int
			more, second = r.consumeFront(b[n:])
			n += more
		}
	}
	return
}

// newStream initializes the internal state for a stream.
func newStream(id uint32, frameSize int, sess *Session) *stream {
	s := new(stream)
	s.id = id
	s.chReaderWakeup = make(chan struct{}, 1)
	// WSSMux v2 can use the same lazy waiter as the batched sender.
	// Only writeV2 waits for credit, and it rechecks after publication.
	if sess.config.Version != 2 || (sess.payloadSlots == nil && !sess.config.PackSmallReceiveFrames) {
		s.chWriterWakeup = make(chan struct{}, 1)
		s.writerReady.Store(true)
	}
	s.frameSize = frameSize
	s.sess = sess
	s.die = make(chan struct{})
	s.chWriteAborted = make(chan struct{})
	s.chFinEvent = make(chan struct{})
	s.chWriteClosed = make(chan struct{})                             // Signals local write-side closure.
	s.peerWindow = initialPeerWindow                                  // Initial peer receive window.
	s.windowUpdateThreshold = uint32(sess.config.MaxStreamBuffer / 2) // Cached update threshold.
	if sess.config.GrowReceiveWindow && sess.payloadSlots != nil && sess.config.Version == 2 && sess.config.MaxStreamBuffer > initialPeerWindow {
		s.receiveLimit.Store(initialPeerWindow)
		s.windowUpdateThreshold = initialPeerWindow / 2
	} else if c := sess.config; (c.GrowReceiveWindow || sess.ordinaryWSSMux) && c.Version == 2 && !c.BatchWrites &&
		c.PackSmallReceiveFrames && c.AsyncWindowUpdates && c.MaxStreamBuffer >= initialPeerWindow {
		// The peer already has initialPeerWindow bytes of credit.
		// Let a short exchange finish without advertising it again.
		s.receiveLimit.Store(initialPeerWindow)
		s.windowUpdateThreshold = smallFrameLimit + 1
	}
	s.readDeadline = deadline.New()
	s.writeDeadline = deadline.New()

	// Clear pending timers when the stream is collected instead of retaining
	// deadline resources until they expire.
	runtime.AddCleanup(s, freeDeadline, s.readDeadline)
	runtime.AddCleanup(s, freeDeadline, s.writeDeadline)

	return s
}

// ID returns the stream's unique identifier.
func (s *stream) ID() uint32 {
	return s.id
}

// Read reads data from the stream into b.
func (s *stream) Read(b []byte) (int, error) {
	return s.read(b, false)
}

// ReadCoalesced reads like Read and can also consume the next queued buffer
// if both pieces are bulk-sized and fit. It never waits for a second
// buffer, and receive credit is returned before the caller can block writing.
func (s *stream) ReadCoalesced(b []byte) (int, error) {
	return s.read(b, true)
}

func (s *stream) read(b []byte, coalesce bool) (n int, err error) {
	if s.sess.config.Version == 2 {
		for {
			n, err = s.tryReadV2(b, coalesce)
			if err != ErrWouldBlock {
				return n, err
			}
			if ew := s.waitReadV2(); ew != nil {
				if ew == io.ErrClosedPipe && s.isNormalHalfClosed() {
					continue
				}
				return 0, ew
			}
		}
	}

	for {
		n, err = s.tryReadV1(b, coalesce)
		if err != ErrWouldBlock {
			return n, err
		}
		if ew := s.waitRead(); ew != nil {
			if ew == io.ErrClosedPipe && s.isNormalHalfClosed() {
				continue
			}
			return 0, ew
		}
	}
}

// tryReadV1 reads buffered data without blocking, using protocol version 1
// behavior.
func (s *stream) tryReadV1(b []byte, coalesce bool) (n int, err error) {
	if len(b) == 0 {
		return 0, nil
	}

	// Protect the ring while copying the next available data into b.
	var first, second *[]byte
	s.bufferLock.Lock()
	n, first, second = s.bufferRing.consumeRead(b, coalesce, 0)
	s.wakeupReaderIfBuffered()
	s.bufferLock.Unlock()

	if first != nil {
		defaultAllocator.Put(first)
	}
	if second != nil {
		defaultAllocator.Put(second)
	}

	// Return shared receive capacity so recvLoop can accept more data.
	if n > 0 {
		s.sess.returnTokens(n)
		// Both FINs may have arrived while data remained buffered. Retry cleanup
		// now that these bytes have been delivered.
		s.tryHalfCloseCleanup()
		return n, nil
	}

	// Deliver buffered data before reporting EOF or a forced-close error.
	select {
	case <-s.die:
		if s.isForcedClosed() {
			return 0, io.ErrClosedPipe
		}
		return 0, io.EOF
	default:
		return 0, ErrWouldBlock
	}
}

// tryReadV2 is the non-blocking version of Read for version 2 streams.
func (s *stream) tryReadV2(b []byte, coalesce bool) (n int, err error) {
	if len(b) == 0 {
		return 0, nil
	}

	var first, second *[]byte
	s.bufferLock.Lock()
	var updateAt int
	if coalesce && s.numRead != 0 && s.incr < s.windowUpdateThreshold {
		updateAt = int(s.windowUpdateThreshold - s.incr)
	}
	n, first, second = s.bufferRing.consumeRead(b, coalesce, updateAt)
	// A large Read may drain data already queued behind a full PSH.
	// Limit lock hold time and never wait for the next frame.
	if !coalesce && s.sess.payloadSlots != nil && s.sess.config.AsyncWindowUpdates && n >= batchBytes/2 {
		for i := 0; i < 7 && n < len(b) && s.bufferRing.size > 0; i++ {
			more, owner := s.bufferRing.consumeFront(b[n:])
			n += more
			if owner != nil {
				defaultAllocator.Put(owner)
			}
		}
	}
	s.wakeupReaderIfBuffered()

	consumed, notify := s.accountRead(uint32(n))
	s.bufferLock.Unlock()

	if first != nil {
		defaultAllocator.Put(first)
	}
	if second != nil {
		defaultAllocator.Put(second)
	}

	if n > 0 {
		s.sess.returnTokens(n)

		// Report consumption when the update threshold has been reached.
		if notify {
			err = s.reportReadCredit(consumed)
			if err == ErrTimeout {
				// The payload read succeeded. waitReadV2 retries pending
				// credit and can report the deadline when we need more data.
				err = nil
			}
		} else if s.sess.config.AsyncWindowUpdates && s.windowUpdatePending.Load() {
			// A second reader may have gone to sleep during the retry.
			s.wakeupReader()
		}
		s.tryHalfCloseCleanup()
		return n, err
	}

	select {
	case <-s.die:
		if s.isForcedClosed() {
			return 0, io.ErrClosedPipe
		}
		return 0, io.EOF
	default:
		return 0, ErrWouldBlock
	}
}

// WriteTo implements io.WriteTo
// WriteTo writes stream data to w until the stream reaches EOF or an error occurs.
// It returns the number of bytes written and any error encountered. For protocol
// version 2, it sends window updates to the peer as needed.
func (s *stream) WriteTo(w io.Writer) (n int64, err error) {
	switch s.sess.config.Version {
	case 2:
		return s.writeToV2(w)
	default:
		return s.writeToV1(w)
	}
}

// writeToV1 drains buffered data to w without protocol version 2 updates.
func (s *stream) writeToV1(w io.Writer) (n int64, err error) {
	for {
		var buf []byte
		var head *[]byte

		// Remove the next queued buffer while holding the ring lock.
		s.bufferLock.Lock()
		if s.bufferRing.len() > 0 {
			buf, head, _ = s.bufferRing.pop()
			s.wakeupReaderIfBuffered()
		}
		s.bufferLock.Unlock()

		// Write the dequeued buffer to the destination.
		if buf != nil {
			nw, ew := w.Write(buf)
			// WriteTo consumes receive data just like Read, so return its tokens.
			s.sess.returnTokens(len(buf))
			defaultAllocator.Put(head)
			if nw > 0 {
				n += int64(nw)
			}

			if ew != nil {
				s.tryHalfCloseCleanup()
				return n, ew
			}
			if nw != len(buf) {
				s.tryHalfCloseCleanup()
				return n, io.ErrShortWrite
			}
			s.tryHalfCloseCleanup()
		} else if ew := s.waitRead(); ew != nil {
			if ew == io.EOF {
				if s.isForcedClosed() {
					return n, io.ErrClosedPipe
				}
				return n, nil
			}
			if ew == io.ErrClosedPipe && s.isNormalHalfClosed() {
				continue
			}
			return n, ew
		}
	}
}

// writeToV2 drains buffered data to w and reports consumed bytes to the peer.
func (s *stream) writeToV2(w io.Writer) (n int64, err error) {
	for {
		var buf []byte
		var head *[]byte

		// Remove the next queued buffer while holding the ring lock.
		s.bufferLock.Lock()
		if s.bufferRing.len() > 0 {
			buf, head, _ = s.bufferRing.pop()
			s.wakeupReaderIfBuffered()
		}

		// Account for bytes consumed by WriteTo for version 2 flow control.
		var bufLen uint32
		if buf != nil {
			bufLen = uint32(len(buf))
		}
		consumed, notify := s.accountRead(bufLen)
		s.bufferLock.Unlock()

		// Write the dequeued buffer to the destination.
		if buf != nil {
			nw, ew := w.Write(buf)
			// WriteTo consumes receive data just like Read, so return its tokens.
			s.sess.returnTokens(len(buf))
			defaultAllocator.Put(head)
			if nw > 0 {
				n += int64(nw)
			}

			if ew != nil {
				if notify {
					_ = s.reportReadCredit(consumed)
				}
				s.tryHalfCloseCleanup()
				return n, ew
			}
			if nw != len(buf) {
				if notify {
					_ = s.reportReadCredit(consumed)
				}
				s.tryHalfCloseCleanup()
				return n, io.ErrShortWrite
			}

			// Report consumed bytes so the peer can advance its send window.
			if notify {
				// Keep draining buffered data when only the credit update
				// timed out. waitReadV2 handles the pending update.
				if err := s.reportReadCredit(consumed); err != nil && err != ErrTimeout {
					s.tryHalfCloseCleanup()
					return n, err
				}
			}
			s.tryHalfCloseCleanup()
		} else if ew := s.waitReadV2(); ew != nil {
			if ew == io.EOF {
				if s.isForcedClosed() {
					return n, io.ErrClosedPipe
				}
				return n, nil
			}
			if ew == io.ErrClosedPipe && s.isNormalHalfClosed() {
				continue
			}
			return n, ew
		}
	}
}

// accountRead runs under bufferLock for both Read and WriteTo. Keep the
// first-read advertisement except during non-batched adaptive startup.
// The separate boolean preserves a valid zero acknowledgement after wrap.
func (s *stream) accountRead(n uint32) (uint32, bool) {
	first := s.numRead == 0
	s.numRead += n
	s.incr += n
	if n == 0 || (s.incr < s.windowUpdateThreshold &&
		(!first || (s.sess.payloadSlots == nil && s.receiveLimit.Load() != 0))) {
		return s.numRead, false
	}
	s.advanceCredit()
	return s.numRead, true
}

func (s *stream) reportReadCredit(consumed uint32) error {
	if !s.sess.config.AsyncWindowUpdates {
		return s.sendWindowUpdate(consumed)
	}
	if !s.sess.tryQueueWindowUpdate(s, consumed) {
		// If the bounded queue is full, waitReadV2 retries with the
		// latest cumulative credit before waiting for more peer data.
		if !s.windowUpdatePending.Swap(true) {
			s.wakeupReader()
		}
	}
	return nil
}

// sendWindowUpdate reports the number of bytes consumed and the receive window to the peer.
func (s *stream) sendWindowUpdate(consumed uint32) error {
	// The peer needs no further credit after its FIN. Deliver buffered bytes
	// even when an update is waiting behind a blocked carrier write.
	if s.isForcedClosed() {
		return io.ErrClosedPipe
	}
	select {
	case <-s.chFinEvent:
		return nil
	default:
	}
	frame := newFrame(byte(s.sess.config.Version), cmdUPD, s.id)
	var hdr updHeader
	binary.LittleEndian.PutUint32(hdr[:], consumed)
	binary.LittleEndian.PutUint32(hdr[4:], s.receiveCredit())
	frame.data = hdr[:]
	stop := writeCancellation{local: s.die, peer: s.chFinEvent}
	_, err := writeFrameUntilStop(s.sess, frame, s.readDeadline.Done(), CLSCTRL, stop)
	if err != nil {
		if s.isForcedClosed() {
			return io.ErrClosedPipe
		}
		select {
		case <-s.chFinEvent:
			return nil
		default:
		}
	}
	if err == ErrTimeout {
		s.windowUpdatePending.Store(true)
		// A second reader may have started waiting before the timeout.
		s.wakeupReader()
	}
	return err
}

func (s *stream) waitReadV2() error {
	// A timed-out update may have missed admission. If the peer is out
	// of credit, waiting for more data before retrying would deadlock.
	if !s.windowUpdatePending.Load() {
		return s.waitRead()
	}
	select {
	case <-s.chFinEvent:
		return s.waitRead()
	case <-s.die:
		return s.waitRead()
	default:
	}
	if s.windowUpdatePending.Swap(false) {
		s.bufferLock.Lock()
		consumed := s.numRead
		s.bufferLock.Unlock()
		if s.sess.config.AsyncWindowUpdates {
			return s.sess.retryWindowUpdateAdmission(s, consumed)
		}
		if err := s.sendWindowUpdate(consumed); err != nil {
			return err
		}
	}
	return s.waitRead()
}

// waitRead blocks until data, closure, an I/O error, or the read deadline.
func (s *stream) waitRead() error {
	if s.sess.payloadSlots != nil {
		// A data notification can already be waiting after an earlier
		// read consumed the payload before its notification.
		select {
		case <-s.chReaderWakeup:
			return nil
		default:
		}
	}
	var carrierErr error
	sh := s.sess.stripe(s.id)
	select {
	case <-s.chReaderWakeup: // A read condition may have changed.
		return nil
	case <-s.chFinEvent:
		return s.readAfterPeerFIN()
	case <-sh.readErr:
		carrierErr = s.sess.socketReadError
	case <-sh.protoErr:
		carrierErr = s.sess.protoError
	case <-s.readDeadline.Done():
		return ErrTimeout
	case <-s.die:
		if s.isNormalHalfClosed() {
			s.bufferLock.Lock()
			drained := s.bufferRing.len() == 0
			s.bufferLock.Unlock()
			if drained {
				return io.EOF
			}
			return nil
		}
		return io.ErrClosedPipe
	}

	// A carrier error can wake this reader at the same time as the peer FIN.
	if s.CanDrainCompletedReads() {
		return s.readAfterPeerFIN()
	}
	return carrierErr
}

func (s *stream) readAfterPeerFIN() error {
	s.bufferLock.Lock()
	defer s.bufferLock.Unlock()
	if s.isForcedClosed() {
		return io.ErrClosedPipe
	}
	if s.bufferRing.len() > 0 {
		return nil
	}
	return io.EOF
}

// checkWriteClosed reports whether the local write side or whole stream is closed.
func (s *stream) checkWriteClosed() error {
	select {
	case <-s.chWriteClosed: // The local write side was closed.
		return io.ErrClosedPipe
	case <-s.die: // The stream was fully closed.
		return io.ErrClosedPipe
	default:
		return nil
	}
}

// Write implements net.Conn
//
// Concurrent Write calls may interleave at frame boundaries, and their ordering
// is nondeterministic.
func (s *stream) Write(b []byte) (n int, err error) {
	switch s.sess.config.Version {
	case 2:
		return s.writeV2(b)
	default:
		return s.writeV1(b)
	}
}

// writeV1 splits and sends data frames without per-stream flow control.
func (s *stream) writeV1(b []byte) (n int, err error) {
	// An empty write has nothing to send.
	if len(b) == 0 {
		return 0, nil
	}

	// Reject writes after the local write side or stream has closed.
	if err := s.checkWriteClosed(); err != nil {
		return 0, err
	}

	// Split the input into frames and send them in order.
	sent := 0
	frame := newFrame(byte(s.sess.config.Version), cmdPSH, s.id)
	for len(b) > 0 {
		size := min(len(b), s.frameSize)

		frame.data = b[:size]
		n, err := s.writeDataFrame(frame)
		sent += n
		if err != nil {
			return sent, err
		}

		b = b[size:]
	}

	return sent, nil
}

// writeV2 sends data frames subject to the peer's advertised receive window.
func (s *stream) writeV2(b []byte) (n int, err error) {
	// An empty write has nothing to send.
	if len(b) == 0 {
		return 0, nil
	}

	// Reject writes after the local write side or stream has closed.
	if err := s.checkWriteClosed(); err != nil {
		return 0, err
	}
	s.v2WriteLock.Lock()
	defer s.v2WriteLock.Unlock()

	// A vector sender can split a bounded group after admission.
	turn := s.frameSize
	if s.sess.payloadSlots != nil && turn >= batchBytes/2 {
		turn = 64 << 10
	} else if s.sess.pairWriter != nil {
		turn *= 2
	}

	// Split the input into frames, respecting the peer's receive window.
	sent := 0
	frame := newFrame(byte(s.sess.config.Version), cmdPSH, s.id)

	for {
		// Calculate bytes in flight within this stream's sliding window.
		// [.... [consumed... numWritten] ... win... ]
		// [.... [consumed...................+rmtwnd]]
		// Unsigned subtraction handles counter wraparound modulo 2^32:
		// uint32(0) - uint32(math.MaxUint32) = 1
		// int32(uint32(0) - uint32(1)) = -1
		//
		// The signed result distinguishes a valid in-flight count from an
		// invalid peer-consumed count.
		inflight := int32(s.numWritten.Load() - s.peerConsumed.Load())
		if inflight < 0 { // Reject an inconsistent peer-consumed count.
			return sent, ErrConsumed
		}

		// Compute remaining window space using the same modulo-2^32 counters.
		win := int32(atomic.LoadUint32(&s.peerWindow)) - inflight

		if win > 0 {
			// Limit this batch to the available window space.
			n := min(len(b), int(win))

			// Split the batch into frames and send them in order.
			bts := b[:n]
			for len(bts) > 0 {
				size := min(len(bts), turn)
				if size <= batchBytes {
					size = min(size, s.frameSize)
				}
				frame.data = bts[:size]

				nw, err := s.writeDataFrame(frame)
				sent += nw
				if err != nil {
					return sent, err
				}

				bts = bts[size:]
			}

			b = b[n:]
		}

		// Return once all input bytes have been sent.
		if len(b) <= 0 {
			return sent, nil
		}

		// Only the v2 writer creates this channel under v2WriteLock.
		// Recheck credit after publication to cover a concurrent update
		// that saw writerReady false and deliberately skipped the wakeup.
		if s.chWriterWakeup == nil {
			s.chWriterWakeup = make(chan struct{}, 1)
			s.writerReady.Store(true)
			continue
		}
		// Wait for more window space, closure, or the write deadline. Blocking
		// here propagates flow control to the caller as backpressure.
		select {
		case <-s.chWriterWakeup: // Recheck the window and write deadline.
		case <-s.chWriteClosed: // The local write side was half-closed.
			return sent, io.ErrClosedPipe
		case <-s.die:
			return sent, io.ErrClosedPipe
		case <-s.sess.die:
			return sent, io.ErrClosedPipe
		case <-s.writeDeadline.Done():
			return sent, ErrTimeout
		case <-s.sess.chSocketWriteError:
			return sent, s.sess.socketWriteError
		}
	}
}

// writeDataFrame serializes admission with FIN. Release the lock before
// waiting on the carrier so a close can queue behind a write in progress.
func (s *stream) writeDataFrame(frame Frame) (int, error) {
	s.dataWriteMu.Lock()
	if err := s.checkWriteClosed(); err != nil {
		s.dataWriteMu.Unlock()
		return 0, err
	}

	deadline := s.writeDeadline.Done()
	select {
	case <-deadline:
		s.dataWriteMu.Unlock()
		return 0, ErrTimeout
	default:
	}
	size := uint32(len(frame.data))
	s.numWritten.Add(size)
	result, err := queueWriteFrame(s.sess, frame, deadline, CLSDATA, writeCancellation{local: s.chWriteClosed})
	if err != nil {
		// The peer can only acknowledge an admitted frame.
		s.numWritten.Add(0 - size)
	}
	s.dataWriteMu.Unlock()

	if err != nil {
		return 0, err
	}
	// A forced close releases the writer without taking the admitted frame
	// out of the send queue. Graceful FIN must let that frame finish in order.
	return waitWriteFrame(s.sess, s.id, result, deadline, int(size), writeCancellation{local: s.chWriteAborted})
}

// waitDataAdmission runs after chWriteClosed is closed. New data admissions
// see the close, and a writer blocked on a full shaper wakes on that channel.
func (s *stream) waitDataAdmission() {
	s.dataWriteMu.Lock()
	s.dataWriteMu.Unlock()
}

// CloseWrite implements half-close by closing the write side of the stream.
// After CloseWrite, the stream can still receive data from the peer,
// but any further writes will return io.ErrClosedPipe.
// This is similar to net.TCPConn.CloseWrite().
func (s *stream) CloseWrite() error {
	return s.closeWrite(openCloseTimeout)
}

func (s *stream) closeWrite(timeout time.Duration) error {
	var once bool
	s.writeClosedOnce.Do(func() {
		s.finAwaitingAdmission.Store(true)
		close(s.chWriteClosed)
		once = true
	})

	if !once {
		return io.ErrClosedPipe
	}
	// Serialize FIN admission with data and a concurrent full Close.
	// Close can interrupt a blocked admission and take over the FIN.
	s.dataWriteMu.Lock()
	if s.isForcedClosed() {
		s.dataWriteMu.Unlock()
		return io.ErrClosedPipe
	}
	f := newFrame(byte(s.sess.config.Version), cmdFIN, s.id)
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	stop := writeCancellation{local: s.chWriteAborted}
	result, err := queueWriteFrame(s.sess, f, timer.C, CLSDATA, stop)
	if err == nil {
		s.finAwaitingAdmission.Store(false)
	}
	s.dataWriteMu.Unlock()
	if err != nil {
		return err
	}
	_, err = waitWriteFrame(s.sess, s.id, result, timer.C, 0, stop)
	s.tryHalfCloseCleanup()
	return err
}

// Close implements net.Conn
// Close fully closes the stream (both read and write sides).
func (s *stream) Close() error {
	s.forcedClose.Store(1)

	var once bool
	s.dieOnce.Do(func() {
		close(s.die)
		once = true
	})
	s.abortWriteOnce.Do(func() { close(s.chWriteAborted) })

	if !once {
		// Half-close cleanup may have closed die while unread data kept the
		// stream registered. An explicit Close discards that data, so remove
		// the stream and reclaim its buffers now.
		s.sess.streamClosed(s.id)
		return io.ErrClosedPipe
	}

	// Mark the local write side closed if it has not already been closed.
	var firstWriteClose bool
	s.writeClosedOnce.Do(func() {
		firstWriteClose = true
		close(s.chWriteClosed)
	})
	s.waitDataAdmission()

	// This side can no longer consume buffered data. Return the shared
	// receive credit now so sibling streams can progress even if FIN waits
	// on a stalled carrier write.
	s.sess.streamClosed(s.id)

	// An admitted FIN belongs to the sender, even if CloseWrite timed
	// out waiting for its result. Only retry a failed admission.
	if !firstWriteClose && !s.finAwaitingAdmission.Load() {
		return nil
	}

	// Send FIN after prior data frames so the peer observes them in order.
	f := newFrame(byte(s.sess.config.Version), cmdFIN, s.id)

	timer := time.NewTimer(openCloseTimeout)
	defer timer.Stop()

	_, err := writeFrameInternal(s.sess, f, timer.C, CLSDATA) // Order FIN with the stream's data frames.
	return err
}

// GetDieCh returns a channel that is closed when the stream is closed.
func (s *stream) GetDieCh() <-chan struct{} {
	return s.die
}

// PreserveCompletedReads lets this stream's reader consume its already
// buffered data after session shutdown once its peer FIN has arrived.
// The caller must Close the stream when it finishes reading or aborts.
func (s *stream) PreserveCompletedReads() {
	s.preservePeerTail.Store(true)
}

// CanDrainCompletedReads reports that the opted-in stream has received its
// peer FIN and can deliver its complete receive tail without the carrier.
func (s *stream) CanDrainCompletedReads() bool {
	if !s.preservePeerTail.Load() {
		return false
	}
	select {
	case <-s.chFinEvent:
		return !s.isForcedClosed()
	default:
		return false
	}
}

// SetReadDeadline sets the read deadline as defined by
// net.Conn.SetReadDeadline.
// A zero time value disables the deadline.
func (s *stream) SetReadDeadline(t time.Time) error {
	s.readDeadline.Set(t)
	s.wakeupReader()
	return nil
}

// SetWriteDeadline sets the write deadline as defined by
// net.Conn.SetWriteDeadline.
// A zero time value disables the deadline.
func (s *stream) SetWriteDeadline(t time.Time) error {
	s.writeDeadline.Set(t)
	s.wakeupWriter()
	return nil
}

// SetDeadline sets both read and write deadlines as defined by
// net.Conn.SetDeadline.
// A zero time value disables the deadlines.
func (s *stream) SetDeadline(t time.Time) error {
	if err := s.SetReadDeadline(t); err != nil {
		return err
	}
	if err := s.SetWriteDeadline(t); err != nil {
		return err
	}
	return nil
}

// sessionClose closes the stream when its session shuts down.
func (s *stream) sessionClose() {
	s.forcedClose.Store(1)
	s.dieOnce.Do(func() { close(s.die) })
}

// LocalAddr returns the underlying connection's local address, if available.
func (s *stream) LocalAddr() net.Addr {
	if ts, ok := s.sess.conn.(interface {
		LocalAddr() net.Addr
	}); ok {
		return ts.LocalAddr()
	}
	return nil
}

// RemoteAddr returns the underlying connection's remote address, if available.
func (s *stream) RemoteAddr() net.Addr {
	if ts, ok := s.sess.conn.(interface {
		RemoteAddr() net.Addr
	}); ok {
		return ts.RemoteAddr()
	}
	return nil
}

// pushBytes appends buf to the stream's receive buffer.
func (s *stream) pushBytes(pbuf *[]byte) {
	s.bufferLock.Lock()
	defer s.bufferLock.Unlock()
	// Small request/reply streams usually need just one pending
	// receive buffer. The ring still doubles on a sustained transfer.
	if s.sess.payloadSlots != nil && s.bufferRing.bufs == nil && len(*pbuf) <= 256 {
		s.bufferRing = newBufferRing(2)
	}
	if !s.sess.config.PackSmallReceiveFrames || !s.bufferRing.appendSmall(pbuf) {
		s.bufferRing.push(pbuf)
	}
}

// recycleTokens returns the number of unread bytes and releases their buffers.
func (s *stream) recycleTokens() (n int) {
	s.bufferLock.Lock()
	defer s.bufferLock.Unlock()
	for s.bufferRing.len() > 0 {
		buf, head, _ := s.bufferRing.pop()
		n += len(buf)
		defaultAllocator.Put(head)
	}
	return
}

// Pass the wakeup to another reader when this read leaves buffered data.
// The caller holds bufferLock.
func (s *stream) wakeupReaderIfBuffered() {
	if s.bufferRing.len() > 0 {
		s.wakeupReader()
	}
}

// wakeupReader signals a blocked reader that stream state may have changed.
func (s *stream) wakeupReader() {
	select {
	case s.chReaderWakeup <- struct{}{}:
	default:
	}
}

// wakeupWriter signals a blocked writer that stream state may have changed.
func (s *stream) wakeupWriter() {
	if !s.writerReady.Load() {
		return
	}
	select {
	case s.chWriterWakeup <- struct{}{}:
	default:
	}
}

// update records the peer's consumed-byte count and receive-window size.
func (s *stream) update(consumed uint32, window uint32) {
	// Concurrent readers can publish a later count before an earlier one.
	// Use the same wraparound ordering as the send window.
	if int32(consumed-s.peerConsumed.Load()) < 0 {
		return
	}
	// Publish both flow-control values before waking a blocked writer.
	s.peerConsumed.Store(consumed)
	atomic.StoreUint32(&s.peerWindow, window)

	s.wakeupWriter()
}

// fin records that the peer has closed its write side by sending FIN.
func (s *stream) fin() {
	s.finEventOnce.Do(func() {
		close(s.chFinEvent)
	})
	s.tryHalfCloseCleanup()
}

// tryHalfCloseCleanup closes the stream after both sides send FIN and removes
// it from the session once its buffered data has been consumed.
func (s *stream) tryHalfCloseCleanup() {
	select {
	case <-s.chFinEvent:
	default:
		return
	}

	select {
	case <-s.chWriteClosed:
	default:
		return
	}
	// If half-close could not queue FIN, leave Close able to send it.
	if s.finAwaitingAdmission.Load() {
		return
	}

	s.dieOnce.Do(func() {
		close(s.die)
	})

	// Closing die wakes readers so they can observe EOF, but must not discard
	// bytes that recvLoop queued before the peer's FIN. Keep the stream in the
	// session map until those bytes are consumed; streamClosed recycles any
	// remainder, so it is safe to call only after the ring is empty.
	s.bufferLock.Lock()
	drained := s.bufferRing.len() == 0
	s.bufferLock.Unlock()
	if drained {
		s.sess.streamClosed(s.id)
	}
}

// isNormalHalfClosed reports whether both peers have closed their write sides
// without a forced close.
func (s *stream) isNormalHalfClosed() bool {
	if s.isForcedClosed() {
		return false
	}

	select {
	case <-s.chFinEvent:
	default:
		return false
	}

	select {
	case <-s.chWriteClosed:
	default:
		return false
	}

	return true
}

// isForcedClosed reports whether the stream was closed explicitly or by its session.
func (s *stream) isForcedClosed() bool {
	return s.forcedClose.Load() != 0
}
