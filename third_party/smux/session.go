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
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/transport/v5/deadline"
)

const (
	defaultAcceptBacklog = 1024
	minShaperNotifySize  = 16
	maxShaperSize        = 1024
	maxWritePayloads     = 2*maxShaperSize + 1 // admission channel, shaper queue, and active carrier write
	openCloseTimeout     = 30 * time.Second    // Timeout for opening/closing streams
)

const (
	receiveIdle int32 = iota
	receiveActive
	receiveBackpressured
)

// resultChanPool reduces allocation of result channels
var resultChanPool = sync.Pool{
	New: func() any {
		return make(chan writeResult, 1)
	},
}

// CLASSID identifies a frame's scheduling class.
type CLASSID uint32

const (
	CLSCTRL CLASSID = iota // prioritized control signal
	CLSDATA
)

// timeoutError represents a timeout during an operation such as accept, read, or write.
//
// To better cooperate with the standard library, timeoutError should implement the standard library's `net.Error`.
//
// For example, using smux to implement net.Listener and work with http.Server, the keep-alive connection (*smux.Stream) will be unexpectedly closed.
// For more details, see https://github.com/xtaci/smux/pull/99.
type timeoutError struct{}

// Error returns the timeout error message.
func (timeoutError) Error() string { return "timeout" }

// Temporary reports that the timeout is temporary.
func (timeoutError) Temporary() bool { return true }

// Timeout reports that the error was caused by a timeout.
func (timeoutError) Timeout() bool { return true }

var (
	ErrInvalidProtocol           = errors.New("invalid protocol")
	ErrConsumed                  = errors.New("peer consumed more than sent")
	ErrGoAway                    = errors.New("stream id overflows, should start a new connection")
	ErrTimeout         net.Error = &timeoutError{}
	ErrWouldBlock                = errors.New("operation would block on IO")
)

// writeRequest represents a frame waiting to be written by sendLoop.
type writeRequest struct {
	class    CLASSID
	window   uint32 // size advertised by this queued UPD
	frame    Frame
	seq      uint32
	consumed uint32 // cumulative credit for a queued UPD with no result waiter
	result   chan writeResult
	payload  *[]byte
}

const (
	ioStripes       = 32
	smallFrameLimit = 256
	// At most 4 MiB of extra payload per direction, even on a stalled link.
	smallFrameSlots = 16 << 10
)

func newIOStripes() []ioStripe {
	stripes := make([]ioStripe, ioStripes)
	for i := range stripes {
		stripes[i] = ioStripe{
			slots:    make(chan struct{}, maxWritePayloads/ioStripes),
			small:    make(chan struct{}, smallFrameSlots/ioStripes),
			closed:   make(chan struct{}),
			readErr:  make(chan struct{}),
			writeErr: make(chan struct{}),
			protoErr: make(chan struct{}),
		}
	}
	return stripes
}

// A blocking select takes the locks of every participating channel.
// Split the fan-out for busy framed carriers without duplicating frames.
type ioStripe struct {
	slots, small, closed, readErr, writeErr, protoErr chan struct{}
}

func (sh ioStripe) admission(size int) chan struct{} {
	if size <= smallFrameLimit && sh.small != nil {
		return sh.small
	}
	return sh.slots
}

func (s *Session) stripe(id uint32) ioStripe {
	if len(s.stripes) != 0 {
		// Stream IDs advance by two on each side.
		return s.stripes[(id>>1)%uint32(len(s.stripes))]
	}
	return ioStripe{slots: s.payloadSlots, closed: s.die, readErr: s.chSocketReadError,
		writeErr: s.chSocketWriteError, protoErr: s.chProtoError}
}

// FrameHeadroom is the private prefix reserved for an ownedFrameWriter.
// The largest queued write is 64 KiB before the prefix is added.
const FrameHeadroom = 32

// Spare room for a second PSH header after the first payload. Only
// large private requests use this pool. Admission still charges one slot.
const bulkCapacity = (64 << 10) + FrameHeadroom + headerSize

var bulkPool = sync.Pool{New: func() any { b := make([]byte, bulkCapacity); return &b }}

func (s *Session) releaseWritePayload(payload *[]byte, id uint32) {
	if payload != nil {
		size := len(*payload)
		if cap(*payload) == bulkCapacity {
			bulkPool.Put(payload)
		} else {
			defaultAllocator.Put(payload)
		}
		if s.payloadSlots != nil {
			<-s.stripe(id).admission(size)
			return
		}
		if s.writePayloads.Add(-1) == maxWritePayloads-1 {
			s.notifyWritePayloadReady()
		}
	}
}

// writeResult records the payload bytes written and any resulting error.
type writeResult struct {
	n   int
	err error
}

// Session manages streams multiplexed over a single connection.
type Session struct {
	conn io.ReadWriteCloser

	config           *Config
	ordinaryWSSMux   bool
	goAway           int32  // flag id exhausted
	nextStreamID     uint32 // next stream identifier
	nextStreamIDLock sync.Mutex

	bucket       int32         // token bucket
	bucketNotify chan struct{} // used for waiting for tokens

	fanout     atomic.Uint32      // updated under streamLock for the framed sender
	streams    map[uint32]*stream // all streams in this session
	streamLock sync.Mutex         // locks streams

	die        chan struct{} // tells streams and workers to stop
	wireClosed chan struct{} // underlying connection's Close has returned
	dieOnce    sync.Once
	closed     atomic.Int32 // atomic flag for fast IsClosed check

	// socket error handling
	socketReadError      error
	socketWriteError     error
	chSocketReadError    chan struct{}
	chSocketWriteError   chan struct{}
	socketReadErrorOnce  sync.Once
	socketWriteErrorOnce sync.Once

	// smux protocol errors
	protoError     error
	chProtoError   chan struct{}
	protoErrorOnce sync.Once

	chAccepts chan *stream

	receiveActivity atomic.Int32       // activity observed by the keepalive timeout
	acceptDeadline  *deadline.Deadline // deadline for Accept()

	requestID         atomic.Uint32 // Monotonic increasing write request ID
	writeReqLock      sync.RWMutex  // excludes admissions during queue growth and shutdown
	stripes           []ioStripe
	payloadSlots      chan struct{}     // bounded admission for vector batches
	pairWriter        ownedPairWriter   // optional two-frame turn from one v2 Write
	writePayloads     atomic.Int32      // owned data buffers, including writers awaiting admission
	writePayloadReady chan struct{}     // signals that a full payload budget has room
	shaper            chan writeRequest // a shaper for writing
	sq                *shaperQueue
	chShaperDone      chan struct{}
	chShaperPending   chan struct{}
	chShaperConsumed  chan struct{}
}

// newSession creates a session and starts its background processing loops.
func newSession(config *Config, conn io.ReadWriteCloser, client bool) *Session {
	s := new(Session)
	s.die = make(chan struct{})
	s.wireClosed = make(chan struct{})
	s.conn = conn
	s.config = config
	s.streams = make(map[uint32]*stream)
	s.chAccepts = make(chan *stream, defaultAcceptBacklog)
	s.bucket = int32(config.MaxReceiveBuffer)
	s.bucketNotify = make(chan struct{}, 1)
	queueSize := maxShaperSize
	if _, ok := conn.(frameBatchWriter); ok && config.BatchWrites {
		s.payloadSlots = make(chan struct{}, maxWritePayloads)
		// Keep the narrow runtime's original memory footprint. With more
		// CPUs, make room for a burst of small frames without forcing a
		// second wait on the shared admission channel. The scheduler still
		// takes bounded turns and a writer still waits for the wire result.
		if runtime.GOMAXPROCS(0) > 2 {
			s.stripes = newIOStripes()
			if !config.CompactWrites || config.Version != 2 {
				queueSize = smallFrameSlots + maxWritePayloads
			}
		}
	} else {
		s.writePayloadReady = make(chan struct{}, 1)
		// Framed LAN v2 can send two consecutive pieces of one Write
		// from a single private allocation. Keep each wire frame within
		// MaxFrameSize and reserve space for both headers in bulkPool.
		if !config.BatchWrites && config.Version == 2 && config.GrowReceiveWindow &&
			config.PackSmallReceiveFrames && config.AsyncWindowUpdates &&
			config.MaxFrameSize > batchBytes && config.MaxFrameSize <= (64<<10-FrameHeadroom)/2 {
			s.pairWriter, _ = conn.(ownedPairWriter)
		}
	}
	s.shaper = make(chan writeRequest, queueSize)
	s.chSocketReadError = make(chan struct{})
	s.chSocketWriteError = make(chan struct{})
	s.chProtoError = make(chan struct{})
	s.chShaperPending = make(chan struct{}, 1)
	s.chShaperConsumed = make(chan struct{}, 1)
	s.chShaperDone = make(chan struct{})
	s.sq = NewShaperQueue()
	if wire, ok := conn.(interface{ OrdinaryWSSMux() bool }); ok &&
		config.Version == 2 && !config.BatchWrites && wire.OrdinaryWSSMux() {
		s.ordinaryWSSMux = true
		s.sq.joinAfterRound = true
		// Leave room for siblings even if the configured stream window
		// equals the entire bucket. Never assume less than the protocol's
		// initial grant when deciding whether to delay the first update.
		limit := max(initialPeerWindow, config.MaxReceiveBuffer/2)
		if config.MaxStreamBuffer > limit {
			local := *config
			local.MaxStreamBuffer = limit
			s.config = &local
		}
	}

	s.nextStreamID = 0
	if client {
		s.nextStreamID = 1
	}

	s.acceptDeadline = deadline.New()
	// Release the accept-deadline timer when the session is collected.
	runtime.AddCleanup(s, freeDeadline, s.acceptDeadline)

	if s.payloadSlots == nil {
		go s.shaperLoop()
	}
	go s.recvLoop()
	go s.sendLoop()
	if !config.KeepAliveDisabled {
		go s.keepalive()
	}
	return s
}

// allocStreamID allocates the next stream ID, or reports exhaustion.
func (s *Session) allocStreamID() (uint32, bool) {
	s.nextStreamIDLock.Lock()
	defer s.nextStreamIDLock.Unlock()

	if s.goAway > 0 {
		return 0, false
	}
	// Detect wraparound before advancing to the next stream ID.
	if s.nextStreamID+2 < s.nextStreamID {
		s.goAway = 1
		return 0, false
	}
	// Reserve the next ID in this endpoint's sequence.
	s.nextStreamID += 2
	return s.nextStreamID, true
}

// OpenStream opens a new stream on the session.
func (s *Session) OpenStream() (*Stream, error) {
	if s.IsClosed() {
		return nil, io.ErrClosedPipe
	}

	sid, ok := s.allocStreamID()
	if !ok {
		return nil, ErrGoAway
	}

	stream := newStream(sid, s.config.MaxFrameSize, s)

	// Register the stream before sending SYN so an immediate peer response is
	// not discarded by recvLoop as belonging to an unknown stream.
	s.streamLock.Lock()
	s.streams[sid] = stream
	s.fanout.Store(uint32(len(s.streams)))
	s.streamLock.Unlock()

	_, err := s.writeControlFrame(newFrame(byte(s.config.Version), cmdSYN, sid))
	if err != nil {
		goto cleanup
	}

	select {
	case <-s.chSocketReadError:
		err = s.socketReadError
	case <-s.chSocketWriteError:
		err = s.socketWriteError
	case <-s.die:
		err = io.ErrClosedPipe
	default:
		wrapper := &Stream{stream: stream}
		// Do not install a finalizer; it could close a stream still in use.
		/*
			runtime.SetFinalizer(wrapper, func(s *Stream) {
				s.Close()
			})
		*/
		return wrapper, nil
	}

cleanup:
	stream.sessionClose()
	s.streamClosed(sid)
	return nil, err
}

// Open opens a stream and returns it as an io.ReadWriteCloser.
func (s *Session) Open() (io.ReadWriteCloser, error) {
	return s.OpenStream()
}

// AcceptStream waits for and returns the next incoming stream.
func (s *Session) AcceptStream() (*Stream, error) {
	if s.IsClosed() {
		return nil, io.ErrClosedPipe
	}

	select {
	case stream := <-s.chAccepts:
		if s.IsClosed() {
			return nil, io.ErrClosedPipe
		}
		wrapper := &Stream{stream: stream}
		// Do not install a finalizer: io.Copy may call the embedded stream's
		// WriteTo method, making this wrapper unreachable while the transfer is
		// still active. A finalizer could then close the stream prematurely.
		return wrapper, nil
	case <-s.acceptDeadline.Done():
		return nil, ErrTimeout
	case <-s.chSocketReadError:
		return nil, s.socketReadError
	case <-s.chProtoError:
		return nil, s.protoError
	case <-s.die:
		return nil, io.ErrClosedPipe
	}
}

// Accept returns the next stream as a generic io.ReadWriteCloser.
func (s *Session) Accept() (io.ReadWriteCloser, error) {
	return s.AcceptStream()
}

// closeStreams reclaims receive buffers except those owned by a completed reader.
func (s *Session) closeStreams() {
	s.streamLock.Lock()
	defer s.streamLock.Unlock()

	for k, stream := range s.streams {
		if stream.CanDrainCompletedReads() {
			// Its reader owns the final buffered data and will close the stream.
			continue
		}
		stream.sessionClose()
		if n := stream.recycleTokens(); n > 0 {
			atomic.AddInt32(&s.bucket, int32(n))
		}
		delete(s.streams, k)
	}
	s.fanout.Store(uint32(len(s.streams)))
}

// Close is used to close the session and all streams.
func (s *Session) Close() error {
	if !s.beginClose() {
		return io.ErrClosedPipe
	}
	return s.closeResources()
}

// CloseAsync stops the session and begins closing the underlying connection
// without waiting in the caller. WireClosed reports transport completion.
func (s *Session) CloseAsync() {
	if s.beginClose() {
		go s.closeResources()
	}
}

func (s *Session) beginClose() bool {
	var once bool
	s.dieOnce.Do(func() {
		s.closed.Store(1)
		close(s.die)
		for i := range s.stripes {
			close(s.stripes[i].closed)
		}
		once = true
	})

	return once
}

func (s *Session) closeResources() error {
	// Wait for in-flight admissions to finish before the shaper drains its queues.
	s.writeReqLock.Lock()
	s.writeReqLock.Unlock()

	s.closeStreams()
	err := s.conn.Close()
	if s.wireClosed != nil {
		close(s.wireClosed)
	}
	if s.chShaperDone != nil {
		<-s.chShaperDone
	}
	// Drain again because an admission racing with shutdown may have completed
	// after shaperLoop's initial drain.
	s.discardPendingWrites(io.ErrClosedPipe)
	s.drainAccepts()
	return err
}

// drainAccepts removes any streams still waiting in the accept queue.
func (s *Session) drainAccepts() {
	for {
		select {
		case <-s.chAccepts:
		default:
			return
		}
	}
}

// CloseChan returns a channel that is closed when the session shuts down.
func (s *Session) CloseChan() <-chan struct{} {
	return s.die
}

// WireClosed returns a channel closed after the underlying connection's
// Close call returns. CloseChan can become ready before this happens.
func (s *Session) WireClosed() <-chan struct{} {
	return s.wireClosed
}

// ReceiveBufferUsage samples bytes charged against this session's shared
// receive credit. One frame can cross the limit before the reader pauses.
func (s *Session) ReceiveBufferUsage() (used, limit int) {
	limit = s.config.MaxReceiveBuffer
	return limit - int(atomic.LoadInt32(&s.bucket)), limit
}

// ReceiveBackpressured reports whether the receive loop is waiting for
// space in the shared receive buffer.
func (s *Session) ReceiveBackpressured() bool {
	return s.receiveActivity.Load() == receiveBackpressured
}

// notifyBucket wakes recvLoop after receive-buffer capacity becomes available.
func (s *Session) notifyBucket() {
	select {
	case s.bucketNotify <- struct{}{}:
	default:
	}
}

// notifyReadError records the first underlying-connection read error.
func (s *Session) notifyReadError(err error) {
	s.socketReadErrorOnce.Do(func() {
		s.socketReadError = err
		close(s.chSocketReadError)
		for i := range s.stripes {
			close(s.stripes[i].readErr)
		}
	})
}

// notifyWriteError records the first underlying-connection write error.
func (s *Session) notifyWriteError(err error) {
	s.socketWriteErrorOnce.Do(func() {
		s.socketWriteError = err
		close(s.chSocketWriteError)
		for i := range s.stripes {
			close(s.stripes[i].writeErr)
		}
	})
}

// notifyProtoError records the first protocol error.
func (s *Session) notifyProtoError(err error) {
	s.protoErrorOnce.Do(func() {
		s.protoError = err
		close(s.chProtoError)
		for i := range s.stripes {
			close(s.stripes[i].protoErr)
		}
	})
}

// IsClosed reports whether the session has shut down.
func (s *Session) IsClosed() bool {
	return s.closed.Load() != 0
}

// NumStreams returns the number of streams currently registered in the session.
func (s *Session) NumStreams() int {
	if s.IsClosed() {
		return 0
	}
	s.streamLock.Lock()
	defer s.streamLock.Unlock()
	return len(s.streams)
}

// SetDeadline sets a deadline used by Accept* calls.
// A zero time value disables the deadline.
func (s *Session) SetDeadline(t time.Time) error {
	s.acceptDeadline.Set(t)
	return nil
}

// LocalAddr returns the underlying connection's local address, if available.
func (s *Session) LocalAddr() net.Addr {
	if ts, ok := s.conn.(interface {
		LocalAddr() net.Addr
	}); ok {
		return ts.LocalAddr()
	}
	return nil
}

// RemoteAddr returns the underlying connection's remote address, if available.
func (s *Session) RemoteAddr() net.Addr {
	if ts, ok := s.conn.(interface {
		RemoteAddr() net.Addr
	}); ok {
		return ts.RemoteAddr()
	}
	return nil
}

// streamClosed removes a closed stream and returns its unused receive tokens.
func (s *Session) streamClosed(sid uint32) {
	s.streamLock.Lock()
	defer s.streamLock.Unlock()

	stream, ok := s.streams[sid]
	if !ok {
		return
	}

	if n := stream.recycleTokens(); n > 0 {
		// Restore receive capacity held by unread data from this stream.
		s.returnTokens(n)
	}
	delete(s.streams, sid)
	s.fanout.Store(uint32(len(s.streams)))
}

// returnTokens returns receive-buffer capacity after a stream reads data.
func (s *Session) returnTokens(n int) {
	returned := int32(n)
	available := atomic.AddInt32(&s.bucket, returned)
	// Only recvLoop charges the bucket, and it waits only while the
	// balance is non-positive. Wake it when capacity becomes available.
	if available > 0 && available <= returned {
		s.notifyBucket()
	}
}

// waitReceiveCapacity also lets recvLoop discard payload for a closed stream.
func (s *Session) waitReceiveCapacity(streamClosed, peerFinished <-chan struct{}) bool {
	s.receiveActivity.Store(receiveBackpressured)
	// Give the peer time to make progress once we can read from it again.
	defer s.receiveActivity.Store(receiveActive)
	for atomic.LoadInt32(&s.bucket) <= 0 {
		select {
		case <-s.bucketNotify:
		case <-s.die:
			return false
		case <-streamClosed:
			return true
		case <-peerFinished:
			return true
		}
	}
	return true
}

// recvLoop reads and dispatches frames in wire order.
func (s *Session) recvLoop() {
	var hdr rawHeader
	var updHdr updHeader
	readControlWhenFull := s.config.ReadControlWhenFull

	for {
		if !readControlWhenFull && atomic.LoadInt32(&s.bucket) <= 0 && !s.waitReceiveCapacity(nil, nil) {
			return
		}

		_, err := io.ReadFull(s.conn, hdr[:])
		if err != nil {
			s.notifyReadError(err)
			return
		}

		// Record activity for keep-alive timeout detection.
		s.receiveActivity.Store(receiveActive)

		// Reject frames from an incompatible protocol version.
		if hdr.Version() != byte(s.config.Version) {
			s.notifyProtoError(ErrInvalidProtocol)
			return
		}

		// Dispatch the frame according to its command.
		sid := hdr.StreamID()
		switch hdr.Cmd() {
		case cmdNOP:
			if hdr.Length() != 0 {
				s.notifyProtoError(ErrInvalidProtocol)
				return
			}
		case cmdSYN: // Open a new peer-initiated stream.
			if hdr.Length() != 0 {
				s.notifyProtoError(ErrInvalidProtocol)
				return
			}
			var accepted *stream
			s.streamLock.Lock()
			if !s.IsClosed() {
				if _, ok := s.streams[sid]; !ok {
					stream := newStream(sid, s.config.MaxFrameSize, s)
					s.streams[sid] = stream
					s.fanout.Store(uint32(len(s.streams)))
					accepted = stream
				}
			}
			s.streamLock.Unlock()

			if accepted != nil {
				select {
				case s.chAccepts <- accepted:
				case <-s.die:
					return
				}
				if s.IsClosed() {
					s.drainAccepts()
					return
				}
			}

		case cmdFIN: // Mark the peer's write side as closed.
			if hdr.Length() != 0 {
				s.notifyProtoError(ErrInvalidProtocol)
				return
			}
			s.streamLock.Lock()
			st := s.streams[sid]
			s.streamLock.Unlock()
			if st != nil {
				st.fin() // Wake stream operations waiting for peer data or closure.
			}

		case cmdPSH: // Read and queue stream payload data.
			if hdr.Length() == 0 {
				continue
			}
			discard := false
			if readControlWhenFull && atomic.LoadInt32(&s.bucket) <= 0 {
				// A frame for a closed stream will be discarded after it
				// is read. It needs no credit from another stream.
				s.streamLock.Lock()
				target := s.streams[sid]
				s.streamLock.Unlock()
				if target == nil {
					// Keep the discard decision made from the header even
					// if a local stream opens while the payload is read.
					discard = true
				} else if !s.waitReceiveCapacity(target.die, target.chFinEvent) {
					return
				}
			}

			// Read the complete payload before dispatching the frame.
			pNewbuf := defaultAllocator.Get(int(hdr.Length()))
			written, err := io.ReadFull(s.conn, *pNewbuf)
			if err != nil {
				s.notifyReadError(err)

				// Return the buffer because it cannot be queued.
				defaultAllocator.Put(pNewbuf)
				return
			}
			if discard {
				defaultAllocator.Put(pNewbuf)
				continue
			}

			// Queue the payload on its target stream.
			s.streamLock.Lock()
			buffered := false
			if stream := s.streams[sid]; stream != nil && !stream.isForcedClosed() {
				select {
				case <-stream.chFinEvent:
					// Ignore data sent after the peer closed its write side.
				default:
					stream.pushBytes(pNewbuf)
					// Tokens are charged only while payload is buffered; reads
					// and stream cleanup return them to the shared bucket.
					atomic.AddInt32(&s.bucket, -int32(written))
					stream.wakeupReader()
					buffered = true
				}
			}
			if !buffered {
				// Dropped payloads were never charged to the token bucket.
				defaultAllocator.Put(pNewbuf)
			}
			s.streamLock.Unlock()

		case cmdUPD: // Apply a protocol-version-2 flow-control update.
			if s.config.Version != 2 {
				s.notifyProtoError(ErrInvalidProtocol)
				return
			}
			if hdr.Length() != szCmdUPD {
				s.notifyProtoError(ErrInvalidProtocol)
				return
			}

			_, err := io.ReadFull(s.conn, updHdr[:])
			if err != nil {
				s.notifyReadError(err)
				return
			}

			// Apply the update if the referenced stream is still registered.
			s.streamLock.Lock()
			st := s.streams[sid]
			s.streamLock.Unlock()
			if st != nil {
				st.update(updHdr.Consumed(), updHdr.Window())
			}

		default:
			s.notifyProtoError(ErrInvalidProtocol)
			return
		}
	}
}

// keepalive sends periodic NOP frames and closes an inactive session on timeout.
func (s *Session) keepalive() {
	tickerPing := time.NewTicker(s.config.KeepAliveInterval)
	tickerTimeout := time.NewTicker(s.config.KeepAliveTimeout)
	defer tickerPing.Stop()
	defer tickerTimeout.Stop()
	for {
		select {
		case <-tickerPing.C:
			writeFrameInternal(s, newFrame(byte(s.config.Version), cmdNOP, 0), tickerPing.C, CLSCTRL)
			s.notifyBucket() // Wake recvLoop in case it is waiting for capacity.
		case <-tickerTimeout.C:
			// A full bucket can still allow the receiver to read a header.
			// Suspend the timeout only while it actually waits for space.
			if !s.receiveActivity.CompareAndSwap(receiveActive, receiveIdle) &&
				s.receiveActivity.Load() == receiveIdle {
				s.Close()
				return
			}
		case <-s.die:
			return
		}
	}
}

// shaperLoop prioritizes control frames and schedules data frames fairly across streams.
func (s *Session) shaperLoop() {
	defer s.finishShaper()
	chShaper := s.shaper

	for {
		select {
		case <-s.die:
			return
		case <-s.chSocketWriteError:
			return
		case r := <-chShaper:
			wakeSender := s.sq.Push(r)
			// Batch additional requests while there is room in the shaper queue.
			for len(chShaper) > 0 && s.sq.Len() < maxShaperSize {
				select {
				case r := <-chShaper:
					wakeSender = s.sq.Push(r) || wakeSender
				default:
				}
			}
			// A nonempty shaper is already being drained or has a pending wakeup.
			if wakeSender {
				s.notifyShaperPending()
			}

			if s.sq.Len() >= maxShaperSize {
				// Pause admissions until sendLoop frees queue capacity.
				chShaper = nil
			}
		case <-s.chShaperConsumed:
			// A coalesced wakeup can outlive the free slot it reported.
			if s.sq.Len() < maxShaperSize {
				chShaper = s.shaper
			}
		}
	}
}

// discardPendingWrites completes queued requests with err during shutdown.
func (s *Session) discardPendingWrites(err error) {
	if err == nil {
		err = io.ErrClosedPipe
	}
	for {
		select {
		case req := <-s.shaper:
			s.releaseWritePayload(req.payload, req.frame.sid)
			select {
			case req.result <- writeResult{err: err}:
			default:
			}
		default:
			goto drainQueue
		}
	}

drainQueue:
	if s.sq == nil {
		return
	}
	for {
		req, ok := s.sq.Pop()
		if !ok {
			return
		}
		s.releaseWritePayload(req.payload, req.frame.sid)
		select {
		case req.result <- writeResult{err: err}:
		default:
		}
	}
}

// notifyShaperPending wakes sendLoop when requests are ready to be written.
func (s *Session) notifyShaperPending() {
	select {
	case s.chShaperPending <- struct{}{}:
	default:
	}
}

// notifyShaperConsumed allows shaperLoop to resume admitting requests.
func (s *Session) notifyShaperConsumed() {
	select {
	case s.chShaperConsumed <- struct{}{}:
	default:
	}
}

// On Windows a busy WSSMux sender can keep running across many complete
// writes while other streams wait to enqueue or resume. Give runnable
// goroutines a turn after eight large frames. Count only successful bulk
// writes on a shared v2 carrier. No queued frame changes position.
func (s *Session) yieldAfterBulk(size int, bulk *int) bool {
	if size <= batchBytes || !s.config.PackSmallReceiveFrames || s.config.Version != 2 || s.fanout.Load() < 2 {
		return false
	}
	*bulk++
	if *bulk < 8 {
		return false
	}
	*bulk = 0
	return true
}

// sendLoop serializes queued frames onto the underlying connection.
func (s *Session) sendLoop() {
	if s.config.BatchWrites {
		s.sendBatches()
		return
	}
	var buf []byte
	var n int
	var err error
	var vec [][]byte // vector for writeBuffers
	var bulk int
	var queued queuedFrameWriter
	var batch *queuedFrames
	if s.config.Version == 2 && s.pairWriter == nil {
		queued, _ = s.conn.(queuedFrameWriter)
	}

	bw, ok := s.conn.(interface {
		WriteBuffers(v [][]byte) (n int, err error)
	})

	if ok {
		buf = make([]byte, headerSize+szCmdUPD)
		vec = make([][]byte, 2)
	} else {
		buf = make([]byte, (1<<16)+headerSize)
	}

EVENT_LOOP:
	for {
		select {
		case <-s.die:
			return
		case <-s.chShaperPending:
			for {
				request, ok, wasFull := s.sq.popForSend(queued != nil && s.config.PreferShortWrites)
				if !ok {
					goto EVENT_LOOP
				}
				if wasFull {
					// Return capacity before writing this frame. Pending
					// control frames can enter while the carrier is busy.
					s.notifyShaperConsumed()
				}

				// Only join frames already waiting their turn. A lone write
				// never waits for a peer and needs no batch scratch space.
				if queued != nil && request.frame.cmd != cmdSYN && request.wireSize() < batchBytes && s.sq.Len() > 0 {
					space := queued.QueuedFrameLimit() - request.wireSize()
					if space >= headerSize {
						if batch == nil {
							batch = new(queuedFrames)
						}
						if err := s.writeQueued(queued, batch, request, space); err != nil {
							s.notifyWriteError(err)
							return
						}
						continue
					}
				}

				data := request.frame.data
				if request.result == nil && request.frame.cmd == cmdUPD {
					// Async credit is stored inline in the bounded queue.
					// Encode it in the writer's existing scratch buffer.
					data = buf[headerSize : headerSize+szCmdUPD]
					binary.LittleEndian.PutUint32(data, request.consumed)
					binary.LittleEndian.PutUint32(data[4:], request.window)
				}
				buf[0] = request.frame.ver
				buf[1] = request.frame.cmd
				binary.LittleEndian.PutUint16(buf[2:], uint16(len(data)))
				binary.LittleEndian.PutUint32(buf[4:], request.frame.sid)

				if s.pairWriter != nil && request.owned() {
					// writePair owns completion and release, including short writes.
					err = s.writePair(s.pairWriter, &request, buf[:headerSize:headerSize], buf[headerSize:2*headerSize:2*headerSize])
					if err != nil {
						s.notifyWriteError(err)
						return
					}
					if runtime.GOOS == "windows" && s.yieldAfterBulk(len(data), &bulk) {
						runtime.Gosched()
					}
					continue
				}

				// Write the header and payload separately when supported.
				if len(vec) > 0 {
					vec[0] = buf[:headerSize]
					vec[1] = data
					n, err = bw.WriteBuffers(vec)
					vec[1] = nil
				} else {
					copy(buf[headerSize:], data)
					n, err = s.conn.Write(buf[:headerSize+len(data)])
				}
				if err == nil && n != headerSize+len(data) {
					err = io.ErrShortWrite
				}

				n -= headerSize
				if n < 0 {
					n = 0
				}

				result := writeResult{
					n:   n,
					err: err,
				}

				s.releaseWritePayload(request.payload, request.frame.sid)
				if request.result != nil {
					request.result <- result
				}

				// Stop the writer after recording an underlying connection error.
				if err != nil {
					s.notifyWriteError(err)
					return
				}
				if runtime.GOOS == "windows" && s.yieldAfterBulk(len(data), &bulk) {
					runtime.Gosched()
				}
			}
		}
	}
}

// tryQueueWindowUpdate gives credit the same bounded admission and scheduling
// as other control frames. The carrier owns the request once admitted.
func (s *Session) tryQueueWindowUpdate(st *stream, consumed uint32) bool {
	s.writeReqLock.RLock()
	defer s.writeReqLock.RUnlock()
	select {
	case <-s.die:
		return true
	case <-st.die:
		return true
	case <-st.chFinEvent:
		return true
	case <-s.chSocketWriteError:
		return true
	default:
	}
	select {
	case s.shaper <- s.windowUpdateRequest(st.id, consumed, st.receiveCredit()):
		return true
	default:
		return false
	}
}

func (s *Session) windowUpdateRequest(streamID, consumed, window uint32) writeRequest {
	return writeRequest{
		class: CLSCTRL, frame: newFrame(2, cmdUPD, streamID),
		seq: s.requestID.Add(1), consumed: consumed, window: window,
	}
}

// retryWindowUpdateAdmission waits for admission, but incoming bytes can wake the
// reader before the queue has room. The reader retries the cumulative credit
// the next time it runs out of buffered data.
func (s *Session) retryWindowUpdateAdmission(st *stream, consumed uint32) error {
	s.writeReqLock.RLock()
	defer s.writeReqLock.RUnlock()

	if s.IsClosed() {
		return nil
	}
	select {
	case s.shaper <- s.windowUpdateRequest(st.id, consumed, st.receiveCredit()):
		return nil
	case <-st.chReaderWakeup:
		st.windowUpdatePending.Store(true)
		return nil
	case <-st.readDeadline.Done():
		st.windowUpdatePending.Store(true)
		st.wakeupReader()
		return ErrTimeout
	case <-st.chFinEvent:
		return nil
	case <-st.die:
		return io.ErrClosedPipe
	case <-s.die:
		return nil
	case <-s.chSocketReadError:
		return nil
	case <-s.chProtoError:
		return nil
	case <-s.chSocketWriteError:
		return s.socketWriteError
	}
}

// writeControlFrame queues a control frame and waits up to openCloseTimeout
// for its write result.
func (s *Session) writeControlFrame(f Frame) (n int, err error) {
	timer := time.NewTimer(openCloseTimeout)
	defer timer.Stop()

	return writeFrameInternal(s, f, timer.C, CLSCTRL)
}

type writeCancellation struct {
	local, peer <-chan struct{}
}

// sendWriteRequest queues a frame before deadline, session shutdown, or a
// connection write error.
func sendWriteRequest[T any](s *Session, req writeRequest, deadline <-chan T, stop writeCancellation) error {
	s.writeReqLock.RLock()
	defer s.writeReqLock.RUnlock()

	if s.IsClosed() {
		return io.ErrClosedPipe
	}

	select {
	case <-s.chSocketWriteError:
		return s.socketWriteError
	default:
	}

	// Most framed data sends find a free slot. Probe without locking all
	// cancellation channels, then fall through to the blocking select.
	if s.payloadSlots != nil && req.payload != nil && stop.peer == nil {
		select {
		case <-stop.local:
			return io.ErrClosedPipe
		default:
		}
		select {
		case <-deadline:
			return ErrTimeout
		default:
		}
		select {
		case s.shaper <- req:
			return nil
		default:
		}
	}
	select {
	case s.shaper <- req:
		return nil
	case <-s.die:
		return io.ErrClosedPipe
	case <-stop.local:
		return io.ErrClosedPipe
	case <-stop.peer:
		return io.ErrClosedPipe
	case <-s.chSocketWriteError:
		return s.socketWriteError
	case <-deadline:
		return ErrTimeout
	}
}

func (s *Session) notifyWritePayloadReady() {
	select {
	case s.writePayloadReady <- struct{}{}:
	default:
	}
}

func reserveWritePayload[T any](s *Session, id uint32, size int, deadline <-chan T, stop <-chan struct{}) error {
	// A batch can free many slots in one pass. Hand them directly to
	// blocked writers instead of relaying a single wakeup among them.
	if s.payloadSlots != nil {
		sh := s.stripe(id)
		slots := sh.admission(size)
		select {
		case slots <- struct{}{}:
			return nil
		default:
		}
		select {
		case slots <- struct{}{}:
			return nil
		case <-sh.closed:
			return io.ErrClosedPipe
		case <-stop:
			return io.ErrClosedPipe
		case <-sh.writeErr:
			return s.socketWriteError
		case <-deadline:
			return ErrTimeout
		}
	}
	waited := false
	for {
		used := s.writePayloads.Load()
		if used < maxWritePayloads {
			if !s.writePayloads.CompareAndSwap(used, used+1) {
				continue
			}
			// Several payloads may have been released while this writer
			// was waking. Pass the wakeup on while there is still room.
			if waited && used+1 < maxWritePayloads {
				s.notifyWritePayloadReady()
			}
			return nil
		}
		select {
		case <-s.writePayloadReady:
			waited = true
		case <-s.die:
			return io.ErrClosedPipe
		case <-stop:
			return io.ErrClosedPipe
		case <-s.chSocketWriteError:
			return s.socketWriteError
		case <-deadline:
			return ErrTimeout
		}
	}
}

// queueWriteFrame returns the result channel once the frame is admitted.
func queueWriteFrame[T any](s *Session, f Frame, deadline <-chan T, class CLASSID, stop writeCancellation) (chan writeResult, error) {
	request := writeRequest{class: class, frame: f}
	if f.cmd == cmdPSH && len(f.data) > 0 {
		// Reserve storage before copying so concurrent writers waiting for
		// shaper space cannot grow the number of copies beyond its limit.
		if err := reserveWritePayload(s, f.sid, len(f.data), deadline, stop.local); err != nil {
			return nil, err
		}
		// Once queued, a frame can outlive Write on timeout or shutdown.
		// Keep the caller's slice out of every queue and carrier operation.
		space := 0
		if s.payloadSlots != nil && (len(f.data) >= batchBytes/2 ||
			(len(f.data) >= 4<<10 && s.config.Version == 2 && (s.config.OwnMediumWrites || (s.config.DelayedWrites != nil && s.config.DelayedWrites.Load())))) {
			if _, ok := s.conn.(ownedFrameWriter); ok {
				space = FrameHeadroom
			}
		}
		pair := s.pairWriter != nil && len(f.data) > s.config.MaxFrameSize
		if pair {
			space = FrameHeadroom
		}
		total := len(f.data) + space
		if pair || total > 65536 {
			request.payload = bulkPool.Get().(*[]byte)
			*request.payload = (*request.payload)[:total]
		} else {
			request.payload = defaultAllocator.Get(total)
		}
		request.frame.data = (*request.payload)[space:]
		copy(request.frame.data, f.data)
	}
	resultCh := resultChanPool.Get().(chan writeResult)
	request.result = resultCh
	request.seq = s.requestID.Add(1)
	if err := sendWriteRequest(s, request, deadline, stop); err != nil {
		s.releaseWritePayload(request.payload, request.frame.sid)
		resultChanPool.Put(resultCh)
		return nil, err
	}
	return resultCh, nil
}

func waitWriteFrame[T any](s *Session, id uint32, resultCh chan writeResult, deadline <-chan T, admittedBytes int, stop writeCancellation) (int, error) {
	sh := s.stripe(id)
	var pending writeResult
	select {
	case result := <-resultCh:
		resultChanPool.Put(resultCh)
		return result.n, result.err
	case <-sh.closed:
		pending.err = io.ErrClosedPipe
	case <-stop.peer:
		pending.err = io.ErrClosedPipe
	case <-stop.local:
		pending = writeResult{n: admittedBytes, err: io.ErrClosedPipe}
	case <-sh.writeErr:
		pending.err = s.socketWriteError
	case <-deadline:
		pending = writeResult{n: admittedBytes, err: ErrTimeout}
	}
	// The sender publishes a frame's exact result before reporting a
	// carrier failure. Both cases can be ready in the select above.
	select {
	case result := <-resultCh:
		resultChanPool.Put(resultCh)
		return result.n, result.err
	default:
		// Never recycle the channel until its sole sender has finished.
		// Local cancellation and deadlines leave the admitted frame queued,
		// so its caller must not retry those bytes.
		return pending.n, pending.err
	}
}

// writeFrameInternal queues a protocol frame and waits for its result or deadline.
func writeFrameInternal[T any](s *Session, f Frame, deadline <-chan T, class CLASSID) (int, error) {
	return writeFrameUntilStop(s, f, deadline, class, writeCancellation{})
}

func writeFrameUntilStop[T any](s *Session, f Frame, deadline <-chan T, class CLASSID, stop writeCancellation) (int, error) {
	resultCh, err := queueWriteFrame(s, f, deadline, class, stop)
	if err != nil {
		return 0, err
	}
	return waitWriteFrame(s, f.sid, resultCh, deadline, 0, stop)
}

func (s *Session) finishShaper() {
	err := io.ErrClosedPipe
	select {
	case <-s.chSocketWriteError:
		if s.socketWriteError != nil {
			err = s.socketWriteError
		}
	default:
	}
	s.writeReqLock.Lock()
	s.discardPendingWrites(err)
	s.writeReqLock.Unlock()
	close(s.chShaperDone)
}
