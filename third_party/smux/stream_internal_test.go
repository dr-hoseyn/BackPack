package smux

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

type shortWriteWriter struct {
	n   int
	err error
}

func (w shortWriteWriter) Write(b []byte) (int, error) {
	return w.n, w.err
}

func TestStreamWriteToShortWrite(t *testing.T) {
	writeErr := errors.New("destination write failed")
	for _, version := range []int{1, 2} {
		for _, tc := range []shortWriteWriter{{n: 0}, {n: 3}, {n: 3, err: writeErr}} {
			t.Run(fmt.Sprintf("v%d/n=%d/error=%v", version, tc.n, tc.err), func(t *testing.T) {
				s := newUnitTestStream()
				s.sess.config.Version = version
				// Bound the wait if WriteTo incorrectly continues after the short write.
				s.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
				buf := defaultAllocator.Get(6)
				copy(*buf, "abcdef")
				s.pushBytes(buf)
				s.fin()

				n, gotErr := io.Copy(tc, s)
				wantErr := tc.err
				if wantErr == nil {
					wantErr = io.ErrShortWrite
				}
				if gotErr != wantErr {
					t.Fatalf("copy error = %v; want %v", gotErr, wantErr)
				}
				if n != int64(tc.n) {
					t.Fatalf("copied %d bytes; want %d", n, tc.n)
				}
			})
		}
	}
}

func TestStreamWriteToReturnsForcedClose(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			s := newUnitTestStream()
			s.sess.config.Version = version
			s.sessionClose()

			if _, err := s.WriteTo(io.Discard); err != io.ErrClosedPipe {
				t.Fatalf("WriteTo error = %v; want %v", err, io.ErrClosedPipe)
			}
		})

		t.Run(fmt.Sprintf("v%d-after-fin", version), func(t *testing.T) {
			s := newUnitTestStream()
			s.sess.config.Version = version
			s.fin()
			s.writeClosedOnce.Do(func() { close(s.chWriteClosed) })
			s.tryHalfCloseCleanup()
			if err := s.Close(); err != io.ErrClosedPipe {
				t.Fatalf("Close error = %v; want %v", err, io.ErrClosedPipe)
			}

			if _, err := s.WriteTo(io.Discard); err != io.ErrClosedPipe {
				t.Fatalf("WriteTo error after forced close = %v; want %v", err, io.ErrClosedPipe)
			}
		})
	}
}

func TestStreamReadReturnsForcedClose(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			s := newUnitTestStream()
			s.sess.config.Version = version
			s.sessionClose()

			if _, err := s.Read(make([]byte, 1)); err != io.ErrClosedPipe {
				t.Fatalf("Read error = %v; want %v", err, io.ErrClosedPipe)
			}
		})
	}
}

func TestSessionCloseRecyclesStreamBuffers(t *testing.T) {
	s := newUnitTestStream()
	s.PreserveCompletedReads()
	conn, peer := net.Pipe()
	defer peer.Close()
	s.sess.conn = conn
	s.sess.die = make(chan struct{})
	s.sess.chAccepts = make(chan *stream, 1)
	atomic.StoreInt32(&s.sess.bucket, int32(s.sess.config.MaxReceiveBuffer))
	s.sess.chAccepts <- s

	buf := defaultAllocator.Get(6)
	copy(*buf, "abcdef")
	s.pushBytes(buf)
	atomic.AddInt32(&s.sess.bucket, -6)

	if err := s.sess.Close(); err != nil {
		t.Fatal("session close failed:", err)
	}

	s.bufferLock.Lock()
	buffered := s.bufferRing.len()
	s.bufferLock.Unlock()
	if buffered != 0 {
		t.Fatalf("session close left %d buffers", buffered)
	}
	if len(s.sess.streams) != 0 {
		t.Fatalf("session close left %d streams", len(s.sess.streams))
	}
	if len(s.sess.chAccepts) != 0 {
		t.Fatalf("session close left %d pending accepts", len(s.sess.chAccepts))
	}
	if got := atomic.LoadInt32(&s.sess.bucket); got != int32(s.sess.config.MaxReceiveBuffer) {
		t.Fatalf("receive bucket = %d; want %d", got, s.sess.config.MaxReceiveBuffer)
	}
}

func TestSessionCloseReleasesCompletedReceiveBuffers(t *testing.T) {
	for _, version := range []int{1, 2} {
		for _, deliver := range []bool{false, true} {
			t.Run(fmt.Sprintf("v%d/deliver=%t", version, deliver), func(t *testing.T) {
				s := newUnitTestStream()
				sess := s.sess
				conn, peer := net.Pipe()
				defer peer.Close()
				sess.conn = conn
				sess.config.Version = version
				sess.die = make(chan struct{})
				s.PreserveCompletedReads()

				for _, payload := range []string{"buffered ", "reply"} {
					buf := defaultAllocator.Get(len(payload))
					copy(*buf, payload)
					s.pushBytes(buf)
				}
				const want = "buffered reply"
				capacity := int32(sess.config.MaxReceiveBuffer)
				atomic.StoreInt32(&sess.bucket, capacity-int32(len(want)))
				s.fin()
				sess.notifyReadError(errors.New("carrier lost"))
				if err := sess.Close(); err != nil {
					t.Fatal(err)
				}
				if sess.streams[s.id] != s {
					t.Fatal("session dropped a reply after receiving its FIN")
				}
				if version == 2 {
					atomic.StoreUint32(&s.peerWindow, 0)
					s.SetWriteDeadline(time.Now().Add(time.Second))
					if _, err := s.Write([]byte("request")); err != io.ErrClosedPipe {
						t.Fatalf("write with an exhausted peer window after carrier loss = %v", err)
					}
				}
				if deliver {
					got, err := io.ReadAll(s)
					if err != nil || string(got) != want {
						t.Fatalf("retained reply = %q, %v", got, err)
					}
				}
				_ = s.Close()
				if len(sess.streams) != 0 || s.bufferRing.len() != 0 {
					t.Fatalf("closed reply left %d streams and %d receive buffers", len(sess.streams), s.bufferRing.len())
				}
				if got := atomic.LoadInt32(&sess.bucket); got != capacity {
					t.Fatalf("receive bucket = %d, want %d", got, capacity)
				}
			})
		}
	}
}

func TestSessionCloseDrainsPendingWriteRequests(t *testing.T) {
	cfg := DefaultConfig()
	cfg.KeepAliveDisabled = true
	conn, peer := net.Pipe()
	defer peer.Close()

	sess := newSession(cfg, conn, true)
	for range 32 {
		frame := newFrame(byte(cfg.Version), cmdPSH, 1)
		frame.data = make([]byte, cfg.MaxFrameSize)
		sess.shaper <- writeRequest{
			class:  CLSDATA,
			frame:  frame,
			result: make(chan writeResult, 1),
		}
	}

	if err := sess.Close(); err != nil {
		t.Fatal("session close failed:", err)
	}
	if got := len(sess.shaper); got != 0 {
		t.Fatalf("session close left %d requests in shaper channel", got)
	}
	if got := sess.sq.Len(); got != 0 {
		t.Fatalf("session close left %d requests in shaper queue", got)
	}
}

type delayedWriteErrorConn struct {
	net.Conn
	started chan struct{}
	release <-chan struct{}
	err     error
}

func (c *delayedWriteErrorConn) Write([]byte) (int, error) {
	select {
	case c.started <- struct{}{}:
	default:
	}
	<-c.release
	return 0, c.err
}

type shortWriteConn struct {
	net.Conn
	writeN int
}

func (c *shortWriteConn) Write(p []byte) (int, error) {
	if c.writeN < 0 {
		return 0, nil
	}
	if c.writeN > len(p) {
		return len(p), nil
	}
	return c.writeN, nil
}

type shortWriteBuffersConn struct {
	net.Conn
	writeN     int
	writeErr   error
	writeCalls atomic.Int32
}

func (c *shortWriteBuffersConn) WriteBuffers(v [][]byte) (int, error) {
	c.writeCalls.Add(1)
	total := 0
	for _, b := range v {
		total += len(b)
	}
	if c.writeN > total {
		return total, c.writeErr
	}
	if c.writeN < 0 {
		return 0, c.writeErr
	}
	return c.writeN, c.writeErr
}

func TestSocketWriteErrorDrainsPendingWriteRequests(t *testing.T) {
	cfg := DefaultConfig()
	cfg.KeepAliveDisabled = true
	conn, peer := net.Pipe()
	defer peer.Close()

	writeErr := errors.New("write failed")
	release := make(chan struct{})
	wrapped := &delayedWriteErrorConn{
		Conn:    conn,
		started: make(chan struct{}, 1),
		release: release,
		err:     writeErr,
	}
	sess := newSession(cfg, wrapped, true)
	sess.shaper <- writeRequest{
		frame:  newFrame(byte(cfg.Version), cmdPSH, 1),
		result: make(chan writeResult, 1),
	}
	select {
	case <-wrapped.started:
	case <-time.After(time.Second):
		t.Fatal("sendLoop did not start writing")
	}

	for range 32 {
		frame := newFrame(byte(cfg.Version), cmdPSH, 1)
		frame.data = make([]byte, cfg.MaxFrameSize)
		sess.shaper <- writeRequest{
			class:  CLSDATA,
			frame:  frame,
			result: make(chan writeResult, 1),
		}
	}
	close(release)

	select {
	case <-sess.chShaperDone:
	case <-time.After(time.Second):
		t.Fatal("shaperLoop did not stop after the socket write error")
	}
	if got := len(sess.shaper); got != 0 {
		t.Fatalf("socket write error left %d requests in shaper channel", got)
	}
	if got := sess.sq.Len(); got != 0 {
		t.Fatalf("socket write error left %d requests in shaper queue", got)
	}
	if err := sess.Close(); err != nil {
		t.Fatal("session close failed:", err)
	}
}

func TestWriteFrameInternalShortWriteReturnsError(t *testing.T) {
	cfg := DefaultConfig()
	cfg.KeepAliveDisabled = true
	conn, peer := net.Pipe()
	defer peer.Close()

	wrapped := &shortWriteConn{Conn: conn, writeN: headerSize + 1}
	sess := newSession(cfg, wrapped, true)
	defer sess.Close()

	frame := newFrame(byte(cfg.Version), cmdPSH, 1)
	frame.data = []byte("payload")
	n, err := writeFrameInternal[struct{}](sess, frame, nil, CLSDATA)
	if err != io.ErrShortWrite {
		t.Fatalf("writeFrameInternal error = %v; want %v", err, io.ErrShortWrite)
	}
	if n < 0 || n > len(frame.data) {
		t.Fatalf("writeFrameInternal n = %d; want within [0,%d]", n, len(frame.data))
	}

	select {
	case <-sess.chSocketWriteError:
	case <-time.After(time.Second):
		t.Fatal("short write did not notify socket write error")
	}
}

func TestWriteFrameInternalShortWriteFromWriteBuffersReturnsError(t *testing.T) {
	cfg := DefaultConfig()
	cfg.KeepAliveDisabled = true
	conn, peer := net.Pipe()
	defer peer.Close()

	wrapped := &shortWriteBuffersConn{
		Conn:   conn,
		writeN: headerSize + 1, // only one payload byte reported written
	}
	sess := newSession(cfg, wrapped, true)
	defer sess.Close()

	frame := newFrame(byte(cfg.Version), cmdPSH, 1)
	frame.data = []byte("payload")
	n, err := writeFrameInternal[struct{}](sess, frame, nil, CLSDATA)
	if err != io.ErrShortWrite {
		t.Fatalf("writeFrameInternal error = %v; want %v", err, io.ErrShortWrite)
	}
	if n < 0 || n > len(frame.data) {
		t.Fatalf("writeFrameInternal n = %d; want within [0,%d]", n, len(frame.data))
	}
	if calls := wrapped.writeCalls.Load(); calls == 0 {
		t.Fatal("WriteBuffers was not used")
	}

	select {
	case <-sess.chSocketWriteError:
	case <-time.After(time.Second):
		t.Fatal("short WriteBuffers did not notify socket write error")
	}
}

func TestWriteFrameInternalWriteBuffersErrorPreserved(t *testing.T) {
	cfg := DefaultConfig()
	cfg.KeepAliveDisabled = true
	conn, peer := net.Pipe()
	defer peer.Close()

	wantErr := errors.New("synthetic writebuffers failure")
	wrapped := &shortWriteBuffersConn{
		Conn:     conn,
		writeN:   headerSize + 1,
		writeErr: wantErr,
	}
	sess := newSession(cfg, wrapped, true)
	defer sess.Close()

	frame := newFrame(byte(cfg.Version), cmdPSH, 1)
	frame.data = []byte("payload")
	if _, err := writeFrameInternal[struct{}](sess, frame, nil, CLSDATA); err != wantErr {
		t.Fatalf("writeFrameInternal error = %v; want %v", err, wantErr)
	}
}

func TestNotifyWriteErrorDoesNotWaitForWriteAdmissionLock(t *testing.T) {
	sess := &Session{chSocketWriteError: make(chan struct{})}
	sess.writeReqLock.Lock()
	done := make(chan struct{})
	writeErr := errors.New("write failed")
	go func() {
		sess.notifyWriteError(writeErr)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		sess.writeReqLock.Unlock()
		t.Fatal("write error notification blocked on write admission lock")
	}
	sess.writeReqLock.Unlock()

	select {
	case <-sess.chSocketWriteError:
	default:
		t.Fatal("write error notification did not close the error channel")
	}
	if got := sess.socketWriteError; got != writeErr {
		t.Fatalf("stored write error = %v; want %v", got, writeErr)
	}
}

func TestDiscardPendingWritesSignalsWaitingWriters(t *testing.T) {
	sess := &Session{
		shaper: make(chan writeRequest, 2),
		sq:     NewShaperQueue(),
	}

	reqInChannel := writeRequest{
		frame:  newFrame(2, cmdPSH, 1),
		result: make(chan writeResult, 1),
	}
	reqInQueue := writeRequest{
		frame:  newFrame(2, cmdPSH, 2),
		result: make(chan writeResult, 1),
	}
	sess.shaper <- reqInChannel
	sess.sq.Push(reqInQueue)

	wantErr := errors.New("synthetic write error")
	sess.discardPendingWrites(wantErr)

	select {
	case res := <-reqInChannel.result:
		if res.err != wantErr {
			t.Fatalf("channel request error = %v; want %v", res.err, wantErr)
		}
	case <-time.After(time.Second):
		t.Fatal("channel request did not receive completion signal")
	}

	select {
	case res := <-reqInQueue.result:
		if res.err != wantErr {
			t.Fatalf("queue request error = %v; want %v", res.err, wantErr)
		}
	case <-time.After(time.Second):
		t.Fatal("queue request did not receive completion signal")
	}
}

// stopTimer stops the supplied timer and drains its channel if needed.
func stopTimer(t *time.Timer) {
	if t == nil {
		return
	}
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}

func TestWriteFrameInternalDoesNotTimeoutWhenPendingWriteDiscarded(t *testing.T) {
	cfg := DefaultConfig()
	sess := &Session{
		config:             cfg,
		shaper:             make(chan writeRequest, 1),
		sq:                 NewShaperQueue(),
		die:                make(chan struct{}),
		chSocketReadError:  make(chan struct{}),
		chSocketWriteError: make(chan struct{}),
		chProtoError:       make(chan struct{}),
	}

	deadline := time.NewTimer(5 * time.Second)
	defer stopTimer(deadline)

	done := make(chan error, 1)
	go func() {
		_, err := writeFrameInternal(sess, newFrame(byte(cfg.Version), cmdPSH, 1), deadline.C, CLSDATA)
		done <- err
	}()

	waitQueued := time.NewTimer(time.Second)
	defer stopTimer(waitQueued)
	for len(sess.shaper) == 0 {
		select {
		case <-waitQueued.C:
			t.Fatal("write request was not queued in time")
		default:
			time.Sleep(time.Millisecond)
		}
	}

	wantErr := errors.New("drained while closing")
	sess.discardPendingWrites(wantErr)

	select {
	case err := <-done:
		if err != wantErr {
			t.Fatalf("writeFrameInternal error = %v; want %v", err, wantErr)
		}
	case <-time.After(time.Second):
		t.Fatal("writeFrameInternal blocked after pending write was discarded")
	}
}

func TestRecvLoopDoesNotAddStreamAfterSessionClose(t *testing.T) {
	cfg := DefaultConfig()
	conn, peer := net.Pipe()
	defer peer.Close()

	sess := &Session{
		conn:               conn,
		config:             cfg,
		streams:            make(map[uint32]*stream),
		bucket:             int32(cfg.MaxReceiveBuffer),
		bucketNotify:       make(chan struct{}, 1),
		die:                make(chan struct{}),
		chAccepts:          make(chan *stream, 1),
		chSocketReadError:  make(chan struct{}),
		chSocketWriteError: make(chan struct{}),
		chProtoError:       make(chan struct{}),
	}
	recvDone := make(chan struct{})
	go func() {
		sess.recvLoop()
		close(recvDone)
	}()

	sess.streamLock.Lock()
	var hdr rawHeader
	hdr[0] = byte(cfg.Version)
	hdr[1] = cmdSYN
	binary.LittleEndian.PutUint32(hdr[4:], 123)
	writeDone := make(chan error, 1)
	go func() {
		_, err := peer.Write(hdr[:])
		writeDone <- err
	}()
	select {
	case err := <-writeDone:
		if err != nil {
			sess.streamLock.Unlock()
			t.Fatal("write SYN failed:", err)
		}
	case <-time.After(time.Second):
		sess.streamLock.Unlock()
		t.Fatal("recvLoop did not read SYN header")
	}

	sess.closed.Store(1)
	close(sess.die)
	sess.streamLock.Unlock()
	peer.Close()

	select {
	case <-recvDone:
	case <-time.After(time.Second):
		t.Fatal("recvLoop did not exit after peer close")
	}

	sess.streamLock.Lock()
	defer sess.streamLock.Unlock()
	if len(sess.streams) != 0 {
		t.Fatalf("closed session retained %d streams", len(sess.streams))
	}
	if len(sess.chAccepts) != 0 {
		t.Fatalf("closed session retained %d pending accepts", len(sess.chAccepts))
	}
}

func newUnitTestStream() *stream {
	cfg := DefaultConfig()
	sess := &Session{
		config:             cfg,
		streams:            make(map[uint32]*stream),
		chSocketReadError:  make(chan struct{}),
		chSocketWriteError: make(chan struct{}),
		chProtoError:       make(chan struct{}),
		bucketNotify:       make(chan struct{}, 1),
	}
	st := newStream(1, cfg.MaxFrameSize, sess)
	sess.streams[st.id] = st
	return st
}

func TestStreamWaitReadTimeout(t *testing.T) {
	s := newUnitTestStream()
	s.readDeadline.Set(time.Now().Add(20 * time.Millisecond))
	if err := s.waitRead(); err != ErrTimeout {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}
}

func TestStreamWaitReadFinWithBufferedData(t *testing.T) {
	s := newUnitTestStream()
	buf := []byte("abc")
	s.pushBytes(&buf)

	s.fin()
	if err := s.waitRead(); err != nil {
		t.Fatalf("expected nil after fin with buffered data, got %v", err)
	}

	readBuf := make([]byte, 3)
	n, err := s.tryReadV1(readBuf, false)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if n != 3 {
		t.Fatalf("expected 3 bytes, got %d", n)
	}
	if !bytes.Equal(readBuf, []byte("abc")) {
		t.Fatalf("read mismatch: %q", readBuf)
	}
}

func TestStreamReadCoalescedConsumesReadyBuffersBeforeFIN(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			s := newUnitTestStream()
			s.sess.config.Version = version
			s.numRead = 1                     // The regular first-read window update has already run.
			s.windowUpdateThreshold = 1 << 20 // The unit fixture has no send loop.
			const piece = 32752
			want := bytes.Repeat([]byte{1}, piece)
			want = append(want, bytes.Repeat([]byte{2}, piece)...)
			for _, data := range [][]byte{want[:piece], want[piece:], {3}} {
				buf := defaultAllocator.Get(len(data))
				copy(*buf, data)
				s.pushBytes(buf)
			}
			s.fin()

			buf := make([]byte, 64<<10)
			n, err := s.ReadCoalesced(buf)
			if err != nil || n != len(want) || !bytes.Equal(buf[:n], want) {
				t.Fatalf("coalesced read = %d bytes, %v; want two queued pieces in order", n, err)
			}
			if got := atomic.LoadInt32(&s.sess.bucket); int(got) != n {
				t.Fatalf("receive credit returned = %d; want %d", got, n)
			}
			if n, err := s.ReadCoalesced(buf); n != 1 || err != nil || buf[0] != 3 {
				t.Fatalf("third piece = %d bytes, %v; want one final byte before EOF", n, err)
			}
			if n, err := s.ReadCoalesced(buf); n != 0 || err != io.EOF {
				t.Fatalf("read after draining FIN = %d, %v; want EOF", n, err)
			}
		})
	}
}

func TestStreamReadCoalescedLeavesShortSecondPieceQueued(t *testing.T) {
	s := newUnitTestStream()
	s.pushBytes(defaultAllocator.Get(32752))
	s.pushBytes(defaultAllocator.Get(128))
	s.fin()
	buf := make([]byte, 64<<10)
	if n, err := s.ReadCoalesced(buf); n != 32752 || err != nil {
		t.Fatalf("read = %d bytes, %v; want only the first piece", n, err)
	}
	if n, err := s.ReadCoalesced(buf); n != 128 || err != nil {
		t.Fatalf("read = %d bytes, %v; want the queued short piece", n, err)
	}
}

func TestStreamReadCoalescedDoesNotWaitForAnotherBuffer(t *testing.T) {
	s := newUnitTestStream()
	piece := defaultAllocator.Get(32752)
	s.pushBytes(piece)
	if err := s.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := s.ReadCoalesced(make([]byte, 64<<10)); n != 32752 || err != nil {
		t.Fatalf("single ready buffer = %d bytes, %v; want immediate read", n, err)
	}
}

func TestStreamReadCoalescedDoesNotBringForwardAWindowUpdate(t *testing.T) {
	s := newUnitTestStreamV2()
	const piece = 32 << 10
	s.numRead = 1
	s.windowUpdateThreshold = 2 * piece
	for range 2 {
		s.pushBytes(defaultAllocator.Get(piece))
	}
	// This fixture has no sender to complete a window update.
	if err := s.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2*piece)
	if n, err := s.ReadCoalesced(buf); n != piece || err != nil {
		t.Fatalf("read before window update = %d bytes, %v; want one ready piece", n, err)
	}
	if s.windowUpdatePending.Load() {
		t.Fatal("first piece triggered an early window update")
	}
	if n, err := s.ReadCoalesced(buf); n != piece || err != nil {
		t.Fatalf("read at window update = %d bytes, %v; want one ready piece", n, err)
	}
	if !s.windowUpdatePending.Load() {
		t.Fatal("second piece did not trigger a window update")
	}
}

func TestStreamWaitReadHalfCloseWithBufferedData(t *testing.T) {
	s := newUnitTestStream()
	buf := []byte("abc")
	s.pushBytes(&buf)

	s.fin()
	s.writeClosedOnce.Do(func() { close(s.chWriteClosed) })
	s.tryHalfCloseCleanup()

	if err := s.waitRead(); err != nil {
		t.Fatalf("expected nil for buffered half-close stream, got %v", err)
	}
}

func TestStreamWaitReadHalfCloseDrainedEOF(t *testing.T) {
	s := newUnitTestStream()
	s.fin()
	s.writeClosedOnce.Do(func() { close(s.chWriteClosed) })
	s.tryHalfCloseCleanup()

	if err := s.waitRead(); err != io.EOF {
		t.Fatalf("expected io.EOF for drained half-close stream, got %v", err)
	}
}

func TestStreamRecycleTokens(t *testing.T) {
	s := newUnitTestStream()
	b1 := []byte("hello")
	b2 := []byte("world!")
	s.pushBytes(&b1)
	s.pushBytes(&b2)

	n := s.recycleTokens()
	if n != len(b1)+len(b2) {
		t.Fatalf("unexpected recycled bytes: %d", n)
	}
	if s.bufferRing.len() != 0 {
		t.Fatalf("expected empty buffer ring, got %d", s.bufferRing.len())
	}
}

func TestStreamRecycleTokensShrinksBufferRing(t *testing.T) {
	s := newUnitTestStream()
	for i := range defaultBufferRingCapacity * 2 {
		buf := defaultAllocator.Get(1)
		(*buf)[0] = byte(i)
		s.pushBytes(buf)
	}
	if len(s.bufferRing.bufs) <= defaultBufferRingCapacity {
		t.Fatal("expected buffer ring to grow")
	}

	if n := s.recycleTokens(); n != defaultBufferRingCapacity*2 {
		t.Fatalf("recycled %d bytes; want %d", n, defaultBufferRingCapacity*2)
	}
	if cap := len(s.bufferRing.bufs); cap != defaultBufferRingCapacity {
		t.Fatalf("buffer ring capacity = %d; want %d", cap, defaultBufferRingCapacity)
	}
}

func TestStreamUpdateNotifiesWriter(t *testing.T) {
	s := newUnitTestStream()
	s.update(7, 9)

	if got := s.peerConsumed.Load(); got != 7 {
		t.Fatalf("peerConsumed mismatch: %d", got)
	}
	if got := atomic.LoadUint32(&s.peerWindow); got != 9 {
		t.Fatalf("peerWindow mismatch: %d", got)
	}

	select {
	case <-s.chWriterWakeup:
		// ok
	default:
		t.Fatal("expected writer wakeup after the window update")
	}
}

func TestStreamSetDeadlineWakesUp(t *testing.T) {
	s := newUnitTestStream()
	if err := s.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("SetDeadline failed: %v", err)
	}

	select {
	case <-s.chReaderWakeup:
		// ok
	default:
		t.Fatal("expected reader wakeup")
	}

	select {
	case <-s.chWriterWakeup:
		// ok
	default:
		t.Fatal("expected writer wakeup")
	}
}

func TestStreamWaitReadClosed(t *testing.T) {
	s := newUnitTestStream()
	close(s.die)
	if err := s.waitRead(); err != io.ErrClosedPipe {
		t.Fatalf("expected io.ErrClosedPipe, got %v", err)
	}
}

func TestSendWindowUpdateTimeout(t *testing.T) {
	cfg := DefaultConfig()
	sess := &Session{
		config:             cfg,
		streams:            make(map[uint32]*stream),
		chSocketReadError:  make(chan struct{}),
		chSocketWriteError: make(chan struct{}),
		chProtoError:       make(chan struct{}),
		bucketNotify:       make(chan struct{}, 1),
		shaper:             nil,
		die:                make(chan struct{}),
	}
	st := newStream(1, cfg.MaxFrameSize, sess)
	st.readDeadline.Set(time.Now().Add(-time.Second))

	if err := st.sendWindowUpdate(1); err != ErrTimeout {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}
}

func TestStopTimer(t *testing.T) {
	stopTimer(nil)

	timer := time.NewTimer(time.Nanosecond)
	<-timer.C
	stopTimer(timer)

	active := time.NewTimer(time.Second)
	stopTimer(active)
}

func TestNewBufferRingMinCapacity(t *testing.T) {
	r := newBufferRing(0)
	if len(r.bufs) != 1 {
		t.Fatalf("expected capacity 1, got %d", len(r.bufs))
	}
}

func newUnitTestStreamV2() *stream {
	cfg := DefaultConfig()
	cfg.Version = 2
	sess := &Session{
		config:             cfg,
		streams:            make(map[uint32]*stream),
		chSocketReadError:  make(chan struct{}),
		chSocketWriteError: make(chan struct{}),
		chProtoError:       make(chan struct{}),
		bucketNotify:       make(chan struct{}, 1),
		die:                make(chan struct{}),
	}
	st := newStream(1, cfg.MaxFrameSize, sess)
	sess.streams[st.id] = st
	return st
}

func TestWriteV2ClosedPipe(t *testing.T) {
	s := newUnitTestStreamV2()
	close(s.chWriteClosed)

	if _, err := s.writeV2([]byte("x")); err != io.ErrClosedPipe {
		t.Fatalf("expected io.ErrClosedPipe, got %v", err)
	}
}

func TestWriteV2ConsumedError(t *testing.T) {
	s := newUnitTestStreamV2()
	s.peerConsumed.Store(10)
	s.numWritten.Store(0)
	atomic.StoreUint32(&s.peerWindow, 0)

	if _, err := s.writeV2([]byte("x")); err != ErrConsumed {
		t.Fatalf("expected ErrConsumed, got %v", err)
	}
}

func TestWriteV2TimeoutWhenWindowZero(t *testing.T) {
	s := newUnitTestStreamV2()
	atomic.StoreUint32(&s.peerWindow, 0)
	s.writeDeadline.Set(time.Now().Add(-time.Second))

	if _, err := s.writeV2([]byte("data")); err != ErrTimeout {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}
}

func TestWriteV2CounterWraparound(t *testing.T) {
	config := DefaultConfig()
	config.Version = 2
	clientConn, serverConn := net.Pipe()
	clientSession, err := Client(clientConn, config)
	if err != nil {
		t.Fatal(err)
	}
	defer clientSession.Close()
	serverSession, err := Server(serverConn, config)
	if err != nil {
		t.Fatal(err)
	}
	defer serverSession.Close()

	clientStream, err := clientSession.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	serverStream, err := serverSession.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}

	const transferSize = 512 << 10
	// Model an existing transfer just below 4 GiB, then send through the wrap.
	start := ^uint32(0) - 1023
	clientStream.numWritten.Store(start)
	clientStream.peerConsumed.Store(start)
	atomic.StoreUint32(&serverStream.numRead, start)

	payload := bytes.Repeat([]byte{0x5a}, transferSize)
	writeDone := make(chan error, 1)
	go func() {
		n, err := clientStream.Write(payload)
		if err == nil && n != len(payload) {
			err = io.ErrShortWrite
		}
		writeDone <- err
	}()

	received := make([]byte, len(payload))
	if _, err := io.ReadFull(serverStream, received); err != nil {
		t.Fatal("read across counter wraparound:", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatal("write across counter wraparound:", err)
	}
	if !bytes.Equal(received, payload) {
		t.Fatal("payload changed across counter wraparound")
	}

	want := start + uint32(transferSize)
	if want >= start {
		t.Fatal("test transfer did not cross the uint32 boundary")
	}
	if got := clientStream.numWritten.Load(); got != want {
		t.Fatalf("numWritten = %d; want %d", got, want)
	}

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		if got := clientStream.peerConsumed.Load(); got == want {
			break
		}
		select {
		case <-clientStream.chWriterWakeup:
		case <-timer.C:
			t.Fatalf("peerConsumed = %d; want %d", clientStream.peerConsumed.Load(), want)
		}
	}
}

func TestV2FullyConsumedWindowIsAcknowledgedAtRollover(t *testing.T) {
	for _, readWith := range []string{"Read", "WriteTo"} {
		t.Run(readWith, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.Version = 2
			cfg.MaxStreamBuffer = 4096
			senderConn, receiverConn := net.Pipe()
			t.Cleanup(func() { senderConn.Close(); receiverConn.Close() })
			sender, err := Client(senderConn, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { sender.Close() })
			receiver, err := Server(receiverConn, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { receiver.Close() })
			out, err := sender.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			in, err := receiver.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}

			// Start at an acknowledged position one full window before rollover.
			start := ^uint32(0) - uint32(cfg.MaxStreamBuffer) + 1
			out.numWritten.Store(start)
			out.peerConsumed.Store(start)
			out.peerWindow = uint32(cfg.MaxStreamBuffer)
			in.numRead = start
			deadline := time.Now().Add(time.Second)
			out.SetWriteDeadline(deadline)
			in.SetReadDeadline(deadline)

			want := bytes.Repeat([]byte{0x5a}, cfg.MaxStreamBuffer+1)
			written := make(chan error, 1)
			go func() {
				_, err := out.Write(want)
				if err == nil {
					err = out.CloseWrite()
				}
				written <- err
			}()

			var got []byte
			if readWith == "Read" {
				got = make([]byte, len(want))
				var n int
				n, err = io.ReadFull(in, got)
				got = got[:n]
			} else {
				var dst bytes.Buffer
				_, err = in.WriteTo(&dst)
				got = dst.Bytes()
			}
			if writeErr := <-written; err != nil || writeErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("read %d/%d bytes through rollover, read error %v, write error %v", len(got), len(want), err, writeErr)
			}
		})
	}
}

func TestInvalidCreditPreservesWrittenPrefix(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Version = 2
	a, b := net.Pipe()
	defer b.Close()
	client, e := Client(a, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer client.Close()
	server, e := Server(b, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer server.Close()
	out, e := client.OpenStream()
	if e != nil {
		t.Fatal(e)
	}
	in, e := server.AcceptStream()
	if e != nil {
		t.Fatal(e)
	}
	// Only the first three bytes fit. Inject invalid credit after receiving them.
	atomic.StoreUint32(&out.peerWindow, 3)
	out.SetWriteDeadline(time.Now().Add(2 * time.Second))
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if n, err := out.Write([]byte("abcdef")); n != 3 || err != ErrConsumed {
			t.Errorf("prefix=%d err=%v", n, err)
		}
	}()
	// Wait for delivery without reading or issuing any real window update.
	select {
	case <-in.chReaderWakeup:
	case <-timer.C:
		t.Fatal("no prefix")
	}
	out.update(4, 3)
	<-done
}

// The writer publishes its per-frame result before signaling a broken
// carrier. If both events are ready, select may pick either notification.
// Neither the whole admitted buffer nor zero is the partial byte count.
func TestCompletedFrameWinsShutdown(t *testing.T) {
	cause := errors.New("partial carrier write")
	ready := make(chan struct{})
	close(ready)
	for _, event := range []string{"write-error", "session", "abort", "peer", "timeout"} {
		t.Run(event, func(t *testing.T) {
			s := &Session{}
			var stop writeCancellation
			var deadline <-chan struct{}
			switch event {
			case "write-error":
				s.chSocketWriteError = ready
				s.socketWriteError = cause
			case "session":
				s.die = ready
			case "abort":
				stop.local = ready
			case "peer":
				stop.peer = ready
			case "timeout":
				deadline = ready
			}
			for range 64 {
				ch := make(chan writeResult, 1)
				ch <- writeResult{n: 3, err: cause}
				if n, e := waitWriteFrame(s, 1, ch, deadline, 7, stop); n != 3 || e != cause {
					t.Fatalf("got (%d,%v), want (3,%v)", n, e, cause)
				}
			}
		})
	}
}

func TestPendingFrameDeadlineKeepsSenderOwnership(t *testing.T) {
	ch := make(chan writeResult, 1)
	deadline := make(chan struct{})
	close(deadline)
	if n, e := waitWriteFrame(&Session{}, 1, ch, deadline, 7, writeCancellation{}); n != 7 || e != ErrTimeout {
		t.Fatal(n, e)
	}
	// The sender can still publish without blocking or racing a new user.
	ch <- writeResult{n: 7}
}
