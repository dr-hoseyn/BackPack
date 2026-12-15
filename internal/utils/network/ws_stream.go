package network

import (
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/xtaci/smux"
)

// WebSocketStream carries an ordered byte stream in RFC 6455 binary messages.
// It adds no batching timer: a small write leaves immediately, while Gorilla's
// pooled 64 KiB writer coalesces the frame header with bulk data. smux owns one
// reader and one writer; its keepalives also keep control frames being read.
func WebSocketStream(conn *websocket.Conn) net.Conn {
	return &webSocketStream{conn: conn}
}

const WSMuxBinaryProtocol = "binary"

const (
	wsMuxWindowUpdateCommand = 4
	wsMuxWindowUpdateSize    = 8
	wsMuxSmallMessageSize    = 256
	wsMuxBulkReadWrite       = 8 << 10
	wsMuxBulkActivityWindow  = 100 * time.Millisecond
)

var wsMuxActivityEpoch = time.Now()

// Older peers did not frame their data. Select the format only after the
// authenticated upgrade has acknowledged the standard binary subprotocol.
func WSMuxStream(conn *websocket.Conn) net.Conn {
	if conn.Subprotocol() == WSMuxBinaryProtocol {
		return WebSocketStream(conn)
	}
	return conn.NetConn()
}

// WSMuxAnnouncementStream is only for the reverse server, which always follows
// OpenStream with the target address before relaying application data. Retain
// one copied SYN so it can share a WebSocket message with the target.
// Watched single-frame senders let unrelated streams pass during pairing.
// No timer or application data is buffered.
// Generic mux users must keep WSMuxStream: they may wait for AcceptStream before
// writing. Legacy raw peers retain their original immediate-write behavior.
func WSMuxAnnouncementStream(conn *websocket.Conn) net.Conn {
	if conn.Subprotocol() == WSMuxBinaryProtocol {
		return &webSocketStream{conn: conn, announceOpen: true}
	}
	return conn.NetConn()
}

// WSMuxAdmissionStream keeps smux writes behind the negotiated admission
// message. The caller resolves the gate on both successful and failed enqueue.
// The resolver reports whether it sent the acknowledgement.
func WSMuxAdmissionStream(conn *websocket.Conn) (net.Conn, func(bool) bool) {
	stream := &webSocketStream{conn: conn, announceOpen: true}
	stream.writeMu.Lock()
	return stream, func(accepted bool) bool {
		defer stream.writeMu.Unlock()
		if !accepted {
			stream.Close()
			return false
		}
		if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			stream.Close()
			return false
		}
		if err := conn.WriteMessage(websocket.BinaryMessage, []byte{wsMuxAdmitted}); err != nil {
			stream.Close()
			return false
		}
		if err := conn.SetWriteDeadline(time.Time{}); err != nil {
			stream.Close()
		} else if err := conn.NetConn().SetWriteDeadline(time.Time{}); err != nil {
			stream.Close()
		}
		return true
	}
}

type webSocketStream struct {
	conn           *websocket.Conn
	readMu         sync.Mutex
	readingMessage bool
	readErr        error
	writeMu        sync.Mutex
	closed         atomic.Bool
	writeErr       error // accessed only under writeMu
	closeOnce      sync.Once
	muxOwned       atomic.Bool
	// Only the writeMu owner reuses this scratch. It is small enough to
	// stage announcements and interactive frames without copying bulk data.
	smallMessage [wsMuxSmallMessageSize]byte
	announceOpen bool
	pairTarget   bool
	queueFrames  bool
	recordWriter *hybridRecordConn
	openPending  bool
	openFrame    [smuxHeaderSize]byte
	readBulk     wsMuxBulkSample // owned by readMu
	writeBulk    wsMuxBulkSample // owned by writeMu
	lastBulk     atomic.Int64
}

type wsMuxBulkSample struct {
	started time.Duration
	bytes   int
}

func (s *wsMuxBulkSample) add(now time.Duration, n int) bool {
	if s.bytes == 0 || now-s.started >= wsMuxBulkActivityWindow {
		s.started, s.bytes = now, 0
	}
	s.bytes += n
	if s.bytes < wsMuxBulkReadWrite {
		return false
	}
	s.bytes = 0
	return true
}

// WSMuxRecentBulk reports substantial recent traffic in either direction on a
// framed reverse WSSMux carrier. TCP's local send queue alone cannot see bulk
// traffic arriving from its peer. Raw and plain WebSocket carriers return nil.
func WSMuxRecentBulk(conn net.Conn) func() bool {
	if stream, ok := conn.(*webSocketStream); ok && stream.announceOpen {
		return stream.recentBulk
	}
	return nil
}

func (c *webSocketStream) recentBulk() bool {
	last := c.lastBulk.Load()
	return last != 0 && time.Since(wsMuxActivityEpoch)-time.Duration(last) < wsMuxBulkActivityWindow
}

// Keep a short byte sample per direction across WebSocket message boundaries.
// Small smux frames can occupy a carrier just as much as a large frame.
func (c *webSocketStream) observeBulk(sample *wsMuxBulkSample, n int) {
	now := time.Since(wsMuxActivityEpoch)
	if sample.add(now, n) {
		c.lastBulk.Store(int64(now))
	}
}

func (c *webSocketStream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()
	// WebSocket framing cannot resume after a read failure. Keep callers
	// from skipping a rejected message or repeatedly advancing the reader.
	if c.readErr != nil {
		return 0, c.readErr
	}
	for {
		if !c.readingMessage {
			kind, err := c.conn.NextMessage()
			if err != nil {
				c.readErr = err
				c.closeOnFailure()
				return 0, err
			}
			if kind != websocket.BinaryMessage {
				c.readErr = &net.OpError{Op: "read", Net: "websocket", Err: errWSBinaryRequired}
				c.closeOnFailure()
				return 0, c.readErr
			}
			c.readingMessage = true
		}
		n, err := c.conn.ReadMessagePayload(p)
		if c.announceOpen && n > 0 {
			c.observeBulk(&c.readBulk, n)
		}
		if err == io.EOF {
			c.readingMessage = false
			if n > 0 {
				return n, nil
			}
			continue
		}
		if err != nil {
			c.readingMessage = false
			c.readErr = err
			c.closeOnFailure()
		}
		return n, err
	}
}

func (c *webSocketStream) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return c.WriteBuffers([][]byte{p})
}

// WriteBuffers lets smux write its eight-byte header and payload into the same
// binary message without first copying them into a private 64 KiB/session
// staging buffer. All bytes are consumed synchronously before returning.
func (c *webSocketStream) WriteBuffers(v [][]byte) (int, error) {
	size := muxVectorBytes(v)
	if size == 0 {
		return 0, nil
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	if c.closed.Load() {
		return 0, net.ErrClosed
	}
	var prefix []byte
	if c.openPending {
		// A reverse open can lose its local connection to another
		// carrier while SYN waits in smux. Keep the copied SYN private
		// across unrelated traffic until its target or FIN arrives.
		flush := true
		if c.pairTarget && len(v) == 2 && len(v[0]) == smuxHeaderSize {
			h := v[0]
			if h[0] == c.openFrame[0] && h[1] != smuxSYN {
				flush = binary.LittleEndian.Uint32(h[4:]) == binary.LittleEndian.Uint32(c.openFrame[4:])
				if flush && h[1] == smuxFIN && h[2] == 0 && h[3] == 0 && len(v[1]) == 0 {
					// Matching FIN before announcement. Neither frame
					// has reached the peer, so retire both locally.
					c.openPending = false
					return size, nil
				}
			}
		}
		if flush {
			prefix = c.openFrame[:]
			c.openPending = false
		}
	} else if c.announceOpen && len(v) == 2 && len(v[0]) == smuxHeaderSize && len(v[1]) == 0 {
		header := v[0]
		if (header[0] == 1 || header[0] == 2) && header[1] == smuxSYN && header[2] == 0 && header[3] == 0 {
			// smux reuses its header as soon as this method returns. Never
			// retain the caller's slice, including on cancellation/failure.
			copy(c.openFrame[:], header)
			c.openPending = true
			return len(header), nil
		}
	}
	if c.announceOpen {
		c.observeBulk(&c.writeBulk, len(prefix)+size)
	}
	if len(v) == 2 && len(v[0]) == smuxHeaderSize {
		header, body := v[0], v[1]
		if len(body) == 0 && header[1] == smuxNOP && c.recordWriter != nil && c.recordWriter.ordinary {
			c.recordWriter.releaseRecordBuffer()
		}
		n := len(header) + len(body)
		update := len(body) == wsMuxWindowUpdateSize && header[0] == 2 &&
			header[1] == wsMuxWindowUpdateCommand && header[2] == wsMuxWindowUpdateSize && header[3] == 0
		if !c.announceOpen && (len(body) == 0 || update) {
			// Gorilla's WriteMessage allocates a writer on clients. Use
			// the existing synchronous path, preserving the all-or-error
			// count of these short control messages on a broken carrier.
			if _, err := c.conn.WriteUncompressedBinaryBuffers(nil, v); err != nil {
				return c.failWrite(0, err)
			}
			return n, nil
		}
		if prefix == nil && len(body) == 0 {
			return c.writeSmallMessage(header, n)
		}
		// Reverse WSSMux servers get Gorilla's allocation-free WriteMessage
		// fast path. Keep the vectored writer for bulk.
		if len(prefix)+n <= len(c.smallMessage) && c.announceOpen {
			message := append(c.smallMessage[:0], prefix...)
			message = append(message, header...)
			message = append(message, body...)
			return c.writeSmallMessage(message, n)
		}
	}
	// Gather encrypted records of this one message only. Always drain the
	// last record before reporting completion, including after a short write.
	burst := c.recordWriter
	if burst != nil && size > tlsRecordPlaintextSize {
		burst.startMessage(size)
	} else {
		burst = nil
	}
	n, err := c.conn.WriteUncompressedBinaryBuffers(prefix, v)
	if burst != nil {
		if flushErr := burst.endBurst(); err == nil && flushErr != nil {
			return c.failWrite(0, flushErr)
		}
	}
	if err != nil {
		// A broken frame cannot resume. Close the socket to wake an
		// otherwise idle reader and let the mux session retire.
		return c.failWrite(n, err)
	}
	return n, nil
}

func (c *webSocketStream) writeSmallMessage(message []byte, n int) (int, error) {
	if err := c.conn.WriteMessage(websocket.BinaryMessage, message); err != nil {
		return c.failWrite(0, err)
	}
	return n, nil
}

func (c *webSocketStream) failWrite(n int, err error) (int, error) {
	c.writeErr = err
	c.closeOnFailure()
	return n, err
}

// The mux watcher must receive the I/O error before starting physical close.
// Standalone streams still close immediately to interrupt their other direction.
func (c *webSocketStream) closeOnFailure() {
	if c.muxOwned.Load() {
		c.closed.Store(true)
		return
	}
	c.Close()
}

func (c *webSocketStream) Close() error {
	c.closed.Store(true)
	err := net.ErrClosed
	// Concurrent callers wait for the physical close to finish before returning.
	c.closeOnce.Do(func() { err = c.conn.Close() })
	return err
}
func (c *webSocketStream) LocalAddr() net.Addr  { return c.conn.LocalAddr() }
func (c *webSocketStream) RemoteAddr() net.Addr { return c.conn.RemoteAddr() }

// SetDeadline acts on the socket, rather than Gorilla's writer field, so an
// external cancellation/deadline can interrupt a blocked write without a race.
func (c *webSocketStream) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}
func (c *webSocketStream) SetReadDeadline(t time.Time) error {
	return c.conn.NetConn().SetReadDeadline(t)
}
func (c *webSocketStream) SetWriteDeadline(t time.Time) error {
	if d, ok := c.conn.NetConn().(interface{ setStreamWriteDeadline(time.Time) error }); ok {
		return d.setStreamWriteDeadline(t)
	}
	return c.conn.NetConn().SetWriteDeadline(t)
}

// writeOwned prepends the optional SYN and PSH to an exclusively owned
// payload. Finish all encrypted writes before reporting stream progress.
func (c *webSocketStream) writeOwned(header, storage []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	if c.closed.Load() {
		return 0, net.ErrClosed
	}
	start := smux.FrameHeadroom - len(header)
	copy(storage[start:], header)
	n := len(storage) - start
	// A paired LAN write can belong to a sibling of a pending open.
	// Both PSH frames in this private buffer have the same stream ID.
	if c.openPending && (!c.pairTarget ||
		binary.LittleEndian.Uint32(header[4:]) == binary.LittleEndian.Uint32(c.openFrame[4:])) {
		start -= len(c.openFrame)
		copy(storage[start:], c.openFrame[:])
		c.openPending = false
	}
	if c.announceOpen {
		c.observeBulk(&c.writeBulk, len(storage)-start)
	}
	var burst *hybridRecordConn
	if n > tlsRecordPlaintextSize {
		if layer := recordLayer(c.conn.NetConn()); layer != nil && !layer.ordinary {
			burst = layer
			burst.startMessage(n)
		}
	}
	err := c.conn.WriteOwnedBinary(storage[start-websocket.BinaryFrameHeadroom:])
	if burst != nil {
		if f := burst.endBurst(); err == nil {
			err = f
		}
	}
	if err != nil {
		return c.failWrite(0, err)
	}
	return n, nil
}
