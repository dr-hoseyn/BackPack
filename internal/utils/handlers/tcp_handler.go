package handlers

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"syscall"
	"time"

	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/traffic"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/sirupsen/logrus"
	"github.com/xtaci/smux"
)

// RelayReadFrames aligns large source reads to whole destination frames.
// WSSMux also supplies its session's buffer budget for both directions.
type RelayReadFrames struct {
	From   int // from -> to
	To     int // to -> from
	Budget *MuxRelayBufferBudget
	// HalfClose bounds how long a half-closed relay may make no progress in
	// either direction before both ends are closed. Zero (the default) keeps
	// the previous behaviour of waiting indefinitely for the surviving
	// direction. It exists because a half-closed stream whose far peer vanished
	// without a FIN otherwise blocks in Read (or in a Write the peer never
	// drains) for the life of the tunnel, holding the socket and whatever the
	// kernel has buffered for it until a full restart. Successful writes
	// reset the idle window.
	HalfClose time.Duration
	// MuxProgress reports frames sent inside a still-in-progress smux Write.
	MuxProgress *network.MuxWriteProgress
	// WSMuxBackend enables loopback receive-window refresh on the WSSMux client.
	WSMuxBackend bool
	// MuxCarrierDone signals that the physical mux session has closed.
	MuxCarrierDone <-chan struct{}
	// MuxOwnerDone ends any final local delivery when the tunnel owner stops.
	MuxOwnerDone <-chan struct{}
}

func TCPConnectionHandler(ctx context.Context, proxyProtocol bool, from net.Conn, to net.Conn, logger *logrus.Logger, usage *traffic.Usage, remotePort int, sniffer bool, frames ...RelayReadFrames) {
	var sizes RelayReadFrames
	if len(frames) != 0 {
		sizes = frames[0]
	}
	var replyDone chan struct{}
	var muxTCP *muxRelayTCP
	if sizes.MuxCarrierDone != nil {
		from = wrapMuxRelayTCP(from, sizes.MuxCarrierDone)
		to = wrapMuxRelayTCP(to, sizes.MuxCarrierDone)
		fromLocal, fromTCP := from.(*muxRelayTCP)
		toLocal, toTCP := to.(*muxRelayTCP)
		if fromTCP {
			fromLocal.mux, _ = relayConn(to).(*smux.Stream)
			muxTCP = fromLocal
		} else if toTCP {
			toLocal.mux, _ = relayConn(from).(*smux.Stream)
			toLocal.backend = sizes.WSMuxBackend && toLocal.mux != nil
			muxTCP = toLocal
		}
		if muxTCP != nil && muxTCP.mux != nil {
			muxTCP.mux.PreserveCompletedReads()
			replyDone = make(chan struct{})
		}
	}
	stop := context.AfterFunc(ctx, func() {
		if replyDone != nil {
			muxTCP.waitForReply(sizes.MuxOwnerDone, replyDone)
		}
		closeRelayPair(from, to)
	})
	defer stop()

	// Write Proxy Protocol V2 Header
	if proxyProtocol {
		err := WriteProxyProtocol(from, to)
		if err != nil {
			logger.Error(err)
			closeRelayPair(from, to)
			if replyDone != nil {
				close(replyDone)
			}
			return
		}
	}

	// The cancellation callback above interrupts even an idle synchronous
	// Read. Reuse the caller for one direction instead of parking it beside
	// two additional goroutines for the lifetime of every forwarded stream.
	// Still join both copies, preserving directional EOF and quota lifetime.
	done := make(chan struct{}, 2)
	// A half-close timeout only applies where both ends carry directional EOF,
	// which is the same condition that selects the directional await below.
	var guard *halfCloseGuard
	if sizes.HalfClose > 0 && halfCloser(from) != nil && halfCloser(to) != nil {
		guard = &halfCloseGuard{idle: sizes.HalfClose, onIdle: func() {
			logger.Trace("half-closed relay idle timeout: closing both ends")
			expireHalfClosedRelay(from, to)
		}}
		defer guard.stop()
		if sizes.MuxProgress != nil {
			for _, end := range []net.Conn{from, to} {
				if stream, ok := relayConn(end).(*smux.Stream); ok {
					guard.muxWriter = end
					guard.muxProgress = sizes.MuxProgress
					guard.muxStreamID = stream.ID()
					break
				}
			}
		}
	}
	copyDirection := func(src, dst net.Conn, frameSize int) {
		transferDataFramed(src, dst, logger, usage, remotePort, sniffer, frameSize, sizes.Budget, guard)
		if replyDone != nil && dst == muxTCP {
			close(replyDone)
		}
		done <- struct{}{}
	}
	go copyDirection(from, to, sizes.From)
	copyDirection(to, from, sizes.To)

	if halfCloser(from) != nil && halfCloser(to) != nil {
		canceled := ctx.Done()
		if replyDone != nil {
			// WSSMux cancellation lets a completed reply drain in the callback.
			canceled = nil
		}
		awaitDirectionalRelay(canceled, done, from, to)
	} else {
		awaitRelay(ctx, done, from, to)
	}
}

// awaitRelay waits for a two-directional copy to finish, or for the context to
// end, and leaves nothing of it running either way.
//
// Closing is the only thing that interrupts a blocked Read, so both ends are
// closed on the way out whichever case wins. Waiting for the second copy
// afterwards is what makes that a guarantee rather than a hope: the caller
// releases its connection quota when this returns, so no copy from this
// connection may still be running at that point.
func awaitRelay(ctx context.Context, done <-chan struct{}, ends ...io.Closer) {
	finished := 0
	select {
	case <-ctx.Done():
	case <-done:
		finished = 1
	}

	for _, end := range ends {
		end.Close()
	}

	for finished < 2 {
		<-done
		finished++
	}
}

// transferData moves one direction of a forwarded connection.
//
// It prefers the zero-copy path, which needs a real socket at each end: the
// counting wrapper is unwrapped for it (the loop below counts instead), but a
// bandwidth-limited connection is not, because pacing bytes means looking at
// them. Anything that is not two plain TCP sockets — a mux stream, a KCP
// session, a websocket, a rate-limited conn, or any platform that is not
// Linux — falls through to the buffered copy, which is also where the fast
// path lands if the kernel declines it.
func transferData(from net.Conn, to net.Conn, logger *logrus.Logger, usage *traffic.Usage, remotePort int, sniffer bool) {
	transferDataFramed(from, to, logger, usage, remotePort, sniffer, 0, nil, nil)
}

func transferDataFramed(from net.Conn, to net.Conn, logger *logrus.Logger, usage *traffic.Usage, remotePort int, sniffer bool, frameSize int, budget *MuxRelayBufferBudget, guard *halfCloseGuard) {
	if guard == nil && spliceTransfer(from, to, logger, usage, remotePort, sniffer) {
		countSpliced()
		return
	}
	countBuffered()

	var buf relayCopyBuffer
	if budget != nil {
		buf = newMuxRelayCopyBuffer(budget)
		// Application I/O stays on the original endpoints. Set the
		// deadline below any pacing or accounting wrapper.
		switch source := relayConn(from).(type) {
		case *net.TCPConn:
			buf.mux.idleSource, buf.mux.idleErr = source, os.ErrDeadlineExceeded
		case *smux.Stream:
			if budget.probeMuxReads {
				if _, tcp := relayConn(to).(*net.TCPConn); tcp {
					buf.mux.idleSource, buf.mux.idleErr = source, smux.ErrTimeout
				}
			}
		}
	} else {
		buf = newRelayCopyBuffer()
	}
	buf.frameSize = frameSize
	buf.guard = guard
	if guard != nil && to != guard.muxWriter {
		// Limit calls whose individual writes are our only source of progress,
		// including a call already in flight when the FIN arrives. Mux frame
		// notifications let the observed stream keep its normal frame size.
		buf.writeLimit = halfCloseWriteSize
	}
	reusable, readErr := copyBuffered(from, to, &buf, logger, usage, remotePort, sniffer)
	if reusable {
		// All writes finished before the read ended. Release their buffer
		// before CloseWrite waits for the shared mux sender to send FIN.
		buf.release()
		finishDirection(from, to, readErr, guard)
		return
	}
	if budget != nil {
		if _, tcp := relayConn(to).(*net.TCPConn); tcp {
			// A TCP write consumes its slice synchronously even on failure.
			// Return the buffer before closing the mux stream can block on FIN.
			buf.release()
		} else {
			// The mux sender can still hold the failed write's buffer.
			defer budget.release(muxRelayBufferCharge(len(*buf.p)))
		}
	}
	abortRelayDirection(from, to)
}

// transferBuffered reports whether the caller may reuse buf. A failed smux
// write can return while its session send loop still holds the queued slice.
// Leave that buffer untouched until the send loop releases its reference;
// returning it to the pool would let another relay overwrite an in-flight frame.
// Successful writes keep the normal allocation-free pool path.
func transferBuffered(from net.Conn, to net.Conn, buf []byte, logger *logrus.Logger, usage *traffic.Usage, remotePort int, sniffer bool) bool {
	reusable, readErr := copyBuffered(from, to, &relayCopyBuffer{p: &buf}, logger, usage, remotePort, sniffer)
	if reusable {
		finishDirection(from, to, readErr, nil)
	} else {
		closeRelayPair(from, to)
	}
	return reusable
}

// A read-side end returns the error to the caller for EOF propagation.
// On a write failure the caller closes both ends, and must account for any
// outstanding use of the buffer.
func copyBuffered(from net.Conn, to net.Conn, buffer *relayCopyBuffer, logger *logrus.Logger, usage *traffic.Usage, remotePort int, sniffer bool) (reusable bool, readErr error) {
	mux := buffer.mux.budget != nil
	var receiver syscall.RawConn
	local, _ := from.(*muxRelayTCP)
	if local != nil && !local.backend {
		local = nil
	}
	var bulkReader interface{ ReadCoalesced([]byte) (int, error) }
	if mux {
		defer buffer.mux.disarmIdleRead()
		// The WSSMux budget marks this relay. Batch only toward a TCP
		// write path that does not change delivery based on write size.
		if buffer.frameSize == 0 && buffer.writeLimit == 0 {
			if _, tcp := relayEndpoint(to, true).(*net.TCPConn); tcp {
				bulkReader, _ = from.(interface{ ReadCoalesced([]byte) (int, error) })
			}
		}
	}
	for {
		buf := *buffer.p
		if buffer.frameSize > 0 && len(buf) >= buffer.frameSize {
			buf = buf[:len(buf)/buffer.frameSize*buffer.frameSize]
		}
		if mux && buffer.mux.idleSource != nil && len(*buffer.p) > quietMuxRelayBufferSize {
			buffer.mux.armIdleRead(buffer.mux.lastWrite)
		}
		var r int
		var err error
		if bulkReader != nil && len(buf) == relayBufferSize {
			r, err = bulkReader.ReadCoalesced(buf)
		} else {
			r, err = from.Read(buf)
		}
		if mux && buffer.mux.idleRead(r, err) {
			buffer.replaceMuxBuffer(quietMuxRelayBufferSize, !muxRelayMemoryPressure(time.Now()))
			continue
		}
		var readDone time.Time
		if mux && r > 0 {
			readDone = time.Now()
			// Refresh before a potentially blocking carrier write. Waiting
			// until it returns can leave the backend waiting for a large
			// receive window to reopen. Skip tiny reads and resolve the
			// local socket at most once in this copy direction.
			if r >= quietMuxRelayBufferSize {
				if local != nil {
					receiver = network.WSMuxLoopbackReceiver(local.tcp)
					local = nil
				}
				if receiver != nil {
					network.RefreshWSMuxLoopbackWindow(receiver)
				}
			}
		}
		// A Read is allowed to return bytes and an error together, and io.Reader
		// says plainly that the bytes come first: process them, then the error.
		// Returning here on the error threw away whatever it had just read, so a
		// connection whose last read carries data and EOF in one call loses that
		// data — the final record of a response, silently, on a path that
		// otherwise carries everything faithfully.
		//
		// None of the readers on this path does it today: noiseConn, smux and
		// kcp all return (0, err) at the end. So this is latent rather than a
		// bug anybody has seen, and it stays latent only for as long as nobody
		// puts a different reader here.
		if r > 0 {
			if !writeAll(to, buf[:r], logger, buffer.guard, buffer.writeLimit) {
				return false, nil
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				logger.Trace("reader stream closed or EOF received")
			} else {
				logger.Trace("unable to read from the connection: ", err)
			}
			return true, err
		}
		if mux && r > 0 {
			writeDone := time.Now()
			buffer.tuneMuxBuffer(r, len(buf), readDone, writeDone, muxRelayMemoryPressure(writeDone))
		} else if r == len(buf) {
			buffer.grow(len(*buffer.p))
		}
	}
}

// writeAll puts one read's worth of bytes on the far side, reporting false
// when the caller must stop and close the pair.
func writeAll(to net.Conn, data []byte, logger *logrus.Logger, guard *halfCloseGuard, limit int) bool {
	totalWritten := 0
	for totalWritten < len(data) {
		chunk := data[totalWritten:]
		if limit > 0 && len(chunk) > limit {
			chunk = chunk[:limit]
		}
		w, err := to.Write(chunk)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				logger.Trace("writer stream closed or EOF received")
			} else {
				logger.Trace("unable to write to the connection: ", err)
			}
			return false
		}
		if w == 0 {
			return false
		}
		totalWritten += w
		guard.progress()
	}

	// Avoid boxing byte counts when tracing is disabled.
	if logger.IsLevelEnabled(logrus.TraceLevel) {
		logger.Tracef("read data: %d bytes, written data: %d bytes", len(data), totalWritten)
	}
	return true
}

// spliceTransfer runs one direction through the kernel when both ends are plain
// TCP sockets, and reports whether it did. A false return means nothing was
// moved and the caller must copy the stream itself.
func spliceTransfer(from net.Conn, to net.Conn, logger *logrus.Logger, usage *traffic.Usage, remotePort int, sniffer bool) bool {
	// Off unless the operator asked for it. See zerocopy.go for why the
	// default is the slower path.
	if !ZeroCopy() {
		return false
	}

	// Unwrapping the counter is safe because onChunk below counts exactly what
	// it would have. Unwrapping anything else would not be — a bandwidth cap
	// disappears if the bytes stop passing through it — so nothing else is
	// unwrapped, and a limited connection simply is not a *net.TCPConn here.
	fromConn, fromCounted := metrics.Uncount(from)
	toConn, toCounted := metrics.Uncount(to)

	src, ok := fromConn.(*net.TCPConn)
	if !ok {
		return false
	}
	dst, ok := toConn.(*net.TCPConn)
	if !ok {
		return false
	}

	// CountedConn is applied to the tunnel side only, so at most one of these
	// is true and the same bytes are never counted twice.
	onChunk := func(n int) {
		switch {
		case fromCounted:
			metrics.AddBytes(uint64(n), 0)
		case toCounted:
			metrics.AddBytes(0, uint64(n))
		}
	}

	handled, err := spliceRelay(dst, src, onChunk)
	if !handled {
		return false
	}
	if err != nil && !errors.Is(err, net.ErrClosed) {
		logger.Trace("zero-copy transfer ended: ", err)
	}

	finishDirection(from, to, err, nil)
	return true
}

// Unwrapping here only identifies capabilities; copies still use the original
// connections so pacing and usage accounting stay on the data path.
func relayConn(c net.Conn) net.Conn {
	return relayEndpoint(c, false)
}

func relayEndpoint(c net.Conn, forWriteBatch bool) net.Conn {
	for range 8 {
		raw, counted := metrics.Uncount(c)
		if counted {
			c = raw
			continue
		}
		if wrapper, ok := c.(interface{ UnderlyingConn() net.Conn }); ok {
			if _, preservesBatching := c.(interface{ PreservesWriteBatching() }); forWriteBatch && !preservesBatching {
				// For example, a bandwidth limiter reserves credit for the
				// entire Write before forwarding its first byte.
				return c
			}
			c = wrapper.UnderlyingConn()
			continue
		}
		return c
	}
	return nil
}

// TCP, QUIC and smux carry directional EOF without changing the tunnel wire.
// Other transports retain their existing full-close behavior.
func halfCloser(c net.Conn) interface{ CloseWrite() error } {
	if conn, ok := c.(*muxRelayTCP); ok {
		return conn
	}
	switch conn := relayConn(c).(type) {
	case *net.TCPConn:
		return conn
	case *network.QUICStreamConn:
		return conn
	case *smux.Stream:
		return conn
	case interface {
		CloseWrite() error
		PreservesDirectionalEOF()
	}:
		return conn
	default:
		return nil
	}
}
func finishDirection(from, to net.Conn, err error, guard *halfCloseGuard) {
	if (err == nil || errors.Is(err, io.EOF)) && halfCloser(from) != nil {
		if conn := halfCloser(to); conn != nil {
			// Start at EOF. A smux FIN can wait behind a stalled carrier
			// write, and the local TCP socket must still expire on time.
			guard.arm(from)
			if conn.CloseWrite() == nil {
				return
			}
		}
	}
	abortRelayDirection(from, to)
}

func abortRelayDirection(from, to net.Conn) {
	// A failed copy towards a lost carrier cannot invalidate a peer FIN.
	// The reply copy or the carrier cancellation will close both endpoints.
	if local, ok := from.(*muxRelayTCP); ok && local.drainingReply() {
		return
	}
	closeRelayPair(from, to)
}

func closeRelayPair(from, to net.Conn) {
	// A smux Close can wait for a FIN to pass through the shared sender.
	// Close the local socket first so that wait cannot strand its reader.
	if _, mux := relayConn(from).(*smux.Stream); mux {
		from, to = to, from
	}
	from.Close()
	to.Close()
}

func awaitDirectionalRelay(canceled <-chan struct{}, done <-chan struct{}, from, to net.Conn) {
	finished := 0
	for finished < 2 {
		select {
		case <-done:
			finished++
		case <-canceled:
			closeRelayPair(from, to)
			for finished < 2 {
				<-done
				finished++
			}
			return
		}
	}
	closeRelayPair(from, to)
}
