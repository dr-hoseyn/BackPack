package transport

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/traffic"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

// The client end of a forwarded UDP flow: read framed datagrams off the tunnel,
// send them to the backend, and send its replies back the same way.
//
// One socket per flow, and the flow is the tunnel connection — when that ends,
// this ends. The implementation this replaces never managed that: it read from
// the backend socket with no deadline and nothing ever closed it, so every
// forwarded UDP flow left a goroutine and a file descriptor behind for the life
// of the process. A client that had carried a few thousand flows ran out of
// descriptors and stopped accepting anything at all, which looks exactly like
// "UDP stops working after a while".

// UDPForward pipes a tunnel stream carrying framed datagrams to a UDP backend.
// It returns when either side ends, having closed both.
func UDPForward(stream net.Conn, target string, logger *logrus.Logger, usage *traffic.Usage, port int, sniffer bool) {
	udpForwardContext(context.Background(), udpBackendDialTimeout, stream, target, logger, usage, port, sniffer)
}

// udpBackendIdle bounds a flow whose tunnel side has gone quiet without
// closing. It matches the server's mapping lifetime, so the two ends give up on
// a silent flow at about the same time.
const udpBackendIdle = 60 * time.Second

// udpBackendDialTimeout also bounds DNS for callers without a configured budget.
const udpBackendDialTimeout = 10 * time.Second

// dialForwardedUDP takes a flow whose target is marked as UDP, reporting
// whether it was one. Every transport calls it before resolving the target the
// ordinary way, so recognising a datagram flow is one thing in one place.
func dialForwardedUDP(ctx context.Context, timeout time.Duration, stream net.Conn, remoteAddr string, logger *logrus.Logger, usage *traffic.Usage, sniffer bool) bool {
	target, isUDP := network.SplitUDPTarget(remoteAddr)
	if !isUDP {
		return false
	}
	port, resolved, err := network.ResolveRemoteAddr(target)
	if err != nil {
		logger.Infof("failed to resolve the UDP target %q: %v", target, err)
		stream.Close()
		return true
	}
	udpForwardContext(ctx, timeout, stream, resolved, logger, usage, port, sniffer)
	return true
}

// udpForwardContext binds backend lookup and the flow to its generation.
func udpForwardContext(ctx context.Context, timeout time.Duration, stream net.Conn, target string, logger *logrus.Logger, usage *traffic.Usage, port int, sniffer bool) {
	// A UDP backend cannot be health-checked the way a TCP one is — there is
	// nothing to connect to — so a multi-backend list takes its first entry
	// rather than being handed to the resolver as one nonsense address.
	target = firstUDPBackend(target)

	backend, err := dialUDPContext(ctx, timeout, target)
	if err != nil {
		logger.Errorf("failed to dial UDP backend %q: %v", target, err)
		stream.Close()
		return
	}

	stream = metrics.CountedConn(stream)
	logger.Debugf("forwarding UDP to %s", target)
	relayUDPBackend(ctx, stream, backend, logger, usage, port, sniffer)
}

func relayUDPBackend(ctx context.Context, stream net.Conn, backend *net.UDPConn, logger *logrus.Logger, usage *traffic.Usage, port int, sniffer bool) {
	// Both directions end together. Whichever finishes first closes the pair,
	// which unblocks the other out of its read.
	var once sync.Once
	shutdown := func() {
		once.Do(func() {
			// A smux Close can wait for the carrier to send FIN. Release
			// the local UDP socket and wake its reader before that wait.
			backend.Close()
			stream.Close()
		})
	}
	defer shutdown()
	stop := context.AfterFunc(ctx, shutdown)
	defer stop()

	started := time.Now()
	var activity atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer shutdown()
		backendToTunnel(stream, backend, logger, started, &activity)
	}()

	tunnelToBackend(stream, backend, logger, started, &activity)
	shutdown()
	<-done
}

// dialUDPContext gives endpoint and backend DNS the same budget as socket setup.
func dialUDPContext(ctx context.Context, timeout time.Duration, target string) (*net.UDPConn, error) {
	if timeout <= 0 {
		timeout = udpBackendDialTimeout
	}
	conn, err := (&net.Dialer{Timeout: timeout}).DialContext(ctx, "udp", target)
	if err != nil {
		return nil, err
	}
	backend, ok := conn.(*net.UDPConn)
	if !ok {
		conn.Close()
		return nil, fmt.Errorf("unexpected UDP connection type %T", conn)
	}
	return backend, nil
}

// tunnelToBackend unpacks datagrams from the tunnel and sends them on.
func tunnelToBackend(stream net.Conn, backend *net.UDPConn, logger *logrus.Logger, started time.Time, activity *atomic.Int64) {
	// Most datagrams fit this scratch buffer. Return bigger buffers after
	// sending so an idle flow only keeps its small receive buffer.
	scratch := network.GetDatagramBuffer(2048)
	defer network.PutDatagramBuffer(scratch)
	for {
		payload, readErr := network.ReadDatagramPooled(stream, scratch)
		var writeErr error
		if readErr == nil {
			_, writeErr = backend.Write(payload)
		}
		if cap(payload) > cap(scratch) {
			network.PutDatagramBuffer(payload)
		}
		if readErr != nil {
			logger.Tracef("UDP flow to %s ended: %v", backend.RemoteAddr(), readErr)
			return
		}
		if writeErr != nil {
			logger.Debugf("failed to write to UDP backend %s: %v", backend.RemoteAddr(), writeErr)
			return
		}
		touchUDPActivity(started, activity)
	}
}

// backendToTunnel frames the backend's replies and writes them to the tunnel.
func backendToTunnel(stream, backend net.Conn, logger *logrus.Logger, started time.Time, activity *atomic.Int64) {
	stream = network.WithDatagramWriteTimeout(stream, udpBackendIdle)
	// Reserve the wire length ahead of the UDP payload so the same buffer
	// can be sent to the tunnel. A failed write ends the flow without reuse.
	frame := make([]byte, 2+network.MaxDatagram)
	// A quiet backend's original deadline can fire while tunnel requests
	// keep the flow active. Rearm to the shared deadline without updating
	// the socket timer for every datagram.
	armReadDeadline := func() bool {
		deadline := started.Add(time.Duration(activity.Load()) + udpBackendIdle)
		if !time.Now().Before(deadline) {
			return false
		}
		if err := backend.SetReadDeadline(deadline); err != nil {
			logger.Tracef("failed to set UDP backend read deadline: %v", err)
			return false
		}
		return true
	}
	if !armReadDeadline() {
		return
	}
	for {
		n, err := backend.Read(frame[2:])
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() && armReadDeadline() {
				continue
			}
			logger.Tracef("UDP backend %s ended: %v", backend.RemoteAddr(), err)
			return
		}
		if err := network.WriteDatagramFrame(stream, frame[:2+n]); err != nil {
			logger.Debugf("failed to write a datagram to the tunnel: %v", err)
			return
		}
		touchUDPActivity(started, activity)
	}
}

// wsStream presents a websocket connection as a net.Conn.
//
// The plain websocket transport is the one that does not already hand its
// forwarded connections over as a stream: it speaks in messages. Datagram
// framing has to survive that anyway — the server writes frames into a relay
// that chops them into messages wherever it likes — so the messages are read
// back as one continuous stream and the frames are found in it, rather than
// each message being trusted to hold exactly one datagram.
type wsStream struct {
	conn *websocket.Conn
	r    io.Reader
}

func (w *wsStream) Read(p []byte) (int, error) {
	for {
		if w.r == nil {
			typ, r, err := w.conn.NextReader()
			if err != nil {
				return 0, err
			}
			if typ != websocket.BinaryMessage && typ != websocket.TextMessage {
				continue // a control frame carries no payload of ours
			}
			w.r = r
		}
		n, err := w.r.Read(p)
		if err == io.EOF {
			w.r = nil
			if n > 0 {
				return n, nil
			}
			continue
		}
		return n, err
	}
}

func (w *wsStream) Write(p []byte) (int, error) {
	if err := w.conn.WriteMessage(websocket.BinaryMessage, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (w *wsStream) Close() error                       { return w.conn.Close() }
func (w *wsStream) LocalAddr() net.Addr                { return w.conn.LocalAddr() }
func (w *wsStream) RemoteAddr() net.Addr               { return w.conn.RemoteAddr() }
func (w *wsStream) SetDeadline(t time.Time) error      { return w.conn.SetReadDeadline(t) }
func (w *wsStream) SetReadDeadline(t time.Time) error  { return w.conn.SetReadDeadline(t) }
func (w *wsStream) SetWriteDeadline(t time.Time) error { return w.conn.SetWriteDeadline(t) }

// firstUDPBackend takes the first entry of a "a|b" backend list.
func firstUDPBackend(addr string) string {
	for i := 0; i < len(addr); i++ {
		if addr[i] == '|' {
			return addr[:i]
		}
	}
	return addr
}
