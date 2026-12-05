package transport

import (
	"context"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
)

// portForwarder is the user-facing half of a stream transport on the Iran
// side: it binds every forwarded port — TCP, and UDP too when the tunnel
// forwards it — admits each connection under the tunnel's limits into the
// generation's local queue, tells the transport a connection is waiting, and
// gives back whatever is still queued when the generation ends.
//
// All six stream transports had their own copy of this — mapping parser,
// listener, accept loop — differing only in the socket options they set on a
// user's connection and in what they do once one is queued. Those two
// differences are the adapters (tune and queued); everything else, including
// the fixes that each copy needed separately (limits released on every path,
// the queue drained when the generation ends), is here once.
type portForwarder struct {
	ctx           context.Context
	ports         []string
	acceptUDP     bool
	batchUDPReads bool
	queue         chan LocalTCPConn
	muxQueue      *muxLocalQueue
	limits        *limiter
	listeners     *listenerSet
	log           *logrus.Logger

	// tune applies the transport's socket options to an accepted user
	// connection. Optional.
	tune func(*net.TCPConn)
	// tcpKeepAlive sets the idle period as part of normal TCP accept setup.
	// Zero uses the net package default.
	tcpKeepAlive time.Duration
	// queued runs once a connection — a TCP client or a new UDP flow — is
	// waiting in queue: the transport asks its client for a tunnel connection
	// or a stream to carry it. Optional.
	queued func()
	// queuedMuxDemand also receives the user's original admission time.
	queuedMuxDemand func(int64)
	// expireQueued is used by mux queues, which can have no consumer while
	// the data pool is down.
	expireQueued   func(LocalTCPConn)
	onPairingRetry func()
	// requestSlowCapacity tracks a retained hint so a stalled opener can retry
	// if the control queue displaces it before taking it.
	requestSlowCapacity func(int64) *muxCapacityHint
}

// run binds every mapping and returns; the listeners live until ctx ends.
func (f portForwarder) run() {
	if f.muxQueue != nil {
		go f.muxQueue.drain(f.ctx, f.limits)
	} else {
		go drainOnEnd(f.ctx, f.queue, f.limits)
	}
	eachForward(f.ctx, f.ports, f.log, func(localAddr, target string) {
		go f.listen(localAddr, target)
	})
}

// eachForward expands the port mappings and calls bind for every port they
// name, with its target. A mapping that cannot be read is one mapping, not a
// reason to end the process — under a unit that restarts every three seconds
// one typo used to become a crash loop — so it is reported and skipped, and
// the tunnel's other ports are unaffected.
func eachForward(ctx context.Context, ports []string, log *logrus.Logger, bind func(localAddr, target string)) {
	for _, portMapping := range ports {
		if ctx.Err() != nil {
			return
		}
		parts := strings.Split(portMapping, "=")
		if len(parts) > 2 {
			log.Errorf("ignoring the port mapping %q: it has more than one '='", portMapping)
			continue
		}
		// The listen side is an optional bind address and either one port or
		// a range; see expandListenSpec.
		listens, err := expandListenSpec(parts[0])
		if err != nil {
			log.Errorf("ignoring the port mapping %q: %v", portMapping, err)
			continue
		}

		var remoteAddr string
		if len(parts) == 2 {
			remoteAddr = strings.TrimSpace(parts[1])
		}

		for _, l := range listens {
			if ctx.Err() != nil {
				return
			}
			// With no target, each port forwards to the same port on the far side.
			target := remoteAddr
			if target == "" {
				target = l.port
			}
			bind(l.addr, target)
			if len(listens) > 1 {
				time.Sleep(1 * time.Millisecond) // for wide port ranges
			}
		}
	}
}

// listen serves one forwarded port until the generation ends.
func (f portForwarder) listen(localAddr, remoteAddr string) {
	// Counted so a restart can wait for the port to be free again.
	if !f.listeners.hold(f.ctx) {
		return
	}
	defer f.listeners.release()

	lc := net.ListenConfig{KeepAlive: max(f.tcpKeepAlive, 0)}
	listener, err := lc.Listen(f.ctx, "tcp", localAddr)
	if err != nil {
		// Not fatal: one port being taken must not stop the others.
		f.log.Error(bindFailure("forwarded port", localAddr, err))
		return
	}
	defer listener.Close()

	f.log.Infof("listener started successfully, listening on address: %s", listener.Addr().String())

	go f.accept(listener, remoteAddr)

	// The same port number, over UDP, when the tunnel forwards UDP. Its flows
	// travel through the tunnel exactly like TCP connections do.
	if f.acceptUDP {
		udpStopped := make(chan struct{})
		go func() {
			defer close(udpStopped)
			startUDPForward(f.ctx, f.log, localAddr, remoteAddr, f.batchUDPReads, f.admitUDP)
		}()
		// This listener's ownership covers its UDP sibling too. A reload
		// must not return the TCP port while UDP is still closing.
		defer func() { <-udpStopped }()
	}

	<-f.ctx.Done()
}

// accept admits the users of one forwarded port into the queue.
func (f portForwarder) accept(listener net.Listener, remoteAddr string) {
	var backoff acceptBackoff
	for {
		select {
		case <-f.ctx.Done():
			return
		default:
		}
		conn, err := listener.Accept()
		if err != nil {
			f.log.Debugf("failed to accept connection on %s: %v", listener.Addr(), err)
			// A closed listener ends the loop; anything else is retried with
			// a pause, so a persistent error does not spin a core.
			if !backoff.Fail(f.ctx) {
				return
			}
			continue
		}
		backoff.OK()

		tcpConn, ok := conn.(*net.TCPConn)
		if !ok {
			f.log.Warnf("discarded non-TCP connection from %s", conn.RemoteAddr().String())
			conn.Close()
			continue
		}
		if f.tune != nil {
			f.tune(tcpConn)
		}

		// The connection cap is enforced here, where users arrive: refusing
		// before queueing costs nothing downstream.
		if !f.limits.acquire() {
			f.log.Warnf("connection limit reached, refusing %s", conn.RemoteAddr())
			conn.Close()
			continue
		}
		wrapped := f.limits.wrap(f.ctx, conn)

		if f.offer(LocalTCPConn{conn: wrapped, remoteAddr: remoteAddr, timeCreated: nowMillis()}) {
			f.log.Debugf("forwarded port: accepted a client from %s", tcpConn.RemoteAddr().String())
		} else {
			// The queue is full: the tunnel is not keeping up, and holding the
			// connection open longer only delays the user's retry.
			f.log.Warnf("forwarded port %s: the queue is full, dropping a client from %s",
				listener.Addr().String(), tcpConn.RemoteAddr().String())
			f.limits.release()
			wrapped.Close()
		}
	}
}

// admitUDP admits a new UDP flow exactly as accept admits a TCP connection:
// the same cap, the same queue, the same request for a way through.
func (f portForwarder) admitUDP(conn net.Conn, target string) bool {
	if !f.limits.acquire() {
		return false
	}
	wrapped := f.limits.wrap(f.ctx, conn)
	if f.offer(LocalTCPConn{conn: wrapped, remoteAddr: target, timeCreated: nowMillis()}) {
		return true
	}
	f.limits.release()
	wrapped.Close()
	return false
}

func (f portForwarder) offer(local LocalTCPConn) bool {
	if f.muxQueue != nil {
		p := &queuedMuxPairing{
			checkSlowOpen:               f.muxQueue.retrySlowOpen,
			retryReplacement:            f.muxQueue.retrySlowOpen,
			retryOnlyBeforeAnnouncement: f.muxQueue.retrySlowOpen && isUDPFlow(local.conn),
		}
		local.pairing = p
		if f.muxQueue.tracePort != 0 {
			p.trace = startMuxAdmissionTrace(local, f.muxQueue.tracePort, time.Now())
			if p.trace != nil && f.muxQueue.traceStages {
				p.trace.stage("accepted", p.trace.accepted, f.muxQueue.traceCounts())
			}
		}
		p.finish = func(attempt *queuedMuxPairing, retry bool) bool {
			if !retry {
				if attempt.trace != nil && f.muxQueue.traceStages {
					attempt.trace.stage("expired", time.Now(), f.muxQueue.traceCounts())
				}
				expired := local
				expired.pairing = attempt
				f.expireQueued(expired)
				return true
			}
			next := local
			// Use another ownership record so the original opener
			// cannot claim this socket when its SYN eventually returns.
			next.pairing = &queuedMuxPairing{
				checkSlowOpen:               attempt.retryReplacement,
				retryOnlyBeforeAnnouncement: attempt.retryOnlyBeforeAnnouncement,
				capacityHint:                attempt.capacityHint,
				finish:                      attempt.finish,
				trace:                       attempt.trace,
			}
			var retryAt time.Time
			if attempt.trace != nil && f.muxQueue.traceStages {
				retryAt = time.Now()
			}
			queued := f.muxQueue.pushLocal(next, nil, true)
			if queued && attempt.trace != nil && f.muxQueue.traceStages {
				attempt.trace.stage("requeued", retryAt, f.muxQueue.traceCounts())
			}
			if queued && f.onPairingRetry != nil {
				f.onPairingRetry()
			}
			if !queued && f.requestSlowCapacity != nil && (attempt.capacityHint == nil || attempt.capacityHint.inactive.Load()) {
				attempt.capacityHint = f.requestSlowCapacity(local.timeCreated)
			}
			return queued
		}
		notify := f.queued
		if f.queuedMuxDemand != nil {
			notify = func() { f.queuedMuxDemand(local.timeCreated) }
		}
		queued := f.muxQueue.push(local, notify)
		if !queued && p.trace != nil && f.muxQueue.traceStages {
			p.trace.stage("rejected", time.Now(), f.muxQueue.traceCounts())
		}
		return queued
	}
	select {
	case f.queue <- local:
		if f.queued != nil {
			f.queued()
		}
		return true
	default:
		return false
	}
}

// requestAlways is the queued adapter of the transports that carry one user
// per tunnel connection: every waiting user asks the client for one more.
func requestAlways(reqNewConn chan struct{}, log *logrus.Logger) func() {
	return func() {
		select {
		case reqNewConn <- struct{}{}:
		default:
			// Already enough requests outstanding to cover the queue.
			log.Warn("channel is full, cannot request a new connection")
		}
	}
}

// nodelayTune turns Nagle's algorithm back on for a user's connection when the
// tunnel is configured without nodelay; accepted sockets have it off.
func nodelayTune(nodelay bool, log *logrus.Logger) func(*net.TCPConn) {
	return func(c *net.TCPConn) {
		if nodelay {
			return
		}
		if err := c.SetNoDelay(false); err != nil {
			log.Warnf("failed to set TCP_NODELAY for %s: %v", c.RemoteAddr().String(), err)
		}
	}
}

// muxRequest is the queued adapter of the mux transports: a waiting user is
// one more stream. Reserve capacity before the last slots fill, so the control
// round trip and the new session's handshake do not consume a user's pairing
// timeout. At least one session's worth of slots stays ahead of demand.
func muxRequest(streams, sessions *int32, muxCon int, reqNewConn chan struct{}, log *logrus.Logger) func() {
	return func() {
		if !recordMuxDemand(streams, sessions, muxCon, log) {
			return
		}
		select {
		case reqNewConn <- struct{}{}:
		default:
			log.Warn("failed to request new connection. channel is full")
		}
	}
}

func recordMuxDemand(streams, sessions *int32, muxCon int, log *logrus.Logger) bool {
	n := atomic.AddInt32(streams, 1)
	live := atomic.LoadInt32(sessions)
	return muxNeedsCapacity(n, live, muxCon, log)
}

func muxNeedsCapacity(n, live int32, muxCon int, log *logrus.Logger) bool {
	capacity := int64(live) * int64(max(muxCon, 1))
	reserve := max(capacity/4, int64(max(muxCon, 1)))
	if int64(n) < capacity-reserve {
		return false
	}
	log.Tracef("stream counter: %v, session counter: %v", n, live)
	return true
}

func muxRequestForGeneration(ctx context.Context, mu *sync.Mutex, streams, sessions *int32, muxCon int, reqNewConn chan struct{}, log *logrus.Logger) func() {
	ask := muxRequest(streams, sessions, muxCon, reqNewConn, log)
	return func() {
		mu.Lock()
		defer mu.Unlock()
		if ctx.Err() == nil {
			ask()
		}
	}
}

// alwaysNodelay turns Nagle's algorithm off on a user's connection, for the
// transports that do so whatever the configuration says.
func alwaysNodelay(log *logrus.Logger) func(*net.TCPConn) {
	return func(c *net.TCPConn) {
		if err := c.SetNoDelay(true); err != nil {
			log.Warnf("failed to set TCP_NODELAY for %s: %v", c.RemoteAddr().String(), err)
		}
	}
}

// wsTune is the websocket transports' socket options for a user's connection.
func wsTune(c *net.TCPConn, nodelay bool, keepAlive time.Duration, log *logrus.Logger) {
	nodelayTune(nodelay, log)(c)
	if err := c.SetKeepAlive(true); err != nil {
		log.Warnf("failed to enable TCP keep-alive for %s: %v", c.RemoteAddr().String(), err)
	}
	if err := c.SetKeepAlivePeriod(keepAlive); err != nil {
		log.Warnf("failed to set TCP keep-alive period for %s: %v", c.RemoteAddr().String(), err)
	}
}
