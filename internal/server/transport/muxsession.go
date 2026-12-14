package transport

import (
	"context"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/mptcpmux"
	"github.com/sirupsen/logrus"
	"github.com/xtaci/smux"

	"github.com/backpack/backpack/internal/metrics"
	"github.com/backpack/backpack/internal/traffic"
	"github.com/backpack/backpack/internal/utils"
	"github.com/backpack/backpack/internal/utils/handlers"
	"github.com/backpack/backpack/internal/utils/network"
)

// The owner travels through the queue with the session. Looking up the seat
// after dequeue can bind a previous client's session to its replacement.
type pooledMuxSession struct {
	confirmation <-chan bool // nil for carriers without an admission acknowledgement
	muxVersion   int         // negotiated WSSMux version

	*smux.Session
	muxProgress  *network.MuxWriteProgress
	owner        context.Context
	idleFloor    int
	localIdle    bool
	admission    *mptcpmux.Admission
	pressure     func() int
	rtt          func(time.Time) time.Duration
	bulk         func() bool
	draining     func() bool
	drainPeer    netip.AddrPort
	traceCarrier net.Conn

	admissionReleased <-chan struct{}
	onDiscard         func()
	queueState        *atomic.Uint32
}

const (
	muxCarrierQueued uint32 = iota
	muxCarrierClaimed
	muxCarrierDiscarded
)

func (entry pooledMuxSession) claimForRelay() bool {
	return entry.queueState == nil || entry.queueState.CompareAndSwap(muxCarrierQueued, muxCarrierClaimed)
}

// Close retires a carrier. Its queued discard hook owns repair until relay handoff.
func (entry pooledMuxSession) Close() error {
	if entry.onDiscard == nil {
		return entry.Session.Close()
	}
	discard := entry.queueState == nil || entry.queueState.CompareAndSwap(muxCarrierQueued, muxCarrierDiscarded)
	// WSSMux can drain the queue while holding the seat lock. Keep physical
	// close off that path; the admission callback still owns slot release.
	entry.Session.CloseAsync()
	if discard {
		entry.onDiscard()
	}
	return nil
}

// enqueueMuxSession is called while the seat's admission lock is held.
// Cancellation also closes queued sessions that a worker has not picked up.
func enqueueMuxSession(queue chan pooledMuxSession, owner context.Context, session *smux.Session, idleFloor ...int) bool {
	floor := 0
	if len(idleFloor) > 0 {
		floor = idleFloor[0]
	}
	return enqueueMuxEntry(queue, pooledMuxSession{Session: session, owner: owner, idleFloor: floor})
}

func enqueueMuxEntry(queue chan pooledMuxSession, entry pooledMuxSession) bool {
	if tryEnqueueMuxEntry(queue, entry) {
		return true
	}
	entry.Close()
	return false
}

// tryEnqueueMuxEntry leaves rejection cleanup to the caller. A negotiated
// WSSMux handshake can still send a capacity response before closing.
func tryEnqueueMuxEntry(queue chan pooledMuxSession, entry pooledMuxSession) bool {
	owner, session := entry.owner, entry.Session
	if owner.Err() != nil {
		return false
	}
	if entry.onDiscard != nil {
		// Dequeue, confirmation, and cancellation can all retain copies of
		// this entry. Only the owner of the queued state can run its hook.
		entry.queueState = new(atomic.Uint32)
	}
	select {
	case queue <- entry:
		stop := context.AfterFunc(owner, func() { entry.Close() })
		go func() {
			defer stop()
			// In reverse mux only this side opens streams. AcceptStream
			// also reports smux parser errors that leave the socket and
			// CloseChan open. Retire the session on either event.
			_, _ = session.AcceptStream()
			entry.Close()
		}()
		return true
	default:
		return false
	}
}

// What a mux transport does with a session, written once.
//
// `tcpmux`, `wsmux` and `kcp` all reach the same place by different roads: a
// smux session, over TCP, over a websocket, or over KCP. From there the three
// of them did exactly the same thing — take a waiting local connection, open a
// stream, announce the backend, relay — and they did it in three copies that
// were character-for-character identical apart from the receiver's type and two
// comments.
//
// That is the same shape of duplication pairloop.go was written for, and it has
// the same history. Every fault found in this loop had to be found three times:
//
//   - the pooled slot was not released when a connection timed out waiting to
//     be paired, so a tunnel with max_connections lost a slot to every timeout
//     until it refused everything;
//   - the mux slot was not given back when announcing the backend failed, so a
//     session that failed that way MuxCon times stopped taking connections at
//     all — the loop blocks at the top on a counter that is full, and the only
//     goroutine that empties it is the one that is blocked;
//   - a connection that could not be requeued was left counted, so the stream
//     counter drifted upward and the pool stopped asking for connections.
//
// Each was fixed once per copy. This is the one copy.
//
// # What is still per transport
//
// Everything above the session: how to listen, how to accept, how to get a
// smux session out of whatever arrived, and when to ask for another. Those are
// genuinely different. What happens once a session exists is not, and this is
// the whole of it.

// muxSession is one smux session and everything it needs from the transport
// that owns it.
//
// The counters are pointers rather than values because they belong to the
// transport and outlive any one session — a session that ends must leave them
// where the next one can see them.
type muxSession struct {
	ctx        context.Context
	local      *muxLocalQueue
	usage      *traffic.Usage
	reqNewConn chan struct{}
	// WSSMux carrier repairs keep the associated pairing deadline.
	carrierRepairs *wssMuxCapacityQueue
	// Set for bounded WSSMux carriers. The wire close releases admission.
	admissionReleased   <-chan struct{}
	releaseSessionCount func()
	// repairPendingOnLoss rechecks waiting users after a WSSMux carrier
	// fails or a retiring carrier releases a bounded admission slot.
	repairPendingOnLoss bool
	retryAfterOwnerLoss func(<-chan struct{})

	// muxCon is how many streams one session may carry at once.
	muxCon int
	// proxyProtocol and sniffer are the two per-connection settings the relay
	// takes; they are read from the config once rather than per stream.
	proxyProtocol bool
	sniffer       bool
	wssMux        bool          // track resumed exchanges and blocked local writers for WSSMux
	relayFrame    int           // optional mux send frame size
	halfClose     time.Duration // opt-in half-closed relay stall timeout; 0 = off
	muxProgress   *network.MuxWriteProgress
	tracePort     int // optional loopback WSSMux admission trace
	muxVersion    int // negotiated WSSMux version

	udpWriteTimeout time.Duration // bounds writes to a WSSMux datagram stream

	limits       *limiter
	log          *logrus.Logger
	streams      *int32
	sessions     *int32
	count        func(*int32, int32)
	admission    *mptcpmux.Admission
	pressure     func() int
	rtt          func(time.Time) time.Duration
	bulk         func() bool
	draining     func() bool
	traceCarrier net.Conn
	// Only peers that negotiated support enable retirement. The callback
	// atomically reserves one excess session's removal above the pool floor.
	idleRetire  func() bool
	idleTimeout time.Duration
}

func (m muxSession) add(counter *int32, delta int32) {
	if m.count != nil {
		m.count(counter, delta)
	} else {
		atomic.AddInt32(counter, delta)
	}
}

func (m muxSession) dropLocal(local LocalTCPConn) {
	drop(local, m.limits, m.log)
	m.add(m.streams, -1)
}

// run carries connections over one session until the session or the run ends.
func (m muxSession) run(session *smux.Session) {
	// A data session can fail while its control owner and sibling sessions
	// remain healthy. Its relays may be blocked writing buffered data to a
	// user, so closing smux alone does not wake them. Cancel their own context
	// before joining workers to release sockets, quotas and pool counters.
	owner := m.ctx
	ctx, cancel := context.WithCancel(owner)
	m.ctx = ctx
	var relayBudget *handlers.MuxRelayBufferBudget
	var carrierDone <-chan struct{}
	if m.relayFrame > 0 {
		relayBudget = handlers.NewMuxRelayBufferBudget(m.muxVersion)
		carrierDone = session.CloseChan()
	}
	// The mux slot counter. Its capacity is the ceiling on streams in flight on
	// this session: the loop blocks at the top when it is full, and every path
	// out of a stream has to give one back or the session quietly stops taking
	// work.
	// The config loader never leaves this below one, but a zero here would be an
	// unbuffered channel the loop blocks on forever, and the session would take
	// no streams at all — so it is not left to the caller.
	counter := make(chan struct{}, max(m.muxCon, 1))
	var workers sync.WaitGroup
	var idleClock *muxIdleClock
	retired := false
	var idleTick <-chan time.Time
	if m.idleRetire != nil && m.idleTimeout > 0 {
		idleClock = &muxIdleClock{since: time.Now()}
		ticker := time.NewTicker(min(m.idleTimeout, 5*time.Second))
		defer ticker.Stop()
		idleTick = ticker.C
	}
	stop := context.AfterFunc(m.ctx, func() { session.Close() })
	repairAfterClose := false
	fail := func(local *LocalTCPConn, err error) {
		retired = true
		repairAfterClose = m.admissionReleased != nil
		m.failed(local, err)
	}
	defer func() {
		stop()
		if carrierDone != nil {
			// Mark the carrier closed before canceling relays. Its TCP copies
			// may still be delivering a reply whose peer FIN already arrived.
			session.CloseAsync()
			cancel()
		} else {
			cancel()
			session.Close()
		}
		// A user can queue after idle retirement commits but before the
		// closing carrier returns its physical admission slot.
		checkQueuedDemand := m.repairPendingOnLoss && (!retired || m.admissionReleased != nil)
		if repairAfterClose || checkQueuedDemand {
			m.waitForAdmissionRelease(owner)
			if !retired {
				// New demand can arrive while the disconnected relay workers
				// are still cleaning up. Count the released carrier out now.
				m.countSessionClosed()
			}
			if owner.Err() == nil && (repairAfterClose || m.local.hasPending()) {
				m.requestReplacement()
			}
		}
		if owner.Err() != nil && m.retryAfterOwnerLoss != nil {
			m.retryAfterOwnerLoss(m.admissionReleased)
		}
		workers.Wait()
		if !retired && !checkQueuedDemand {
			m.countSessionClosed()
		}
	}()
	var waiter *muxQueueWaiter
	var bulkStreams *atomic.Int32
	if m.local.waiters != nil {
		waiter = &muxQueueWaiter{ready: make(chan struct{}, 1), slots: counter, done: session.CloseChan(), ownerDone: m.ctx.Done(), pressure: m.pressure, admission: m.admission, rtt: m.rtt, bulk: m.bulk, draining: m.draining}
		if m.local.traceStages {
			m.local.registerTraceCarrier(waiter, m.traceCarrier)
		}
		if m.relayFrame > 0 {
			bulkStreams = &waiter.bulkStreams
			if m.muxVersion == 1 {
				waiter.receiveSession = session
			}
		}
		defer m.local.leave(waiter)
	}

	for {
		// A worker can start after its owner was replaced. Do not take a new
		// user's connection when cancellation and the queue are both ready.
		if m.ctx.Err() != nil || session.IsClosed() {
			return
		}
		// +1 for mux connection counter
		select {
		case counter <- struct{}{}:
		case <-m.ctx.Done():
			return
		case <-session.CloseChan():
			return
		}

		ready := m.local.wait(waiter)
		select {
		case <-m.ctx.Done():
			return

		// The session ended under it: the client that opened it has gone, or
		// been replaced by a newer one (see clientSeat). Ending the generation
		// used to be what freed these; a generation now outlives its clients,
		// so a session has to notice its own end.
		case <-session.CloseChan():
			return

		case <-idleTick:
			m.local.unwait(waiter)
			// This loop is the only stream opener. Release its speculative
			// slot and retire only when no worker or stream remains; checking
			// NumStreams from a concurrent client-side timer cannot do that.
			<-counter
			if session.NumStreams() == 0 && idleClock.elapsed(counter, m.idleTimeout) && m.idleRetire() {
				retired = true
				return
			}
			continue

		case <-ready:
			var selection muxTraceSelection
			var diagnostics *muxTraceSelection
			if m.tracePort != 0 {
				diagnostics = &selection
			}
			incomingConn, ok := m.local.popForAdmission(waiter, session.CloseChan(), diagnostics)
			if !ok {
				<-counter
				continue
			}
			if idleClock != nil {
				idleClock.reset()
			}
			if !incomingConn.pairing.startOpen(incomingConn.timeCreated) {
				<-counter
				continue
			}
			var trace *muxAdmissionTrace
			if incomingConn.pairing != nil && incomingConn.pairing.trace != nil {
				attempt := *incomingConn.pairing.trace
				attempt.selected = selection.at
				attempt.queueUS = max(0, selection.at.UnixMicro()-attempt.accepted.UnixMicro())
				attempt.selection = selection
				attempt.sampleCarrier(m.traceCarrier)
				if m.local.traceStages {
					attempt.stage("selected", selection.at, selection.carriers)
				}
				trace = &attempt
			}
			if expired(incomingConn) {
				if incomingConn.pairing.claim() {
					if trace != nil && m.local.traceStages {
						trace.stage("expired", time.Now(), selection.carriers)
					}
					m.dropLocal(incomingConn)
				}
				<-counter
				continue
			}

			// smux's OpenStream may wait on its shared sender longer than a
			// local connection's pairing budget. Expire just the local
			// connection while waiting, leaving existing streams alone.
			var timer *time.Timer
			if incomingConn.pairing == nil {
				workers.Add(1)
				timer = time.AfterFunc(pairingWait(incomingConn.timeCreated), func() {
					defer workers.Done()
					m.dropLocal(incomingConn)
				})
			}
			var stream *smux.Stream
			var err error
			if m.ctx.Err() != nil || session.IsClosed() {
				err = io.ErrClosedPipe
			} else {
				stream, err = session.OpenStream()
			}
			if trace != nil {
				trace.opened = time.Now()
				if err != nil && m.local.traceStages {
					trace.stage(muxTraceWriteFailure(err), trace.opened, selection.carriers)
				}
			}
			// The target and optional PROXY header are both part of pairing.
			// A stalled write can hand the user to a waiting sibling, just
			// like a stalled SYN. Application data waits for claim below.
			canAnnounce := err == nil && incomingConn.pairing.active() &&
				m.ctx.Err() == nil && !session.IsClosed() && !expired(incomingConn)
			var announceErr error
			if canAnnounce {
				_ = stream.SetWriteDeadline(time.Now().Add(pairingWait(incomingConn.timeCreated)))
				announceErr = utils.SendBinaryString(stream, incomingConn.remoteAddr)
				if announceErr == nil && m.proxyProtocol && !isUDPFlow(incomingConn.conn) {
					announceErr = handlers.WriteProxyProtocol(incomingConn.conn, metrics.CountedConn(stream))
				}
			}
			claimed := incomingConn.pairing.claim()
			if timer != nil {
				claimed = timer.Stop()
				if claimed {
					workers.Done()
				}
			}
			if !claimed {
				// The timer expired the local connection or handed it to a sibling.
				if err != nil {
					fail(nil, err)
					return
				}
				<-counter
				stream.Close()
				continue
			}
			if err != nil {
				fail(&incomingConn, err)
				return
			}
			// The owner can be replaced while opening or announcing the
			// stream. The user still belongs to pairing until relay starts.
			if m.ctx.Err() != nil || session.IsClosed() {
				if trace != nil && m.local.traceStages {
					trace.stage("carrier_unavailable", time.Now(), selection.carriers)
				}
				fail(&incomingConn, io.ErrClosedPipe)
				return
			}
			if !canAnnounce || expired(incomingConn) {
				if trace != nil && m.local.traceStages {
					trace.stage("expired", time.Now(), selection.carriers)
				}
				m.dropLocal(incomingConn)
				<-counter
				stream.Close()
				continue
			}

			if announceErr != nil {
				if trace != nil && m.local.traceStages {
					trace.stage(muxTraceWriteFailure(announceErr), time.Now(), selection.carriers)
				}
				m.log.Tracef("failed to announce stream: %v", announceErr)
				// Give back the mux slot this attempt took. It was not given
				// back, so a session that failed this way MuxCon times stopped
				// taking connections at all: the loop blocks at the top on a
				// counter that is full, and the only goroutine that empties it
				// is this one.
				<-counter

				// Back on the queue for another stream, without blocking — see
				// requeueLocal. A connection that goes back is still in flight
				// and stays counted; one there was no room for is counted out
				// here, because nothing downstream will ever do it.
				if !requeueLocal(m.local, incomingConn, m.limits, m.log) {
					m.add(m.streams, -1)
				}
				// smux can wait for its sender to write the close frame.
				// Release the local connection before that wait.
				stream.Close()
				continue
			}
			_ = stream.SetWriteDeadline(time.Time{})
			incomingConn.pairing = nil
			if trace != nil {
				announced := time.Now()
				if m.local.traceStages {
					trace.stage("announced", announced, selection.carriers)
				}
				incomingConn.conn = &muxAdmissionReply{
					Conn: incomingConn.conn, trace: *trace, announced: announced, output: os.Stderr,
					carrier: m.traceCarrier, streamID: stream.ID(),
				}
			}

			// Handle data exchange between connections
			workers.Add(1)
			go func() {
				defer workers.Done()
				// Free the connection slot once the transfer ends, or the
				// limit would fill up permanently.
				defer m.limits.release()
				var relay net.Conn = stream
				if _, udp := network.SplitUDPTarget(incomingConn.remoteAddr); m.udpWriteTimeout > 0 && udp {
					// Incoming datagrams can keep the flow active while
					// the peer's stream receive window remains full.
					relay = network.WithDatagramWriteTimeout(relay, m.udpWriteTimeout)
				}
				local := incomingConn.conn
				var tracked *wssMuxBulkStream
				if bulkStreams != nil {
					tracked = &wssMuxBulkStream{Conn: relay, active: bulkStreams}
					if m.wssMux {
						tracked.lastResume = &waiter.lastResume
						local = tracked.localEndpoint(local)
					}
					relay = tracked
				}
				handlers.TCPConnectionHandler(m.ctx, false,
					local, metrics.CountedConn(relay), m.log, m.usage,
					localForwardPort(incomingConn.conn), m.sniffer, handlers.RelayReadFrames{
						From: m.relayFrame, Budget: relayBudget, HalfClose: m.halfClose,
						MuxProgress: m.muxProgress, MuxCarrierDone: carrierDone,
						MuxOwnerDone: owner.Done(),
					})
				if tracked != nil {
					tracked.release()
				}
				m.add(m.streams, -1)
				idleClock.releaseSlot(counter)
			}()
		}
	}
}

// failed retires a session that can no longer open streams and requests a
// replacement. A local connection still owned by the worker can be requeued.
func (m muxSession) failed(incomingConn *LocalTCPConn, err error) {
	m.log.Tracef("failed to handle session: %v", err)

	// decrease session value
	m.countSessionClosed()

	// Back on the queue, without blocking. This runs on the session goroutine
	// that has just failed and is about to return, so there may be no other
	// goroutine left to drain the channel it is sending into. See requeueLocal.
	// A connection there was no room for is counted out, since nothing
	// downstream will do it.
	if incomingConn != nil && !requeueLocal(m.local, *incomingConn, m.limits, m.log) {
		m.add(m.streams, -1)
	}

	if m.admissionReleased == nil {
		m.requestReplacement()
	}
}

func (m muxSession) countSessionClosed() {
	if m.releaseSessionCount != nil {
		m.releaseSessionCount()
		return
	}
	m.add(m.sessions, -1)
}

func (m muxSession) waitForAdmissionRelease(owner context.Context) {
	if m.admissionReleased != nil {
		select {
		case <-m.admissionReleased:
		case <-owner.Done():
		}
	}
}

func (m muxSession) requestReplacement() {
	if m.carrierRepairs != nil {
		created := m.local.latestQueuedAdmission()
		if created == 0 {
			// A failed carrier can also be replaced without a waiting user.
			created = nowMillis()
		}
		deadline := created + pairingTimeout.Milliseconds()
		m.carrierRepairs.offer(deadline)
		return
	} else if m.reqNewConn != nil {
		select {
		case m.reqNewConn <- struct{}{}:
			return
		default:
		}
	} else {
		return
	}
	m.log.Warn("request new connection channel is full")
}
