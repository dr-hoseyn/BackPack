package transport

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/backpack/backpack/internal/controlwire"
	"github.com/sirupsen/logrus"
)

// pairingTimeout is how long an accepted client connection waits for a tunnel
// connection to carry it before it is given up on.
//
// Three seconds, which is what every transport has always used, written once
// here because it was written seven times as a bare 3000 and the number was not
// the part that differed.
//
// What differed was when it was consulted. The check sat at the top of the
// pairing loop and the loop then blocked on the tunnel channel, so it only ever
// ran when a tunnel connection arrived — which means it did not run in the one
// case it exists for. A pool that has run dry delivers nothing, and the client
// connection was held open with nobody waiting on it and nothing to time it
// out: the browser sat there until it gave up on its own, the slot it took
// against max_connections was never returned, and the socket stayed open for
// the life of the run. The timeout now runs on a timer, so it fires whether or
// not anything arrives.
const pairingTimeout = controlwire.ForwardPairingTimeout

// pairingWait returns how long is left of a connection's pairing timeout.
//
// Never zero or negative: a timer built from a non-positive duration fires
// immediately and forever, which turns a pairing loop into a spin. The caller
// has already taken the expired path by then; this is the floor that makes the
// timer safe if it has not.
func pairingWait(createdMillis int64) time.Duration {
	left := pairingTimeout - time.Duration(nowMillis()-createdMillis)*time.Millisecond
	if left <= 0 {
		return time.Millisecond
	}
	return left
}

// nowMillis is what every transport already measures connection age with.
func nowMillis() int64 { return time.Now().UnixMilli() }

// queuedMuxPairing owns a socket's deadline from queue admission through
// the stream announcement. Only one of expiry, pairing or drain takes it.
type queuedMuxPairing struct {
	trace                       *muxAdmissionTrace
	mu                          sync.Mutex
	timer                       *time.Timer
	released                    bool // the deadline or another carrier owns the local socket
	opening                     bool
	checkSlowOpen               bool
	retryReplacement            bool // allow one more handoff if the replacement stalls
	retryOnlyBeforeAnnouncement bool
	capacityHint                *muxCapacityHint
	finish                      func(attempt *queuedMuxPairing, retry bool) bool
	remove                      func()
}

// Leave time for a replacement to open a stream under the original
// admission deadline. The typical path still has just one timer.
const slowMuxOpenDelay = 250 * time.Millisecond

// arm is called under mu. The timer identity prevents a stale callback from
// expiring a claimed or requeued connection.
func (p *queuedMuxPairing) arm(created int64) {
	delay := pairingWait(created)
	if p.opening && delay >= 2*slowMuxOpenDelay {
		delay = slowMuxOpenDelay
	} else {
		p.opening = false
	}
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.timer != timer {
			return
		}
		p.timer = nil
		if p.opening {
			p.checkSlowOpen = false
			if pairingWait(created) >= slowMuxOpenDelay && p.finish(p, true) {
				p.opening = false
				p.released = true
				p.remove = nil
				return
			}
			// A sibling can become ready after the first check. Keep checking
			// while there is still time for it to open under the same deadline.
			p.arm(created)
			return
		}
		p.released = true
		p.remove()
		p.remove = nil
		p.finish(p, false)
	})
	p.timer = timer
}

func (p *queuedMuxPairing) startOpen(created int64) bool {
	if p == nil {
		return true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.released {
		return false
	}
	if p.checkSlowOpen && p.timer != nil && pairingWait(created) >= 2*slowMuxOpenDelay {
		// Reuse the admission timer. If it already fired while we were
		// taking ownership, its original callback still owns the expiry.
		p.opening = p.timer.Reset(slowMuxOpenDelay)
		if !p.opening {
			p.timer.Stop()
		}
	}
	return true
}

// beginAnnouncement gives up UDP failover before naming the destination.
// After that point the peer may already open a backend socket for the flow.
func (p *queuedMuxPairing) beginAnnouncement(created int64) bool {
	if p == nil {
		return true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.released {
		return false
	}
	if p.opening && p.retryOnlyBeforeAnnouncement {
		p.timer.Stop()
		p.opening = false
		p.arm(created)
	}
	return true
}

// claim stops expiry and gives the caller responsibility for the socket.
func (p *queuedMuxPairing) claim() bool {
	if p == nil {
		return true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.released {
		return false
	}
	p.opening = false
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
	p.remove = nil
	return true
}

// Pairing has ended. The caller owns the connection or is its expiry callback.
func (p *queuedMuxPairing) cancelCapacityHint() {
	if p != nil {
		p.capacityHint.cancel()
	}
}

// requeueLocal puts a connection back on the local queue for another attempt,
// or gives up on it when the deadline passed or there is no room.
//
// The send must not block, and it was a bare `g.localChannel <- incomingConn`.
// That send is made from inside the goroutine that drains this very channel: in
// the mux transports there is one such goroutine per session, and the session
// making the send is one that has just failed, so it is frequently the only one
// running. A full channel is then a goroutine waiting for itself — the queue
// holds channel_size connections while the loop that empties it is parked on a
// send into it, and the tunnel stops for good with every socket still open and
// nothing in the log to say why.
//
// A connection that cannot be re-queued is closed and its slot returned, which
// is exactly what the accept path already does when it finds the same channel
// full. Dropping one client is the cost; the alternative is dropping all of
// them until somebody restarts the service.
func requeueLocal(queue *muxLocalQueue, conn LocalTCPConn, lim *limiter, logger *logrus.Logger) bool {
	var trace *muxAdmissionTrace
	if conn.pairing != nil {
		trace = conn.pairing.trace
	}
	if expired(conn) {
		if trace != nil && queue.traceStages {
			trace.stage("expired", time.Now(), queue.traceCounts())
		}
		drop(conn, lim, logger)
		return false
	}
	var retryAt time.Time
	if trace != nil && queue.traceStages {
		retryAt = time.Now()
	}
	if queue.push(conn, nil) {
		if trace != nil && queue.traceStages {
			trace.stage("requeued", retryAt, queue.traceCounts())
		}
		return true
	}
	if trace != nil && queue.traceStages {
		trace.stage("rejected", time.Now(), queue.traceCounts())
	}
	conn.pairing.cancelCapacityHint()
	if conn.conn != nil {
		logger.Debugf("the local queue cannot accept a retry from %s", conn.conn.RemoteAddr())
		conn.conn.Close()
	}
	lim.release()
	return false
}

// drainOnEnd gives back everything still queued in a generation's local
// channel once that generation has ended: each connection is closed and its
// connection-limit slot released.
//
// Every restart builds a fresh queue, and the workers of the old one return on
// their context without emptying it. The limiter outlives every generation, so
// a queued connection's slot used to be lost for the life of the process — a
// tunnel with max_connections that lost its control channel under load a few
// times ended up refusing everyone. The sweep repeats for a short while after
// the end, because an accept already past its context check can still push one
// more in.
func drainOnEnd(ctx context.Context, queue <-chan LocalTCPConn, limits *limiter) {
	sweepAfterEnd(ctx, func() bool {
		select {
		case c := <-queue:
			if c.conn != nil {
				c.conn.Close()
			}
			limits.release()
			return true
		default:
			return false
		}
	})
}

// sweepAfterEnd waits for ctx to end, then calls take until it reports the
// queue empty, again and again for drainGrace — an accept that was already past
// its context check can still push one more in.
func sweepAfterEnd(ctx context.Context, take func() bool) {
	<-ctx.Done()
	until := time.Now().Add(drainGrace)
	for {
		for take() {
		}
		if time.Now().After(until) {
			return
		}
		time.Sleep(drainSweep)
	}
}

const (
	drainGrace = 3 * time.Second
	drainSweep = 100 * time.Millisecond
)

// handshakeSweep closes whatever control claim is still queued when a
// generation ends. A claim can be filed an instant before the end — past
// admitControlChannel's check, before channelHandshake chose the end over it —
// and would otherwise be a connection its client believes is established and
// nobody on this side will ever read.
func handshakeSweep(ctx context.Context, q chan controlCandidate) {
	sweepAfterEnd(ctx, func() bool {
		select {
		case c := <-q:
			c.conn.Close()
			return true
		default:
			return false
		}
	})
}

// endedClaim closes a control claim that reached a generation which has
// already ended, and reports whether it did. Such a claim is closed, not
// answered: nothing will read this generation's handshake again, and a client
// told it is connected would sit on a channel nobody holds until its keepalive
// ran out. It dials again, and the next generation answers it. The listener is
// still accepting in the instant between a restart cancelling the generation
// and the socket closing, and each claim is admitted in a goroutine of its own,
// which is how one gets here. See handshakeSweep for a claim filed a moment
// before the end.
func endedClaim(ctx context.Context, conn io.Closer) bool {
	if ctx.Err() == nil {
		return false
	}
	conn.Close()
	return true
}
