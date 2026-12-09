package transport

import (
	"context"
	"errors"
	"time"

	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils"
	"github.com/sirupsen/logrus"
)

// controlLoop serves one generation's control channel on the server side:
// it beats the heartbeat, asks the client for a tunnel connection whenever the
// forwarder queues a user, listens for the client's goodbye, and says the
// server's own goodbye when the generation ends.
//
// All seven transports had their own copy of this loop, and the copies had
// drifted: two read one byte and stopped listening, the readers of the others
// could block forever on a full channel once their loop had returned, the
// websocket pair dropped the tunnel on a signal it did not know, and every copy
// wrote to whatever control channel the transport held at the moment of
// writing — which, for a goroutine running late, is the next generation's. The
// loop is here once now, bound to the connection it was started with, and a
// transport chooses only how the signals travel (link, see controlwire),
// whether to measure the round trip, and how long its goodbye needs
// (farewellFlush).
type controlLoop struct {
	ctx         context.Context
	link        controlwire.Link
	beat        time.Duration
	idleTimeout time.Duration
	// readTimeout bounds replies without changing the heartbeat warm-up.
	readTimeout   time.Duration
	requests      <-chan struct{}
	timedRequests *wssMuxCapacityQueue // current user pairing deadlines in Unix milliseconds
	log           *logrus.Logger
	// restart ends this generation and starts the next; called in its own
	// goroutine, since it waits for this one to finish.
	restart func()
	// retryTimedRequest returns unsent user demand to the listener's queue.
	retryTimedRequest func(deadline int64)

	// probeRTT sends SG_RTT once the loop starts and logs the round trip
	// when the client echoes it.
	probeRTT bool
	// farewellFlush is how long the goodbye is given to leave before the
	// channel is closed, for the transports whose write only queues it.
	farewellFlush time.Duration
	// bye, when set, is said on every way out; see farewell.
	bye *farewell
	// carrierRepairs keeps deadlines in Unix milliseconds from this
	// control peer's WSSMux carriers.
	carrierRepairs *wssMuxCapacityQueue
	// deferCapacity reports a full physical pool. A nonzero deadline also
	// queues a request that has not been taken from the timed queue.
	deferCapacity func(deadline int64) bool
	// initialCapacityDeadline carries live demand from a seat that had no carrier.
	initialCapacityDeadline int64
}

// run serves the channel until the generation ends or the channel fails; a
// failure asks for a restart.
func (c controlLoop) run() {
	stop := context.AfterFunc(c.ctx, func() {
		time.AfterFunc(c.farewellFlush+100*time.Millisecond, c.link.Close)
	})
	defer stop()
	defer c.link.Close()
	if c.bye != nil {
		defer c.bye.said()
	}
	done := make(chan struct{})
	defer close(done)

	var beats <-chan time.Time
	if c.idleTimeout > 0 {
		ticker := time.NewTicker(livenessBeat(c.beat))
		defer ticker.Stop()
		beats = ticker.C
	} else {
		ticker := newLivenessTicker(c.beat)
		defer ticker.Stop()
		beats = ticker.C
	}

	signals := make(chan byte, 1)
	go c.read(signals, done)

	deferCapacity := func(deadline int64) bool { return c.deferCapacity != nil && c.deferCapacity(deadline) }
	if deadline := c.initialCapacityDeadline; deadline > 0 && !deferCapacity(deadline) && !c.sendTimedCapacity(deadline) {
		return
	}

	var probed time.Time
	if c.probeRTT {
		if err := c.link.Send(utils.SG_RTT); err != nil {
			c.log.Errorf("failed to send the RTT probe: %v", err)
			go c.restart()
			return
		}
		probed = time.Now()
	}

	timedReady := c.timedRequests.wakeups()
	repairReady := c.carrierRepairs.wakeups()
	repairsDeferred := false
	for {
		select {
		case <-repairReady:
			if c.ctx.Err() != nil {
				continue
			}
			if deferCapacity(0) {
				repairsDeferred = true
				continue
			}
			repairsDeferred = false
			if deadline, ok := c.carrierRepairs.take(); ok && !c.requestConnectionBefore(deadline) {
				return
			}

		case <-c.ctx.Done():
			c.farewell()
			return

		case <-c.requests:
			if !c.requestConnection() {
				return
			}

		case <-timedReady:
			// Leave deadlines queued until a physical release notifies us.
			if deferCapacity(0) {
				continue
			}
			if repairsDeferred {
				// Slot releases wake the timed queue. Wake the current seat's
				// deferred repairs as well, keeping their own deadlines.
				c.carrierRepairs.notify()
				repairsDeferred = false
			}
			if deadline, ok := c.timedRequests.take(); ok && !c.sendTimedCapacity(deadline) {
				return
			}

		case <-beats:
			if err := c.link.Send(utils.SG_HB); err != nil {
				c.log.Errorf("failed to send the heartbeat: %v", err)
				go c.restart()
				return
			}
			c.log.Trace("heartbeat signal sent successfully")

		case signal := <-signals:
			switch signal {
			case utils.SG_Closed:
				c.log.Warn("control channel has been closed by the client")
				go c.restart()
				return
			case utils.SG_HB:
				c.log.Trace("heartbeat signal received successfully")
			case utils.SG_RTT:
				if !probed.IsZero() {
					c.log.Infof("Round Trip Time (RTT): %d ms", time.Since(probed).Milliseconds())
					probed = time.Time{}
				}
			default:
				// A client newer than this server may say things this one has
				// no word for; that is no reason to drop its tunnel.
				c.log.Warnf("ignoring an unknown control signal %d", signal)
			}
		}
	}
}

// sendTimedCapacity preserves the original deadline if the control peer
// leaves before or during a request, including the first replay on a new seat.
func (c controlLoop) sendTimedCapacity(deadline int64) bool {
	if nowMillis() >= deadline {
		return true
	}
	if c.ctx.Err() == nil && c.requestConnectionBefore(deadline) && c.ctx.Err() == nil {
		return true
	}
	if c.retryTimedRequest != nil {
		c.retryTimedRequest(deadline)
	}
	if c.ctx.Err() != nil {
		c.farewell()
	}
	return false
}

func (c controlLoop) requestConnection() bool {
	return c.connectionRequestResult(c.link.Send(utils.SG_Chan))
}

func (c controlLoop) requestConnectionBefore(deadline int64) bool {
	err := controlwire.SendBefore(c.link, utils.SG_Chan, time.UnixMilli(deadline))
	if errors.Is(err, controlwire.ErrSignalExpired) {
		return true
	}
	return c.connectionRequestResult(err)
}

func (c controlLoop) connectionRequestResult(err error) bool {
	if err != nil {
		c.log.Errorf("failed to ask the client for a connection: %v", err)
		go c.restart()
		return false
	}
	return true
}

// farewell tells the client this generation is over — SG_Closed is what lets
// it redial at once instead of waiting out its deadline — and closes the
// channel.
//
// Over a datagram transport the write only hands the signal to a sender that
// flushes on its own schedule, and closing straight after drops the very
// signal the close was meant to follow; farewellFlush is the pause between.
// That was measured, not guessed: with the close right behind the write the
// KCP client still waited out its full deadline.
func (c controlLoop) farewell() {
	if c.link.Send(utils.SG_Closed) == nil && c.farewellFlush > 0 {
		time.Sleep(c.farewellFlush)
	}
	c.link.Close()
}

// read hands every signal the client sends to the loop until the channel
// fails or the loop has returned.
func (c controlLoop) read(signals chan<- byte, done <-chan struct{}) {
	for {
		var signal byte
		var err error
		if timeout := max(c.idleTimeout, c.readTimeout); timeout > 0 {
			err = c.link.SetReadDeadline(time.Now().Add(timeout))
		}
		if err == nil {
			signal, err = c.link.Receive()
		}
		if errors.Is(err, controlwire.ErrNoSignal) {
			c.log.Warnf("ignoring a malformed control frame: %v", err)
			continue
		}
		if err != nil {
			// A generation that has already ended — or whose loop has already
			// asked for the restart — must not ask again: every goroutine
			// dying in a teardown used to queue one more restart of a tunnel
			// that was on its way down.
			select {
			case <-done:
				return
			default:
			}
			if c.ctx.Err() == nil {
				c.log.Errorf("failed to read from the control channel: %v", err)
				go c.restart()
			}
			return
		}
		select {
		case signals <- signal:
		case <-done:
			return
		}
	}
}
