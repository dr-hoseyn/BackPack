package transport

import (
	"context"
	"errors"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/backpack/backpack/internal/controlwire"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/gorilla/websocket"
	"github.com/shirou/gopsutil/v4/process"
)

// wssMuxPendingCapacityRequests keeps one demand while routes or pool slots
// are blocked. Floor repair runs independently.
func (c *WsMuxTransport) wssMuxPendingCapacityRequests(ctx context.Context) func(time.Time) {
	endpoints := c.config.Endpoints.All()
	var pending wssMuxCapacityWaiter
	waitForSlot := func(deadline time.Time) func() {
		return c.waitForTunnelDial(ctx, deadline, endpoints)
	}
	claim := func(expires time.Time) (func(), bool) {
		if c.dataRoutes.anyAvailable(endpoints, time.Now()) {
			if finish := c.reserveTunnelDial(); finish != nil {
				return finish, true
			}
		}
		return nil, pending.claim(expires)
	}
	return func(receivedAt time.Time) {
		expires := receivedAt.Add(controlwire.ForwardPairingTimeout)
		if ctx.Err() != nil || !time.Now().Before(expires) {
			return
		}
		atomic.AddInt32(&c.loadConnections, 1)
		// During a route cooldown or a full pool, combine demand before
		// starting a worker. Dials that can reserve a slot still run in parallel.
		finish, claimed := claim(expires)
		if !claimed {
			return
		}
		if c.state.tryGo(func() {
			deadline, reserved := expires, finish
			retriedTemporaryFailure := false
			for {
				if reserved == nil {
					reserved, deadline = pending.wait(deadline, waitForSlot)
					if reserved == nil {
						return
					}
				}
				if ctx.Err() != nil || !time.Now().Before(deadline) {
					c.finishTunnelDial(reserved)
					return
				}
				err := c.dialReservedTunnel(deadline, reserved)
				if !errors.Is(err, errWSMuxUpgradeDeferred) && !errors.Is(err, network.ErrWSMuxCapacity) {
					if retriedTemporaryFailure || !retryableWSMuxUpgrade(err) {
						return
					}
					retriedTemporaryFailure = true
				}
				if ctx.Err() != nil || !time.Now().Before(deadline) {
					return
				}
				var again bool
				reserved, again = claim(deadline)
				if !again {
					return
				}
			}
		}) {
			return
		}
		if finish != nil {
			c.finishTunnelDial(finish)
		} else {
			// The generation ended before the claimed waiter could start.
			pending.release()
		}
	}
}

func retryableWSMuxUpgrade(err error) bool {
	const wsaConnectionReset = syscall.Errno(10054)
	// Gorilla reports an EOF on the WebSocket as abnormal closure once
	// the HTTP upgrade has finished and admission is still pending.
	var closed *websocket.CloseError
	// A dial can exhaust its own timeout before the capacity request expires.
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, network.ErrWSMuxUnavailable) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) ||
		(runtime.GOOS == "windows" && errors.Is(err, wsaConnectionReset)) ||
		(errors.As(err, &closed) && closed.Code == websocket.CloseAbnormalClosure)
}

type wssMuxCapacityWaiter struct {
	mu       sync.Mutex
	deadline time.Time
}

// claim retains the newest deadline while one worker waits for a slot.
func (w *wssMuxCapacityWaiter) claim(deadline time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.deadline.IsZero() {
		if deadline.After(w.deadline) {
			w.deadline = deadline
		}
		return false
	}
	w.deadline = deadline
	return true
}

func (w *wssMuxCapacityWaiter) release() {
	w.mu.Lock()
	w.deadline = time.Time{}
	w.mu.Unlock()
}

// wait is called only by the owner of the slot wait. A newer request keeps
// its own deadline if the owner is still blocked at the old one.
func (w *wssMuxCapacityWaiter) wait(deadline time.Time, reserve func(time.Time) func()) (func(), time.Time) {
	for {
		finish := reserve(deadline)
		w.mu.Lock()
		latest := w.deadline
		if finish != nil || !latest.After(deadline) {
			w.deadline = time.Time{}
			w.mu.Unlock()
			return finish, latest
		}
		deadline = latest
		w.mu.Unlock()
	}
}

func (c *WsMuxTransport) waitForTunnelDial(ctx context.Context, deadline time.Time, endpoints []string) func() {
	wait, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for c.dataRoutes.waitAvailable(wait, endpoints) {
		if finish := c.reserveTunnelDial(); finish != nil {
			return finish
		}
		select {
		case <-wait.Done():
			return nil
		case <-c.poolSlotReleased:
		}
	}
	return nil
}

// The pool loop owns this state. A single burst or one noisy TCP sample
// cannot raise the long-lived repair target.
type wssMuxPoolGrowth struct {
	cpu           wssMuxCPU
	busyIntervals int
}

func (g *wssMuxPoolGrowth) sustained(eligible, tcpSampled, tcpPressure, throughput, demand bool) bool {
	if !eligible || (!tcpPressure && !(throughput && (!tcpSampled || demand))) {
		g.busyIntervals = 0
		return false
	}
	g.busyIntervals++
	if g.busyIntervals < 3 {
		return false
	}
	g.busyIntervals = 0
	return true
}

// Use the process's CPU time across sizing ticks. GOMAXPROCS accounts
// for the Go scheduler's capacity, including the default cgroup CPU limit.
type wssMuxCPU struct {
	at      time.Time
	seconds float64
}

func (c *wssMuxCPU) hasHeadroom(ctx context.Context) bool {
	self := process.Process{Pid: int32(os.Getpid())}
	times, err := self.TimesWithContext(ctx)
	if err != nil {
		*c = wssMuxCPU{}
		return false
	}
	return c.sample(time.Now(), times.User+times.System)
}

func (c *wssMuxCPU) sample(now time.Time, seconds float64) bool {
	elapsed := now.Sub(c.at).Seconds()
	used := seconds - c.seconds
	valid := !c.at.IsZero() && elapsed > 0
	c.at, c.seconds = now, seconds
	return valid && used >= 0 && used < 0.85*elapsed*float64(runtime.GOMAXPROCS(0))
}
