package transport

import (
	"context"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/controlwire"
	"github.com/shirou/gopsutil/v4/process"
)

// wssMuxPendingCapacityRequests keeps one request while the pending or live
// pool limit is reached. Pool maintenance only repairs the pool's target.
func (c *WsMuxTransport) wssMuxPendingCapacityRequests(ctx context.Context) func() {
	canDial := c.dataDialGate()
	var pending wssMuxCapacityWaiter
	waitForSlot := func(deadline time.Time) func() {
		return c.waitForTunnelDial(ctx, deadline, canDial)
	}
	return func() {
		atomic.AddInt32(&c.loadConnections, 1)
		if !canDial() {
			return
		}
		deadline := time.Now().Add(controlwire.ForwardPairingTimeout)
		c.state.Go(func() {
			if ctx.Err() != nil || !time.Now().Before(deadline) {
				return
			}
			finish := c.reserveTunnelDial()
			if finish == nil {
				finish, deadline = pending.wait(deadline, waitForSlot)
			}
			if finish != nil {
				if ctx.Err() != nil || !time.Now().Before(deadline) {
					finish()
					c.notifyPoolSlotRelease()
					return
				}
				c.dialReservedTunnel(finish)
			}
		})
	}
}

type wssMuxCapacityWaiter struct {
	mu       sync.Mutex
	deadline time.Time
}

// wait coalesces demands that could not reserve immediately. A newer request
// keeps its own deadline if the only waiter is still blocked at the old one.
func (w *wssMuxCapacityWaiter) wait(deadline time.Time, reserve func(time.Time) func()) (func(), time.Time) {
	w.mu.Lock()
	if !w.deadline.IsZero() {
		if deadline.After(w.deadline) {
			w.deadline = deadline
		}
		w.mu.Unlock()
		return nil, time.Time{}
	}
	w.deadline = deadline
	w.mu.Unlock()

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

func (c *WsMuxTransport) waitForTunnelDial(ctx context.Context, deadline time.Time, canDial func() bool) func() {
	wait, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for wait.Err() == nil && time.Now().Before(deadline) && canDial() {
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
