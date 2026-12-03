package transport

import (
	"context"
	"os"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/controlwire"
	"github.com/shirou/gopsutil/v4/process"
)

// wssMuxPendingCapacityRequests keeps one request while the pending or live
// pool limit is reached. Pool maintenance only repairs the pool's target.
func (c *WsMuxTransport) wssMuxPendingCapacityRequests(ctx context.Context) func() {
	canDial := c.dataDialGate()
	var waiting atomic.Bool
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
			if finish == nil && waiting.CompareAndSwap(false, true) {
				finish = c.waitForTunnelDial(ctx, deadline, canDial)
				waiting.Store(false)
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
