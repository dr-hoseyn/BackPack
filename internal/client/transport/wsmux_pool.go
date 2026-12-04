package transport

import (
	"context"
	"errors"
	"os"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/backpack/backpack/internal/controlwire"
	"github.com/shirou/gopsutil/v4/process"
)

// wssMuxPendingCapacityRequests keeps one demand while routes or pending slots
// are blocked. Floor repair runs independently.
func (c *WsMuxTransport) wssMuxPendingCapacityRequests(ctx context.Context) func(time.Time) {
	endpoints := c.config.Endpoints.All()
	var waiting atomic.Bool
	return func(receivedAt time.Time) {
		expires := receivedAt.Add(controlwire.ForwardPairingTimeout)
		if ctx.Err() != nil || !time.Now().Before(expires) {
			return
		}
		atomic.AddInt32(&c.loadConnections, 1)
		c.state.Go(func() {
			for ctx.Err() == nil && time.Now().Before(expires) {
				var finish func()
				if c.dataRoutes.anyAvailable(endpoints, time.Now()) {
					finish = c.reserveTunnelDial()
				}
				if finish == nil && waiting.CompareAndSwap(false, true) {
					finish = c.waitForTunnelDial(ctx, expires, endpoints)
					waiting.Store(false)
				}
				if finish == nil {
					return
				}
				if ctx.Err() != nil || !time.Now().Before(expires) {
					c.finishTunnelDial(finish)
					return
				}
				if !errors.Is(c.dialReservedTunnel(expires, finish), errWSMuxUpgradeDeferred) {
					return
				}
			}
		})
	}
}

func (c *WsMuxTransport) waitForTunnelDial(ctx context.Context, deadline time.Time, endpoints []string) func() {
	wait, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for c.dataRoutes.waitAvailable(wait, endpoints) {
		if finish := c.reserveTunnelDial(); finish != nil {
			return finish
		}
		if int(atomic.LoadInt32(&c.poolConnections)) >= c.poolLimit() {
			return nil
		}
		select {
		case <-wait.Done():
			return nil
		case <-c.poolDialFinished:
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
