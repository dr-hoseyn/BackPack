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

// Coalesce capacity requests blocked by a route cooldown or probe. Floor repair
// still owns the configured pool size, so a full floor cannot cover a lost
// request for an extra carrier.
func (c *WsMuxTransport) wssMuxCapacityRequests(ctx context.Context) func(time.Time) {
	endpoints := c.config.Endpoints.All()
	var waiting atomic.Bool
	return func(receivedAt time.Time) {
		expires := receivedAt.Add(controlwire.ForwardPairingTimeout)
		if ctx.Err() != nil || !time.Now().Before(expires) {
			return
		}
		atomic.AddInt32(&c.loadConnections, 1)
		c.state.Go(func() {
			if ctx.Err() != nil || !time.Now().Before(expires) {
				return
			}
			if c.dataRoutes.anyAvailable(endpoints, time.Now()) && !errors.Is(c.dialPoolTunnel(expires), errWSMuxUpgradeDeferred) {
				return
			}
			wait, cancel := context.WithDeadline(ctx, expires)
			defer cancel()
			for waiting.CompareAndSwap(false, true) {
				ready := c.dataRoutes.waitAvailable(wait, endpoints)
				waiting.Store(false)
				if !ready || !errors.Is(c.dialPoolTunnel(expires), errWSMuxUpgradeDeferred) {
					return
				}
			}
		})
	}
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
