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

// Coalesce capacity requests blocked by a short route cooldown. Floor repair
// still owns the configured pool size, so a full floor cannot cover a lost
// request for an extra carrier.
func (c *WsMuxTransport) wssMuxCapacityRequests(ctx context.Context) func() {
	endpoints := c.config.Endpoints.All()
	var waiting atomic.Bool
	return func() {
		atomic.AddInt32(&c.loadConnections, 1)
		now := time.Now()
		if c.dataRoutes.anyAvailable(endpoints, now) {
			c.state.Go(c.tunnelDialer)
			return
		}
		if waiting.Load() {
			return
		}
		retryAt := c.dataRoutes.nextEligible(endpoints, now)
		expires := now.Add(controlwire.ForwardPairingTimeout)
		if retryAt.IsZero() || !retryAt.Before(expires) || !waiting.CompareAndSwap(false, true) {
			return
		}
		c.state.Go(func() {
			timer := time.NewTimer(time.Until(retryAt))
			defer timer.Stop()
			select {
			case <-ctx.Done():
				waiting.Store(false)
			case <-timer.C:
				waiting.Store(false)
				now := time.Now()
				if ctx.Err() == nil && now.Before(expires) && c.dataRoutes.anyAvailable(endpoints, now) {
					c.tunnelDialer()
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
